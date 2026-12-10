#!/usr/bin/env python3
"""Local hook and at-most-once handoff ledger. App tools create the actual chat."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import sys
import tempfile


def identity(value):
    if not isinstance(value, str) or not re.fullmatch(
        r'[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}', value
    ):
        raise ValueError('A real chat UUID is required')
    return value


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def atomic_json(path, value):
    fd, name = tempfile.mkstemp(prefix='.transfer-', dir=path.parent)
    try:
        with os.fdopen(fd, 'w') as stream:
            json.dump(value, stream, ensure_ascii=False, indent=2)
            stream.write('\n')
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def request_size(record):
    # Never use thread_token_usage, turn_token_usage or a cumulative total.
    usage = record.get('payload', {}).get('usage')
    if record.get('type') == 'event_msg':
        payload = record.get('payload', {})
        if payload.get('type') != 'token_count':
            return None
        usage = (payload.get('info') or {}).get('last_token_usage')
    elif record.get('type') != 'token_usage_record':
        return None
    if not isinstance(usage, dict):
        return None
    values = [usage.get('input_tokens'), usage.get('output_tokens')]
    if not all(type(v) is int and v >= 0 for v in values):
        return None
    return sum(values)


def transcript_status(path):
    """Bounded read; unsupported/incomplete formats disable the trigger."""
    with Path(path).open('rb') as stream:
        first = stream.readline(65536)
        meta = json.loads(first)
        if meta.get('type') != 'session_meta':
            return None, None
        stream.seek(0, os.SEEK_END)
        length = stream.tell()
        start = max(0, length - 262144)
        stream.seek(start)
        if start:
            stream.readline()  # Discard a partial JSON line.
        tail = stream.read()
    size = None
    for line in tail.splitlines():
        try:
            item = json.loads(line)
        except (ValueError, UnicodeDecodeError):
            continue
        if item.get('type') == 'compacted':
            size = None
        current = request_size(item)
        if current is not None:
            size = current
    return meta.get('payload', {}), size


class Transfer:
    def __init__(self, config):
        self.config_path = Path(config).resolve()
        self.config = json.loads(self.config_path.read_text())
        self.roots = [Path(p).resolve() for p in self.config['allowed_roots']]
        self.root = self.allowed(self.config['state_dir'])
        self.threshold = self.config.get('threshold_tokens', 100000)
        if type(self.threshold) is not int or self.threshold < 1000:
            raise ValueError('threshold_tokens must be an integer >= 1000')

    def allowed(self, path):
        result = Path(path).resolve()
        if not any(result.is_relative_to(root) for root in self.roots):
            raise ValueError('Path is outside the configured workspace roots')
        return result

    @contextmanager
    def ledger(self, source):
        source = identity(source)
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = self.root / (source + '.json')
        lock = self.root / (source + '.lock')
        fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
        with os.fdopen(fd, 'a+') as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            data = json.loads(path.read_text()) if path.exists() else {}
            yield data
            data['updated_at'] = timestamp()
            atomic_json(path, data)

    def state(self, source):
        with self.ledger(source) as data:
            return dict(data)

    def source_actor(self, source, actor):
        if identity(source) != identity(actor):
            raise ValueError('Only the source chat can prepare or dispatch its transfer')

    def command(self):
        return shlex.join([sys.executable, str(Path(__file__).resolve()),
                           '--config', str(self.config_path)])

    def hook(self, event):
        name = event.get('hook_event_name')
        if not self.config.get('enabled') or name not in (
            'PostToolUse', 'Stop', 'SessionStart', 'UserPromptSubmit'
        ) or event.get('agent_id') or event.get('agent_type'):
            return {}
        if name == 'Stop' and event.get('stop_hook_active'):
            return {}
        source = identity(event.get('session_id'))
        try:
            self.allowed(event['cwd'])
        except ValueError:
            return {}
        meta, size = transcript_status(event['transcript_path'])
        if not meta or meta.get('id') != source or isinstance(meta.get('source'), dict):
            return {}
        turn = event.get('turn_id')
        if not turn:
            return {}  # No reliable deduplication key.
        with self.ledger(source) as data:
            status = data.get('status')
            if status in ('dispatching', 'created', 'accepted'):
                if name != 'UserPromptSubmit':
                    return {}
                child = data.get('child_id', 'идентификатор ещё не подтверждён')
                text = (f'Задача передана из этого чата: {child}. Исходный чат не должен '
                        'продолжать изменения проекта или создавать ещё один чат. '
                        f'Сверь журнал: {self.root / (source + ".json")}. '
                        'При неизвестном результате создания сначала найди существующий чат; '
                        'автоматический повтор запрещён.')
            else:
                if status != 'prepared' and (size is None or size < self.threshold):
                    return {}
                if data.get('notified_turn') == turn and (
                    status == 'deferred' or name != 'Stop' or data.get('stop_notified_turn') == turn
                ):
                    return {}
                data.update(status='prepared' if status == 'prepared' else 'notified',
                            notified_turn=turn, observed_tokens=size)
                if name == 'Stop':
                    data['stop_notified_turn'] = turn
                procedure = Path(__file__).resolve().parents[2] / 'skills/local-harness/references/chat-transfer.md'
                prefix = (f'Передача уже подготовлена: {data["handoff_path"]}. '
                          'Сверь журнал и заверши dispatch существующей передачи. '
                          if status == 'prepared' else
                          f'Контекст достиг {size} токенов (порог {self.threshold}). ')
                text = (prefix +
                        'Пользователь включил автоматическое продолжение в новом чате. '
                        f'Прочитай процедуру {procedure}. Если задача ещё не завершена, '
                        'дойди до ближайшей безопасной точки, сохрани краткий handoff и '
                        'выполни prepare → dispatch → create_thread → commit; '
                        'после dispatch не изменяй проект в исходном чате. '
                        'Не переноси активных субагентов: сначала собери их результаты. '
                        'При завершённой задаче, ожидании ответа пользователя или небезопасной '
                        'точке не создавай чат: выполни '
                        f'{self.command()} defer --source-id {source} --turn-id {shlex.quote(turn)}. '
                        'Перенос не расширяет разрешённые действия и не заменяет проверки. '
                        'Не запускай второй create_thread при неизвестном результате первого.')
            if name == 'Stop':
                return {'decision': 'block', 'reason': text}
            return {'hookSpecificOutput': {'hookEventName': name, 'additionalContext': text}}

    def manifest(self, path):
        path = self.allowed(path)
        if path.stat().st_size > 16384:
            raise ValueError('Handoff must fit in 16384 bytes; link evidence instead of logs')
        raw = path.read_bytes()
        data = json.loads(raw)
        for field in ('workspace', 'goal', 'user_request', 'next_step'):
            if not isinstance(data.get(field), str) or not data[field].strip():
                raise ValueError(f'Handoff needs nonempty {field}')
        for field in ('authorized_actions', 'constraints', 'decisions', 'progress',
                      'evidence', 'verification', 'resources', 'active_agents'):
            if not isinstance(data.get(field), list) or not all(
                isinstance(item, str) for item in data[field]
            ):
                raise ValueError(f'Handoff needs a string list: {field}')
        self.allowed(data['workspace'])
        if data.get('completed') is not False or data.get('ready') is not True or data['active_agents']:
            raise ValueError('Transfer requires unfinished work, a safe point and no active agents')
        return path, data, hashlib.sha256(raw).hexdigest()

    def checked_manifest(self, data):
        path, manifest, digest = self.manifest(data['handoff_path'])
        if digest != data['handoff_sha256']:
            raise ValueError('Handoff changed after preparation; do not continue')
        return path, manifest, digest

    def prepare(self, source, path, actor):
        self.source_actor(source, actor)
        if not self.config.get('enabled'):
            raise ValueError('Automatic transfer is disabled')
        path, manifest, digest = self.manifest(path)
        with self.ledger(source) as data:
            if data.get('status') in ('dispatching', 'created', 'accepted'):
                raise ValueError('Transfer already dispatched; reconcile, never create again')
            data.update(status='prepared', source_id=source, handoff_path=str(path),
                        handoff_sha256=digest, workspace=str(Path(manifest['workspace']).resolve()))
            return dict(data)

    def dispatch(self, source, actor):
        self.source_actor(source, actor)
        if not self.config.get('enabled'):
            raise ValueError('Automatic transfer is disabled')
        with self.ledger(source) as data:
            if data.get('status') != 'prepared':
                raise ValueError('Dispatch requires prepared state; automatic retry forbidden')
            path, manifest, digest = self.checked_manifest(data)
            data['status'] = 'dispatching'  # Durable before the app tool can be called.
            prompt = (
                'Продолжи уже порученную пользователем задачу в новом чате. '
                'Это автоматическая передача краткого состояния, полная история не копируется.\n'
                f'Исходный чат: {source}\nЦель: {manifest["goal"][:500]}\n'
                f'Рабочая папка: {data["workspace"]}\n'
                f'Передача: {path}\nSHA-256: {digest}\n'
                'Сначала прочитай передачу и действующие инструкции рабочей папки. '
                'Не расширяй разрешённые действия: user_request, authorized_actions и constraints '
                'сохраняют границы исходного поручения; при противоречии останови зависимое действие. '
                'Сверь актуальные head/base, dirty diff, доказательства и активные ресурсы. '
                'Не повторяй завершённое исследование и успешные проверки без основания. '
                'До изменений и запуска проверок прими владение командой (из указанной рабочей папки):\n'
                f'{self.command()} accept --source-id {source} --cwd {shlex.quote(data["workspace"])}\n'
                'Команда получает идентификатор нового чата из CODEX_THREAD_ID. Если принятие '
                'неуспешно, не изменяй проект и сообщи точную причину. После принятия продолжай '
                'с next_step до проверенного результата. Сохраняй параллельность независимых задач. '
                'Повторно не создавай чат для той же передачи. Исходный чат после dispatch '
                'прекратил изменения. Сам перенос не разрешает публикацию, push или merge.'
            )
            return {'source_id': source, 'workspace': data['workspace'], 'prompt': prompt}

    def commit(self, source, child, actor):
        self.source_actor(source, actor)
        child = identity(child)
        if child == source:
            raise ValueError('The destination must be a different chat')
        with self.ledger(source) as data:
            if data.get('status') not in ('dispatching', 'created', 'accepted'):
                raise ValueError('No dispatched transfer')
            if data.get('child_id') not in (None, child):
                raise ValueError('A different destination is already recorded')
            data['child_id'] = child
            if data['status'] != 'accepted':
                data['status'] = 'created'
            return dict(data)

    def accept(self, source, actor, cwd):
        actor = identity(actor)
        if actor == identity(source):
            raise ValueError('The source cannot accept its own handoff')
        with self.ledger(source) as data:
            if data.get('status') not in ('dispatching', 'created', 'accepted'):
                raise ValueError('Source has not dispatched the transfer')
            self.checked_manifest(data)
            if self.allowed(cwd) != Path(data['workspace']):
                raise ValueError('Destination must use the exact source workspace')
            if data.get('child_id') not in (None, actor):
                raise ValueError('Another chat owns this continuation')
            data.update(status='accepted', child_id=actor)
            return dict(data)

    def defer(self, source, turn, actor):
        self.source_actor(source, actor)
        with self.ledger(source) as data:
            if data.get('status') in ('dispatching', 'created', 'accepted'):
                raise ValueError('Cannot resume source work after dispatch')
            data.update(status='deferred', notified_turn=turn)
            return dict(data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=Path(os.environ.get(
        'CODEX_HOME', Path.home() / '.codex')) / 'chat-transfer.json')
    subs = parser.add_subparsers(dest='operation', required=True)
    subs.add_parser('hook')
    for name in ('prepare', 'dispatch', 'commit', 'accept', 'defer', 'status'):
        sub = subs.add_parser(name)
        sub.add_argument('--source-id', required=True)
        if name == 'prepare':
            sub.add_argument('--handoff', required=True, type=Path)
        if name == 'commit':
            sub.add_argument('--child-id', required=True)
        if name == 'accept':
            sub.add_argument('--cwd', required=True, type=Path)
        if name == 'defer':
            sub.add_argument('--turn-id', required=True)
    args = parser.parse_args()
    try:
        app = Transfer(args.config)
        actor = os.environ.get('CODEX_THREAD_ID')
        if args.operation == 'hook':
            result = app.hook(json.load(sys.stdin))
        elif args.operation == 'prepare':
            result = app.prepare(args.source_id, args.handoff, actor)
        elif args.operation == 'dispatch':
            result = app.dispatch(args.source_id, actor)
        elif args.operation == 'accept':
            result = app.accept(args.source_id, actor, args.cwd)
        elif args.operation == 'commit':
            result = app.commit(args.source_id, args.child_id, actor)
        elif args.operation == 'defer':
            result = app.defer(args.source_id, args.turn_id, actor)
        else:
            result = app.state(args.source_id)
        print(json.dumps(result, ensure_ascii=False))
    except (ValueError, OSError, KeyError, TypeError) as error:
        if args.operation == 'hook':
            # A broken hook must not abort the user's work or expose transcript text.
            print(json.dumps({'systemMessage': 'Automatic chat transfer unavailable: ' + str(error)}))
        else:
            print(str(error), file=sys.stderr)
            return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
