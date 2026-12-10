"""Behavioral checks for automatic continuation; no model/network calls."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest

SPEC = importlib.util.spec_from_file_location('transfer', Path(__file__).with_name('transfer.py'))
transfer = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(transfer)
SOURCE = '00000000-0000-0000-0000-000000000001'
CHILD = '00000000-0000-0000-0000-000000000002'


class TransferTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name).resolve()
        self.cwd = self.root / 'workspace'
        self.cwd.mkdir()
        self.config = self.root / 'config.json'
        self.config.write_text(json.dumps({
            'enabled': True, 'threshold_tokens': 100000,
            'state_dir': str(self.root / 'state'),
            'allowed_roots': [str(self.root)],
        }))
        self.app = transfer.Transfer(self.config)
        self.transcript = self.root / 'session.jsonl'
        self.manifest = self.root / 'handoff.json'
        self.data = {
            'workspace': str(self.cwd), 'goal': 'Finish the existing task',
            'user_request': 'Continue the authorized task automatically.',
            'authorized_actions': ['Local changes and checks'],
            'constraints': ['No publishing'], 'decisions': ['Keep existing API'],
            'progress': ['Baseline checked'], 'evidence': ['task.md'],
            'verification': ['Targeted checks remain'],
            'next_step': 'Run the affected check', 'resources': [],
            'active_agents': [], 'ready': True, 'completed': False,
        }
        self.write_manifest()

    def write_manifest(self):
        self.manifest.write_text(json.dumps(self.data))

    def event(self, tokens=100000, source='vscode', **extra):
        entries = [
            {'type': 'session_meta', 'payload': {'id': SOURCE, 'source': source}},
            {'type': 'token_usage_record', 'payload': {'usage': {
                'input_tokens': tokens - 100, 'output_tokens': 100,
                'total_tokens': tokens * 99}}},
        ]
        self.transcript.write_text('\n'.join(json.dumps(x) for x in entries) + '\n')
        return {'session_id': SOURCE, 'turn_id': 'turn-1', 'cwd': str(self.cwd),
                'hook_event_name': 'PostToolUse',
                'transcript_path': str(self.transcript), **extra}

    def prepare(self):
        return self.app.prepare(SOURCE, self.manifest, SOURCE)

    def test_threshold_uses_latest_request_not_cumulative(self):
        self.assertEqual(self.app.hook(self.event(99999)), {})
        result = self.app.hook(self.event(100000))
        self.assertIn('additionalContext', result['hookSpecificOutput'])
        self.assertEqual(self.app.hook(self.event(100001)), {})

    def test_subagent_is_never_transferred_even_with_parent_session_id(self):
        self.assertEqual(self.app.hook(self.event(source={'subagent': {}})), {})
        self.assertEqual(self.app.hook(self.event(agent_id='child')), {})

    def test_compaction_discards_old_usage(self):
        event = self.event()
        with self.transcript.open('a') as f:
            f.write(json.dumps({'type': 'compacted', 'payload': {}}) + '\n')
        self.assertEqual(self.app.hook(event), {})

    def test_truncated_last_record_and_missing_metadata_do_not_trigger(self):
        event = self.event(99999)
        with self.transcript.open('a') as f:
            f.write('{broken')
        self.assertEqual(self.app.hook(event), {})
        self.transcript.write_text('{}\n')
        self.assertEqual(self.app.hook(event), {})

    def test_disabled_and_outside_workspace(self):
        event = self.event(cwd='/')
        self.assertEqual(self.app.hook(event), {})
        config = json.loads(self.config.read_text())
        config['enabled'] = False
        self.config.write_text(json.dumps(config))
        self.assertEqual(transfer.Transfer(self.config).hook(self.event()), {})

    def test_stop_continues_only_once_and_not_inside_stop_loop(self):
        result = self.app.hook(self.event(hook_event_name='Stop'))
        self.assertEqual(result['decision'], 'block')
        self.assertEqual(self.app.hook(self.event(hook_event_name='Stop')), {})
        self.assertEqual(self.app.hook(self.event(hook_event_name='Stop',
                                                 turn_id='turn-2', stop_hook_active=True)), {})

    def test_defer_allows_completion_without_creating_chat(self):
        self.app.hook(self.event())
        self.app.defer(SOURCE, 'turn-1', SOURCE)
        self.assertEqual(self.app.hook(self.event(hook_event_name='Stop')), {})
        self.assertIn('hookSpecificOutput', self.app.hook(self.event(turn_id='turn-2')))

    def test_stop_still_prompts_after_post_tool_notification(self):
        self.assertIn('hookSpecificOutput', self.app.hook(self.event()))
        self.assertEqual(self.app.hook(self.event(hook_event_name='Stop'))['decision'], 'block')
        self.assertEqual(self.app.hook(self.event(hook_event_name='Stop')), {})

    def test_prepared_transfer_resumes_after_interruption_even_below_threshold(self):
        self.app.hook(self.event())
        self.prepare()
        result = self.app.hook(self.event(1000, turn_id='turn-2'))
        self.assertIn(str(self.manifest), result['hookSpecificOutput']['additionalContext'])
        self.assertEqual(self.app.state(SOURCE)['status'], 'prepared')
        self.assertEqual(self.app.hook(self.event(1000, hook_event_name='Stop',
                                                 turn_id='turn-2'))['decision'], 'block')

    def test_prepare_rejects_completed_unready_active_agents_and_incomplete_handoff(self):
        for field, value in [('completed', True), ('ready', False), ('active_agents', ['running']),
                             ('goal', ''), ('next_step', '')]:
            with self.subTest(field=field):
                original = self.data[field]
                self.data[field] = value
                self.write_manifest()
                with self.assertRaises(ValueError):
                    self.prepare()
                self.data[field] = original

    def test_prepare_rejects_outside_and_oversized_manifest(self):
        self.data['workspace'] = '/'
        self.write_manifest()
        with self.assertRaises(ValueError):
            self.prepare()
        self.data['workspace'] = str(self.cwd)
        self.data['goal'] = 'x' * 17000
        self.write_manifest()
        with self.assertRaises(ValueError):
            self.prepare()

    def test_dispatch_is_at_most_once_across_concurrent_calls(self):
        self.prepare()
        outcomes = []
        def dispatch():
            try:
                outcomes.append(self.app.dispatch(SOURCE, SOURCE))
            except ValueError:
                outcomes.append(None)
        threads = [threading.Thread(target=dispatch) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sum(x is not None for x in outcomes), 1)
        self.assertEqual(self.app.state(SOURCE)['status'], 'dispatching')
        with self.assertRaises(ValueError):
            self.prepare()  # A lost create response must never enable another dispatch.

    def test_handoff_tamper_blocks_dispatch_and_accept(self):
        self.prepare()
        self.data['next_step'] = 'Unexpected change'
        self.write_manifest()
        with self.assertRaises(ValueError):
            self.app.dispatch(SOURCE, SOURCE)
        self.data['next_step'] = 'Run the affected check'
        self.write_manifest()
        self.app.dispatch(SOURCE, SOURCE)
        self.data['next_step'] = 'Changed after dispatch'
        self.write_manifest()
        with self.assertRaises(ValueError):
            self.app.accept(SOURCE, CHILD, self.cwd)

    def test_child_can_accept_before_source_records_create_result(self):
        self.prepare()
        request = self.app.dispatch(SOURCE, SOURCE)
        self.assertIn(str(self.manifest), request['prompt'])
        self.assertLess(len(request['prompt']), 5000)
        self.app.accept(SOURCE, CHILD, self.cwd)
        self.app.commit(SOURCE, CHILD, SOURCE)
        self.assertEqual(self.app.state(SOURCE)['status'], 'accepted')
        with self.assertRaises(ValueError):
            self.app.accept(SOURCE, '00000000-0000-0000-0000-000000000003', self.cwd)

    def test_accept_requires_exact_workspace_and_distinct_child(self):
        self.prepare()
        self.app.dispatch(SOURCE, SOURCE)
        for actor, cwd in [(SOURCE, self.cwd), (CHILD, self.root)]:
            with self.assertRaises(ValueError):
                self.app.accept(SOURCE, actor, cwd)

    def test_child_id_receipt_blocks_wrong_recipient_and_redirects_source(self):
        self.prepare()
        self.app.dispatch(SOURCE, SOURCE)
        self.app.commit(SOURCE, CHILD, SOURCE)
        with self.assertRaises(ValueError):
            self.app.accept(SOURCE, '00000000-0000-0000-0000-000000000003', self.cwd)
        result = self.app.hook(self.event(hook_event_name='UserPromptSubmit'))
        self.assertIn(CHILD, result['hookSpecificOutput']['additionalContext'])
        self.assertEqual(self.app.hook(self.event()), {})

    def test_invalid_identity_and_wrong_source_actor(self):
        with self.assertRaises(ValueError):
            self.app.state('../escape')
        with self.assertRaises(ValueError):
            self.app.prepare(SOURCE, self.manifest, CHILD)

    def test_real_hook_subprocess_protocol(self):
        event = self.event()
        p = subprocess.run([sys.executable, str(Path(transfer.__file__)),
                            '--config', str(self.config), 'hook'],
                           input=json.dumps(event), text=True, capture_output=True)
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertIn('hookSpecificOutput', json.loads(p.stdout))


if __name__ == '__main__':
    unittest.main()
