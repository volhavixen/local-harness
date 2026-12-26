import json
from pathlib import Path
import shutil
import subprocess
import sys
import time
import unittest

import test_stage1

SCRIPT = Path(__file__).with_name('heavy_check.py')


class UnitProfileTests(unittest.TestCase):
    setUp = test_stage1.StageOneTests.setUp
    stop_children = test_stage1.StageOneTests.stop_children
    cli = test_stage1.StageOneTests.cli
    start = test_stage1.StageOneTests.start
    eventually = test_stage1.StageOneTests.eventually
    status = test_stage1.StageOneTests.status
    history = test_stage1.StageOneTests.history
    waiting = test_stage1.StageOneTests.waiting

    def command(self, *args):
        # Inject deterministic telemetry only inside this test interpreter.
        code = (f'import sys; sys.path.insert(0, {str(SCRIPT.parent)!r}); '
                'import heavy_check as q; '
                'q.unit_memory_admission=lambda state,count: '
                '({"reason":"test memory pressure"} if count and '
                '(state/"memory-blocked").exists() else None); '
                'raise SystemExit(q.main())')
        return [sys.executable, '-c', code, '--state-dir', str(self.state), *args]

    def gated(self, label, profile='unit'):
        gate = self.state / (label + '-finish')
        marker = self.state / (label + '-started')
        code = ('from pathlib import Path; import time; '
                f'Path({str(marker)!r}).touch(); p=Path({str(gate)!r}); '
                '\nwhile p.parent.exists() and not p.exists(): time.sleep(.02)')
        child = self.start(label, code, '--profile', profile)
        return child, gate, marker

    def test_two_units_overlap_but_third_waits(self):
        a, ga, ma = self.gated('A')
        self.eventually(ma.exists)
        b, gb, mb = self.gated('B')
        self.eventually(mb.exists)
        c, gc, mc = self.gated('C')
        self.waiting('C')
        self.assertFalse(mc.exists())
        self.assertEqual(len(self.status()['unit_active']), 2)
        ga.touch()
        self.assertEqual(a.wait(timeout=5), 0)
        self.eventually(mc.exists)
        self.assertIsNone(b.poll())
        gb.touch(); gc.touch()
        self.assertEqual(b.wait(timeout=5), 0)
        self.assertEqual(c.wait(timeout=5), 0)

    def test_earlier_exclusive_waiter_prevents_younger_unit_overtaking(self):
        a, ga, ma = self.gated('A')
        self.eventually(ma.exists)
        x, gx, mx = self.gated('exclusive', 'exclusive')
        self.waiting('exclusive')
        b, gb, mb = self.gated('B')
        self.waiting('B')
        self.assertFalse(mb.exists())
        self.assertEqual([r['label'] for r in self.status()['waiting']], ['exclusive', 'B'])
        ga.touch(); self.assertEqual(a.wait(timeout=5), 0)
        self.eventually(mx.exists)
        self.assertFalse(mb.exists())
        gx.touch(); self.assertEqual(x.wait(timeout=5), 0)
        self.eventually(mb.exists)
        gb.touch(); self.assertEqual(b.wait(timeout=5), 0)

    def test_memory_blocks_second_and_younger_units_without_stopping_first(self):
        a, ga, ma = self.gated('A')
        self.eventually(ma.exists)
        block = self.state / 'memory-blocked'
        block.touch()
        b, gb, mb = self.gated('B')
        self.eventually(lambda: any(r.get('memory_wait') for r in self.status()['waiting']))
        c, gc, mc = self.gated('C')
        self.waiting('C')
        self.assertFalse(mb.exists()); self.assertFalse(mc.exists())
        self.assertIsNone(a.poll())
        block.unlink()
        self.eventually(mb.exists)
        self.assertFalse(mc.exists())
        ga.touch(); self.assertEqual(a.wait(timeout=5), 0)
        self.eventually(mc.exists)
        gb.touch(); gc.touch()
        self.assertEqual(b.wait(timeout=5), 0); self.assertEqual(c.wait(timeout=5), 0)

    def test_unit_child_inherits_shared_lock_and_capacity_after_wrapper_death(self):
        a, ga, ma = self.gated('A')
        self.eventually(ma.exists)
        b, gb, mb = self.gated('B')
        self.eventually(mb.exists)
        a.kill(); a.wait(timeout=5)
        x, gx, mx = self.gated('exclusive', 'exclusive')
        self.waiting('exclusive')
        self.assertEqual(len(self.status()['unit_active']), 2)
        gb.touch(); self.assertEqual(b.wait(timeout=5), 0)
        self.assertFalse(mx.exists())
        ga.touch()
        self.eventually(mx.exists)
        gx.touch(); self.assertEqual(x.wait(timeout=5), 0)
        orphan = next(r for r in self.history() if r['label'] == 'A')
        self.assertEqual(orphan['outcome'], 'unknown')
        self.assertIsNone(orphan['exit_code'])

    def test_normal_child_exit_keeps_fork_descendant_counted(self):
        gate, marker = self.state/'fork-finish', self.state/'fork-started'
        self.addCleanup(gate.touch)
        code = ('import os,time; from pathlib import Path; '
                '\nif os.fork(): os._exit(0)\n'
                f'Path({str(marker)!r}).touch(); p=Path({str(gate)!r})\n'
                'while p.parent.exists() and not p.exists(): time.sleep(.02)\nos._exit(0)')
        a = self.start('fork', code, '--profile', 'unit')
        self.eventually(marker.exists)
        self.assertEqual(a.wait(timeout=5), 0)
        b, gb, mb = self.gated('B')
        self.eventually(mb.exists)
        c, gc, mc = self.gated('C')
        self.waiting('C')
        self.assertFalse(mc.exists())
        self.assertEqual(len(self.status()['unit_active']), 2)
        gate.touch()
        self.eventually(mc.exists)
        gb.touch(); gc.touch()
        self.assertEqual(b.wait(timeout=5), 0); self.assertEqual(c.wait(timeout=5), 0)
        orphan = next(r for r in self.history() if r['label'] == 'fork')
        self.assertEqual(orphan['outcome'], 'unknown')

    def test_pytest_compact_xdist_cannot_override_one_worker(self):
        for flag in ('-nauto', '-nlogical', '--numprocesses=auto', '-f', '--looponfail'):
            r = self.cli('--profile','unit','--runner','pytest','--',sys.executable,'-c','pass',flag)
            self.assertEqual(r.returncode, 2, flag)

    def test_pytest_unit_disables_xdist_from_project_defaults(self):
        r = self.cli('--profile','unit','--runner','pytest','--',sys.executable,'-c',
                     'import sys; print(sys.argv[1:])')
        self.assertEqual(r.returncode,0,r.stderr)
        self.assertIn('no:xdist',r.stdout)

    def test_slow_memory_sensor_does_not_hold_shared_metadata_lock(self):
        gate, entered = self.state/'probe-finish', self.state/'probe-started'
        self.addCleanup(gate.touch)
        original = self.command
        def command(*args):
            argv = original(*args)
            argv[2] = (f'import sys,time; from pathlib import Path; sys.path.insert(0,{str(SCRIPT.parent)!r}); '
                       'import heavy_check as q\n'
                       'def probe(state,count):\n'
                       f' Path({str(entered)!r}).touch()\n'
                       f' while not Path({str(gate)!r}).exists(): time.sleep(.02)\n'
                       ' return None\nq.unit_memory_admission=probe\nraise SystemExit(q.main())')
            return argv
        self.command = command
        a, ga, ma = self.gated('A')
        self.eventually(entered.exists)
        status = subprocess.Popen(original('--status'),stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        self.children.append(status)
        blocked = False
        try:
            status.communicate(timeout=1)
        except subprocess.TimeoutExpired:
            blocked = True
        finally:
            gate.touch()
            status.communicate(timeout=5)
        self.eventually(ma.exists)
        ga.touch(); self.assertEqual(a.wait(timeout=5),0)
        self.assertFalse(blocked,'Memory telemetry blocked status/other admissions under metadata.lock')

    def test_legacy_exclusive_lock_blocks_new_units_without_replacing_lock(self):
        gate, marker = self.state/'legacy-finish', self.state/'legacy-started'
        code = ('import fcntl,time; from pathlib import Path; '
                f'f=open({str(self.state / "slot.lock")!r},"a+"); '
                'fcntl.flock(f,fcntl.LOCK_EX); '
                f'Path({str(marker)!r}).touch(); p=Path({str(gate)!r}); '
                '\nwhile p.parent.exists() and not p.exists(): time.sleep(.02)')
        legacy = subprocess.Popen([sys.executable, '-c', code])
        self.children.append(legacy)
        self.eventually(marker.exists)
        inode = (self.state/'slot.lock').stat().st_ino
        a, ga, ma = self.gated('A')
        self.waiting('A')
        self.assertFalse(ma.exists()); self.assertIsNone(legacy.poll())
        gate.touch(); self.assertEqual(legacy.wait(timeout=5), 0)
        self.eventually(ma.exists)
        self.assertEqual((self.state/'slot.lock').stat().st_ino, inode)
        ga.touch(); self.assertEqual(a.wait(timeout=5), 0)

    def test_screen_reservation_is_exclusive_with_units(self):
        a, ga, ma = self.gated('A')
        self.eventually(ma.exists)
        screen = subprocess.Popen(self.command('--reserve-screens', 'screens'),
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.children.append(screen)
        self.waiting('screens')
        b, gb, mb = self.gated('B')
        self.waiting('B')
        ga.touch(); self.assertEqual(a.wait(timeout=5), 0)
        token = self.eventually(lambda: (self.status()['active'] or {}).get('token'))
        self.assertFalse(mb.exists())
        self.assertEqual(self.cli('--release', token).returncode, 0)
        self.assertEqual(screen.wait(timeout=5), 0)
        self.eventually(mb.exists)
        gb.touch(); self.assertEqual(b.wait(timeout=5), 0)

    def test_unit_cli_rejects_parallel_workers_watch_build_and_browser(self):
        for args in [('--workers','2'), ('--class','light'), ('--runner','playwright')]:
            r = self.cli('--profile','unit',*args,'--',sys.executable,'-c','pass')
            self.assertEqual(r.returncode, 2)
        r = self.cli('--profile','unit','--runner','vitest','--',sys.executable,'-c','pass','--browser.enabled')
        self.assertEqual(r.returncode,2)
        for command in [('pnpm','build'),('pnpm','test:e2e'),('vitest','--watch'),
                        ('pnpm','exec','vitest'),('vitest','--watchAll'),('pnpm','test:ci')]:
            r = self.cli('--profile','unit','--',*command)
            self.assertEqual(r.returncode, 2)

    def test_unit_worker_count_is_fixed_and_exit_code_preserved(self):
        code = ('import os,sys; print(sys.argv[1:]); '
                'assert all(os.environ.get("VITEST_"+bound+"_"+pool)=="1" '
                'for bound in ("MIN","MAX") for pool in ("THREADS","FORKS")); '
                'raise SystemExit(7)')
        r = self.cli('--profile','unit','--runner','vitest','--',sys.executable,'-c',code)
        self.assertEqual(r.returncode, 7, r.stderr)
        self.assertIn('--maxWorkers=1', r.stdout)
        self.assertNotIn('--minWorkers', r.stdout)
        self.assertEqual(self.status()['unit_active'], [])

    @unittest.skipUnless(shutil.which('node'), 'Native Node runtime is not installed')
    def test_native_node_tests_are_serial_and_preserve_exit_code(self):
        test = self.state / 'serial.test.cjs'
        test.write_text("const {test}=require('node:test');\n"
                        "const assert=require('node:assert/strict');\n"
                        "test('serial invocation',()=>assert.ok(process.execArgv.includes('--test-concurrency=1')));\n")
        for runner in ([], ['--runner', 'node']):
            with self.subTest(runner=runner):
                result = self.cli('--profile', 'unit', *runner, '--',
                                  shutil.which('node'), '--test', str(test))
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn('pass 1', result.stdout)
                self.assertEqual(self.history()[0]['runner'], 'node')
        test.write_text("const {test}=require('node:test');\n"
                        "test('intentional failure',()=>{throw new Error('negative control')});\n")
        result = self.cli('--profile', 'unit', '--', 'node', '--test', str(test))
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn('negative control', result.stdout)
        self.assertEqual(self.history()[0]['exit_code'], 1)
        self.assertEqual(self.status()['unit_active'], [])

    def test_native_node_runner_rejects_non_test_commands_and_worker_override(self):
        for command in [('node', 'script.js', '--test'), ('node', '-e', 'pass', '--test'),
                        ('python3', '--test'), ('node', '--test', '--test-concurrency=2'),
                        ('node', '--test', '--test-concurrency', '2'),
                        ('node', '--test', '--watch')]:
            with self.subTest(command=command):
                result = self.cli('--profile', 'unit', '--runner', 'node', '--', *command)
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                self.assertEqual(self.history(), [], 'Invalid command must not enter the queue')


if __name__ == '__main__':
    unittest.main()
