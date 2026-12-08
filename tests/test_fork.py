"""Offline regression for the fork working-copy feature.

Covers:
- normal fork: exact window version numbers/lengths/bytes and independent
  ``serve`` restart with divergent edits;
- source-side concurrency: two simultaneous forks to one new target, at most
  one success;
- the seed-64127 round-7 pause acceptance (v60 snapshot, rounds 8-9 advance
  the source to v68, target still reads 53..60) plus the 20 MiB copy budget;
- SIGKILL recovery at the pre-commit and post-commit durability boundaries.
"""
import base64
import json
import shutil
import subprocess
import tempfile
import threading
import unittest
from pathlib import Path

from tests.fork_support import (PEAK_LIMIT_BYTES, ForkCall, fork_call_sync,
                                run_functional, run_kill_replay)
from tests.support import PYTHON, ROOT, Client, Service, good, splice


class ForkUnitTests(unittest.TestCase):
    def workspace(self):
        temp = tempfile.TemporaryDirectory(prefix='fork-test-')
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def test_stale_expected_existing_target_and_normal_copy(self):
        workspace = self.workspace()
        with Service(workspace) as service, Client(service.ready()) as client:
            data = b''
            for version, payload in enumerate((b'alpha', b'beta', b'gamma', b'delta'), start=1):
                batch = [(len(data), 0, payload)]
                response = good(splice(client, version - 1, batch))
                self.assertEqual(response['version'], version)
                data += payload
            status = good(client.request('status'))
            self.assertEqual(status['version'], 4)

            stale = client.request('fork', expected_version=99,
                                    target=str(workspace / 'stale-target'))
            self.assertEqual(stale['ok'], False)
            self.assertEqual(stale['error'], 'conflict')
            self.assertFalse((workspace / 'stale-target').exists())

            existing = workspace / 'existing-target'
            existing.mkdir()
            sentinel = existing / 'editor-notes.txt'
            sentinel.write_bytes(b'do not touch')
            rejected = client.request('fork', expected_version=4, target=str(existing))
            self.assertEqual(rejected['ok'], False)
            self.assertEqual(rejected['error'], 'conflict')
            self.assertEqual(sentinel.read_bytes(), b'do not touch')
            self.assertEqual(sorted(p.name for p in existing.iterdir()), ['editor-notes.txt'])

            target = workspace / 'copy-target'
            result = good(fork_call_sync(service.ready(), 4, target))
            self.assertEqual(result['version'], 4)
            # A young store retains version 0 together with all four commits.
            self.assertEqual(result['versions'], [0, 1, 2, 3, 4])
            self.assertTrue((target / 'HEAD').exists())
            # Forking never advanced the source.
            self.assertEqual(good(client.request('status'))['version'], 4)

        with Service(workspace, data_name='copy-target') as target, Client(target.ready()) as reader:
            expected = [b'', b'alpha', b'alphabeta', b'alphabetagamma', b'alphabetagammadelta']
            for version, want in enumerate(expected):
                view = good(reader.request('open_view', version=version))
                read = good(reader.request('read', handle=view['handle'], offset=0,
                                           length=len(want)))
                self.assertEqual(base64.b64decode(read['data_b64']), want)
                good(reader.request('close_view', handle=view['handle']))
            edit = [(0, 0, b'TARGET-OWN')]
            response = good(splice(reader, 4, edit))
            self.assertEqual(response['version'], 5)
            self.assertEqual(response['length'], len(expected[-1]) + len(b'TARGET-OWN'))

        # The rejected repeat request to the now-existing target stays rejected.
        with Service(workspace) as source, Client(source.ready()) as client:
            repeat = client.request('fork', expected_version=4,
                                    target=str(workspace / 'copy-target'))
            self.assertEqual(repeat['ok'], False)

    def test_concurrent_forks_to_same_new_target(self):
        workspace = self.workspace()
        with Service(workspace) as service, Client(service.ready()) as client:
            for version in range(10):
                good(splice(client, version, [(version, 0, f'v{version}-'.encode() * 4)]))
            endpoint = service.ready()
            target = workspace / 'race-target'
            calls = [ForkCall(endpoint, 10, target) for _ in range(2)]
            for call in calls:
                call.start()
            outcomes = [call.join_result(120) for call in calls]
            responses = [response for response, error in outcomes]
            errors = [error for _response, error in outcomes]
            self.assertTrue(all(error is None for error in errors), errors)
            successes = [r for r in responses if r and r.get('ok')]
            failures = [r for r in responses if r and r.get('ok') is False]
            self.assertEqual(len(successes), 1, responses)
            self.assertEqual(len(failures), 1, responses)
            self.assertEqual(failures[0]['error'], 'conflict')
            self.assertEqual(successes[0]['versions'], list(range(3, 11)))
            self.assertTrue((target / 'HEAD').exists())

            # A third sequential request to the same target is refused.
            repeat = client.request('fork', expected_version=10, target=str(target))
            self.assertEqual(repeat['ok'], False)

        with Service(workspace, data_name='race-target') as target, Client(target.ready()) as reader:
            status = good(reader.request('status'))
            self.assertEqual((status['version'], status['min_version'], status['max_version']),
                             (10, 3, 10))

    @unittest.skipUnless(
        __import__('tests.support', fromlist=['transport']).transport() == 'tcp_loopback',
        'CLI fork subcommand requires TCP loopback')
    def test_fork_cli_subcommand(self):
        workspace = self.workspace()
        with Service(workspace) as service, Client(service.ready()) as client:
            good(splice(client, 0, [(0, 0, b'cli-fork-bytes')]))
            port = service.ready() if isinstance(service.ready(), int) else None
        # service.ready() returns the port for TCP; reopen to keep the service
        # alive through the CLI invocation.
        with Service(workspace) as service:
            port = service.ready()
            target = workspace / 'cli-target'
            proc = subprocess.run(PYTHON + ['-m', 'durable_byte_rope', 'fork', '--port',
                                            str(port), '--expected-version', '1',
                                            '--target', str(target)],
                                   cwd=ROOT, capture_output=True, timeout=30)
            self.assertEqual(proc.returncode, 0, proc.stderr.decode())
            record = json.loads(proc.stdout.decode().strip().splitlines()[-1])
            self.assertTrue(record['ok'], record)
            self.assertEqual(record['version'], 1)
            self.assertTrue((target / 'HEAD').exists())
            # The CLI exits non-zero on a rejected fork.
            bad = subprocess.run(PYTHON + ['-m', 'durable_byte_rope', 'fork', '--port',
                                         str(port), '--expected-version', '1',
                                         '--target', str(target)],
                               cwd=ROOT, capture_output=True, timeout=30)
            self.assertEqual(bad.returncode, 1)


class ForkAcceptanceRegression(unittest.TestCase):
    def workspace(self):
        temp = tempfile.TemporaryDirectory(prefix='fork-accept-test-')
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def test_seed_64127_paused_scenario_with_space_budget(self):
        report = run_functional(self.workspace() / 'functional')
        self.assertTrue(report['all_checks_passed'], report['checks'])
        self.assertLessEqual(report['peak_copy_bytes'], PEAK_LIMIT_BYTES)
        self.assertEqual(report['paused_wave_versions'], [64, 68])
        self.assertEqual(report['round8_compact']['generation'], 1)

    def test_sigkill_before_target_is_visible(self):
        result = run_kill_replay(self.workspace() / 'kill', 'before_commit')
        self.assertTrue(result['passed'], result)
        self.assertTrue(result['target_absent_after_kill'])
        self.assertEqual(result['stray_files_after_kill'], [])
        self.assertEqual(result['recovered_source'], {'version': 68, 'generation': 1})
        self.assertTrue(result['refork_ok'])
        self.assertEqual(result['refork_versions'], list(range(61, 69)))

    def test_sigkill_after_target_committed(self):
        result = run_kill_replay(self.workspace() / 'kill', 'after_commit')
        self.assertTrue(result['passed'], result)
        self.assertTrue(result['target_durable_after_kill'])
        self.assertEqual(result['recovered_source'], {'version': 68, 'generation': 1})
        self.assertEqual(result['target_status'],
                         {'version': 60, 'generation': 1, 'min_version': 53, 'max_version': 60})
        self.assertTrue(result['refork_rejected'])
        self.assertTrue(result['target_files_unchanged_by_reject'])


if __name__ == '__main__':
    unittest.main(verbosity=2)
