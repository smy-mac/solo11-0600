"""Offline regression for atomic multi-batch group commits.

Covers:
* ordered per-batch versions and exact bytes after every batch;
* whole-group rejection when a later batch is illegal, with no version
  advance, no content change and no managed-file growth;
* the mandated three-valid / fourth-overrun scenario followed by a
  corrected group resubmitted from the same expected version;
* two connections racing with the same expected version;
* group commits interleaved with concurrent compaction, always matching
  one complete total order;
* the pre-publication pause: old default view and existing handles stay
  usable while group versions cannot be opened;
* SIGKILL replay at the group-before and group-after publication
  boundaries, full window byte checks, then ordinary edit + compaction +
  restart readback.
"""
import base64
import random
import signal
import threading
import unittest
from pathlib import Path
import tempfile

from durable_byte_rope.wire import receive, send
from tests.support import (Client, Gate, Service, check_version, check_view,
                           commit_group, files, good, group_wire, managed_total,
                           oracle, splice)

BASE = b'ABCDEFGH'

# Four batches applied to BASE (version 1).  Every batch is legal and the
# group occupies versions 2..5.  Batch 4 replaces the final 'Z' of the
# batch-3 intermediate object 1234EFGHXYZ.
GROUP_FIXED = [
    [(0, 0, b'1234')],
    [(4, 4, b'')],
    [(8, 0, b'XYZ')],
    [(10, 1, b'!')],
]

# Same first three batches, but batch four deletes five bytes starting at
# offset 10 of an 11-byte intermediate object (only one byte is deletable).
GROUP_BAD = GROUP_FIXED[:3] + [[(10, 5, b'')]]


def group_bytes(base, group):
    data = base
    out = []
    for batch in group:
        data = oracle(data, batch)
        out.append(data)
    return out


FIXED_BYTES = group_bytes(BASE, GROUP_FIXED)


class GroupTests(unittest.TestCase):
    def workspace(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def test_group_commits_ordered_versions_and_exact_bytes(self):
        with Service(self.workspace()) as service, Client(service.ready()) as client:
            good(splice(client, 0, [(0, 0, BASE)]))
            response = good(commit_group(client, 1, GROUP_FIXED))
            self.assertEqual(response['ok'], True)
            self.assertEqual([item['version'] for item in response['results']], [2, 3, 4, 5])
            self.assertEqual([item['length'] for item in response['results']],
                             [len(data) for data in FIXED_BYTES])
            self.assertEqual(response['versions'], [2, 3, 4, 5])
            self.assertEqual(response['lengths'], [len(data) for data in FIXED_BYTES])
            self.assertEqual((response['version'], response['length']), (5, len(FIXED_BYTES[-1])))
            for version, data in enumerate(FIXED_BYTES, start=2):
                check_version(client, version, data)
            head = good(client.request('open_view'))
            self.assertEqual((head['version'], head['length']), (5, len(FIXED_BYTES[-1])))
            check_view(client, head, FIXED_BYTES[-1])
            good(client.request('close_view', handle=head['handle']))
            # A one-batch group is equivalent to one splice and returns one result.
            one = good(commit_group(client, 5, [[(0, 0, b'?')]]))
            self.assertEqual([item['version'] for item in one['results']], [6])
            self.assertEqual(one['length'], len(FIXED_BYTES[-1]) + 1)
            check_version(client, 6, oracle(FIXED_BYTES[-1], [(0, 0, b'?')]))
            # Compatibility alias for the operation name and wrapped batch form.
            alias = good(client.request('splice_group', expected_version=6, batches=[
                {'edits': [{'offset': 0, 'delete_length': 0,
                            'insert_b64': base64.b64encode(b'!').decode()}]}]))
            self.assertEqual(alias['results'][0]['version'], 7)

    def test_group_request_validation(self):
        with Service(self.workspace()) as service, Client(service.ready()) as client:
            good(splice(client, 0, [(0, 0, b'x')]))
            snapshot = files(service.root)
            self.assertEqual(commit_group(client, 1, [])['error'], 'invalid')
            self.assertEqual(client.request('commit_group', expected_version=1,
                                             batches=[[] for _ in range(5)])['error'], 'invalid')
            seventeen = [{'offset': 0, 'delete_length': 0, 'insert_b64': ''} for _ in range(17)]
            self.assertEqual(client.request('commit_group', expected_version=1,
                                             batches=[seventeen])['error'], 'invalid')
            self.assertEqual(client.request('commit_group', expected_version=1,
                                             batches=[{'unexpected': []}])['error'], 'invalid')
            self.assertEqual(client.request('commit_group', expected_version=1,
                                             batches=[[{'offset': 0, 'delete_length': 0,
                                                        'insert_b64': 'not base64!!'}]])['error'],
                             'invalid')
            self.assertEqual(client.request('commit_group', expected_version=1,
                                             batches=[[{'offset': 99, 'delete_length': 0,
                                                        'insert_b64': ''}]])['error'], 'invalid')
            self.assertEqual(client.request('commit_group', expected_version=1,
                                             batches=[[{'offset': 0, 'delete_length': 0,
                                                        'insert_b64': ''}]],
                                             unexpected=1)['error'], 'invalid')
            status = good(client.request('status'))
            self.assertEqual(status['version'], 1)
            self.assertEqual(files(service.root), snapshot)

    def test_atomic_rejection_three_valid_then_overrun_and_retry(self):
        workspace = self.workspace()
        with Service(workspace) as service, Client(service.ready()) as client:
            good(splice(client, 0, [(0, 0, BASE)]))
            status_before = good(client.request('status'))
            snapshot_before = files(service.root)
            sizes_before = {name: path.stat().st_size for name, path in
                            ((p.name, p) for p in service.root.iterdir())}

            rejected = commit_group(client, 1, GROUP_BAD)
            self.assertEqual(rejected['ok'], False)
            self.assertEqual(rejected['error'], 'invalid')
            # Batch four addresses offset 10 of an 11-byte intermediate, so
            # at most one byte may be deleted; the bound is reported.
            self.assertIn('[0, 1]', rejected.get('message', ''))

            # Nothing advanced, nothing changed on disk, no managed growth.
            status_after = good(client.request('status'))
            self.assertEqual(status_after['version'], 1)
            self.assertEqual(status_after['length'], len(BASE))
            self.assertEqual(status_after['committed_wal_bytes'], status_before['committed_wal_bytes'])
            self.assertEqual(status_after['managed_bytes'], status_before['managed_bytes'])
            self.assertEqual(status_after['managed_files'], status_before['managed_files'])
            self.assertEqual(files(service.root), snapshot_before)
            sizes_after = {p.name: p.stat().st_size for p in service.root.iterdir()}
            self.assertEqual(sizes_after, sizes_before)
            check_version(client, 0, b'')
            check_version(client, 1, BASE)

            # The same expected version accepts the corrected whole group.
            accepted = good(commit_group(client, 1, GROUP_FIXED))
            self.assertEqual([item['version'] for item in accepted['results']], [2, 3, 4, 5])
            for version, data in enumerate(FIXED_BYTES, start=2):
                check_version(client, version, data)
            # Retrying the original (now stale) expected version conflicts.
            self.assertEqual(commit_group(client, 1, GROUP_FIXED)['error'], 'conflict')
            status = good(client.request('status'))
            self.assertEqual(status['version'], 5)
            self.assertEqual(status['min_version'], 0)
            self.assertEqual(status['max_version'], 5)

    def test_two_connections_same_expected_one_group_wins(self):
        workspace = self.workspace()
        with Service(workspace) as service:
            port = service.ready()
            barrier = threading.Barrier(2, timeout=15)
            outcomes = []
            lock = threading.Lock()

            def race(group, tag):
                with Client(port) as client:
                    barrier.wait()
                    response = commit_group(client, 0, group)
                with lock:
                    outcomes.append((tag, response))

            group_a = [[(0, 0, b'AAAA')], [(4, 0, b'aa')]]
            group_b = [[(0, 0, b'BBBB')], [(4, 0, b'bb')]]
            threads = [threading.Thread(target=race, args=(group_a, 'A')),
                       threading.Thread(target=race, args=(group_b, 'B'))]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(20)
            self.assertEqual(len(outcomes), 2)
            winners = [tag for tag, response in outcomes if response.get('ok')]
            losers = [(tag, response) for tag, response in outcomes if not response.get('ok')]
            self.assertEqual(len(winners), 1, outcomes)
            self.assertEqual(len(losers), 1)
            self.assertEqual(losers[0][1]['error'], 'conflict')
            winner_tag = winners[0]
            winner_group = group_a if winner_tag == 'A' else group_b
            winner_bytes = group_bytes(b'', winner_group)
            with Client(port) as client:
                status = good(client.request('status'))
                self.assertEqual(status['version'], 2)
                for version, data in enumerate(winner_bytes, start=1):
                    check_version(client, version, data)
                # The losing group's payloads never became readable content.
                head = good(client.request('open_view'))
                head_data = winner_bytes[-1]
                view = good(client.request('read', handle=head['handle'], offset=0,
                                          length=len(head_data)))
                self.assertEqual(base64.b64decode(view['data_b64']), head_data)
                good(client.request('close_view', handle=head['handle']))

    def test_group_commits_interleaved_with_compaction_match_one_order(self):
        workspace = self.workspace()
        groups = []
        expected_by_version = {0: b''}
        data = b''
        version = 0
        rng_state = 12345
        for g in range(14):
            count = 1 + g % 4
            group = []
            for b in range(count):
                rng_state = (rng_state * 1103515245 + 12345) & 0x7fffffff
                payload = f'g{g}b{b}-{rng_state % 100000}-'.encode()
                batch = [(len(data), 0, payload)]
                data = oracle(data, batch)
                group.append(batch)
                version += 1
                expected_by_version[version] = data
            groups.append(group)
        total_versions = version

        with Service(workspace) as service:
            port = service.ready()
            stop = threading.Event()
            errors = []

            def writer():
                try:
                    with Client(port) as client:
                        current = 0
                        for group in groups:
                            # Deterministic bytes are known before submission.
                            response = good(commit_group(client, current, group))
                            self.assertEqual([item['version'] for item in response['results']],
                                             list(range(current + 1, current + 1 + len(group))))
                            current += len(group)
                except Exception as exc:  # pragma: no cover - reported via errors
                    errors.append(('writer', exc))

            def compactor():
                try:
                    with Client(port) as client:
                        while not stop.is_set():
                            response = client.request('compact')
                            if not response.get('ok'):
                                errors.append(('compact', response))
                                return
                except Exception as exc:  # pragma: no cover
                    errors.append(('compactor', exc))

            def verifier():
                try:
                    with Client(port) as client:
                        while not stop.is_set():
                            status = client.request('status')
                            if not status.get('ok'):
                                errors.append(('verify-status', status))
                                return
                            for candidate in range(status['min_version'], status['max_version'] + 1):
                                view = client.request('open_view', version=candidate)
                                if not view.get('ok'):
                                    if view.get('error') != 'version_unavailable':
                                        errors.append(('open', view))
                                    continue
                                handle = view['handle']
                                length = view['length']
                                read = client.request('read', handle=handle, offset=0, length=length)
                                if not read.get('ok'):
                                    errors.append(('read', read))
                                else:
                                    actual = base64.b64decode(read['data_b64'])
                                    expected = expected_by_version.get(candidate)
                                    if expected is not None and actual != expected:
                                        errors.append(('bytes', candidate, len(actual), len(expected)))
                                good(client.request('close_view', handle=handle))
                except Exception as exc:  # pragma: no cover
                    errors.append(('verifier', exc))

            threads = [threading.Thread(target=writer), threading.Thread(target=compactor),
                       threading.Thread(target=verifier)]
            for thread in threads:
                thread.start()
            threads[0].join(30)
            self.assertFalse(threads[0].is_alive())
            stop.set()
            threads[1].join(10)
            threads[2].join(10)
            self.assertFalse(threads[1].is_alive())
            self.assertFalse(threads[2].is_alive())
            self.assertEqual(errors, [])

            with Client(port) as client:
                status = good(client.request('status'))
                self.assertEqual(status['version'], total_versions)
                self.assertEqual(status['max_version'], total_versions)
                self.assertEqual(status['min_version'], max(1, total_versions - 7))
                for candidate in range(status['min_version'], status['max_version'] + 1):
                    check_version(client, candidate, expected_by_version[candidate])
                compact = good(client.request('compact'))
                self.assertEqual(compact['generation'], status['generation'] + 1)
                for candidate in range(status['min_version'], status['max_version'] + 1):
                    check_version(client, candidate, expected_by_version[candidate])
                status = good(client.request('status'))
                self.assertEqual(status['active_views'], 0)

    def test_pause_before_publication_keeps_old_view_and_hides_group(self):
        workspace = self.workspace()
        gate = Gate(workspace, 'group_before')
        with Service(workspace, gate=gate) as service, Client(service.ready()) as reader:
            good(splice(reader, 0, [(0, 0, BASE)]))
            pinned = good(reader.request('open_view', version=1))
            check_view(reader, pinned, BASE)
            gate.arm()
            outcome = {}

            def submit():
                with Client(service.ready()) as writer:
                    outcome['response'] = commit_group(writer, 1, GROUP_FIXED)

            thread = threading.Thread(target=submit)
            thread.start()
            gate.wait_reached(service)
            try:
                # Existing handle still serves exact bytes while paused.
                check_view(reader, pinned, BASE)
                with Client(service.ready()) as probe:
                    default = good(probe.request('open_view'))
                    self.assertEqual(default['version'], 1)
                    self.assertEqual(default['length'], len(BASE))
                    self.assertEqual(probe.request('open_view', version=2)['error'],
                                     'version_unavailable')
                    read = good(probe.request('read', handle=default['handle'], offset=0,
                                                length=len(BASE)))
                    self.assertEqual(base64.b64decode(read['data_b64']), BASE)
                    good(probe.request('close_view', handle=default['handle']))
            finally:
                gate.release_gate()
            thread.join(20)
            self.assertFalse(thread.is_alive())
            response = good(outcome['response'])
            self.assertEqual([item['version'] for item in response['results']], [2, 3, 4, 5])
            for version, data in enumerate(FIXED_BYTES, start=2):
                check_version(reader, version, data)
            good(reader.request('close_view', handle=pinned['handle']))

    def test_paused_group_space_peak_stays_within_17_mib(self):
        # Same scale as the benchmark pause wave: 32 x 64 KiB preload and a
        # four-batch group with small dependent edits.  While the group is held
        # at group_before we sample the real managed-file total (candidate
        # data and temp files included) and assert the peak growth bound.
        workspace = self.workspace()
        gate = Gate(workspace, 'group_before')
        rng = random.Random(64127)
        blocks = [rng.randbytes(64 * 1024) for _ in range(32)]
        space_limit = 17 * 1024 * 1024
        with Service(workspace, gate=gate) as service, Client(service.ready()) as writer:
            data = b''
            version = 0
            for block in blocks:
                edits = [(len(data), 0, block)]
                good(splice(writer, version, edits))
                version += 1
                data = oracle(data, edits)
            self.assertEqual(len(data), 32 * 64 * 1024)
            group = [
                [(0, 0, b'A' * 64), (100000, 64, b'')],
                [(200000, 32, b'B' * 32), (5, 0, b'C')],
                [(1000000, 128, b'D' * 128), (0, 1, b'')],
                [(2097000, 100, b'E' * 100), (999, 0, b'Z' * 16)],
            ]
            baseline = max(managed_total(service.root) for _ in range(5))
            peak = {'bytes': baseline, 'stop': threading.Event()}

            def sample():
                while not peak['stop'].is_set():
                    try:
                        peak['bytes'] = max(peak['bytes'], managed_total(service.root))
                    except OSError:
                        pass
                    peak['stop'].wait(0.002)

            sampler = threading.Thread(target=sample, daemon=True)
            sampler.start()
            gate.arm()
            outcome = {}

            def submit():
                with Client(service.ready()) as submitter:
                    outcome['response'] = commit_group(submitter, version, group)

            thread = threading.Thread(target=submit)
            thread.start()
            gate.wait_reached(service, timeout=25)
            paused_bytes = managed_total(service.root)
            with Client(service.ready()) as probe:
                default = good(probe.request('open_view'))
                self.assertEqual((default['version'], default['length']), (version, len(data)))
                self.assertEqual(probe.request('open_view', version=version + 1)['error'],
                                 'version_unavailable')
                good(probe.request('close_view', handle=default['handle']))
            gate.release_gate()
            thread.join(20)
            self.assertFalse(thread.is_alive())
            response = good(outcome['response'])
            self.assertEqual([item['version'] for item in response['results']],
                             list(range(version + 1, version + 5)))
            peak['stop'].set()
            sampler.join(5)
            peak_delta = peak['bytes'] - baseline
            paused_delta = paused_bytes - baseline
            self.assertLessEqual(peak_delta, space_limit, f'peak growth {peak_delta}')
            self.assertLessEqual(paused_delta, space_limit, f'paused growth {paused_delta}')
            current = data
            for index, batch in enumerate(group, start=1):
                current = oracle(current, batch)
                check_version(writer, version + index, current)

    def test_group_sigkill_recovery_before_and_after_publication(self):
        for stage in ('group_before', 'group_after'):
            with self.subTest(stage=stage):
                self._kill_replay_case(stage)

    def _kill_replay_case(self, stage):
        workspace = self.workspace()
        wire_group = group_wire(GROUP_FIXED)
        with Service(workspace) as service, Client(service.ready()) as client:
            good(splice(client, 0, [(0, 0, BASE)]))

        with Service(workspace, stage) as service, Client(service.ready()) as reader:
            pinned = good(reader.request('open_view', version=1))
            check_view(reader, pinned, BASE)
            with Client(service.ready()) as mutator:
                send(mutator.socket, {'op': 'commit_group', 'expected_version': 1,
                                      'batches': wire_group})
                service.wait_until(service.marker.exists, stage)
                check_view(reader, pinned, BASE)
                with Client(service.ready()) as probe:
                    default = good(probe.request('open_view'))
                    self.assertEqual(default['version'], 1)
                    self.assertEqual(default['length'], len(BASE))
                    good(probe.request('close_view', handle=default['handle']))
                self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                with self.assertRaises(EOFError):
                    receive(mutator.socket)

        head_after_kill = 5 if stage == 'group_after' else 1
        with Service(workspace) as service, Client(service.ready()) as client:
            status = good(client.request('status'))
            self.assertEqual((status['version'], status['generation']), (head_after_kill, 0))
            # Every version in the recovered window has complete, exact bytes.
            check_version(client, 0, b'')
            check_version(client, 1, BASE)
            if stage == 'group_after':
                for version, data in enumerate(FIXED_BYTES, start=2):
                    check_version(client, version, data)
                retry = commit_group(client, 1, GROUP_FIXED)
                self.assertEqual(retry['error'], 'conflict')
            else:
                self.assertEqual(client.request('open_view', version=2)['error'],
                                 'version_unavailable')
                accepted = good(commit_group(client, 1, GROUP_FIXED))
                self.assertEqual([item['version'] for item in accepted['results']],
                                 [2, 3, 4, 5])
                for version, data in enumerate(FIXED_BYTES, start=2):
                    check_version(client, version, data)
                retry = commit_group(client, 1, GROUP_FIXED)
                self.assertEqual(retry['error'], 'conflict')

            recovered_head = 5
            recovered_bytes = FIXED_BYTES[-1]
            later_edit = [(0, 0, b'AFTER-RECOVERY')]
            later_bytes = oracle(recovered_bytes, later_edit)
            committed = good(splice(client, recovered_head, later_edit))
            self.assertEqual(committed['version'], 6)
            compact = good(client.request('compact'))
            self.assertEqual(compact['generation'], 1)
            check_version(client, 6, later_bytes)

        # Restart once more after the ordinary edit and compaction.
        with Service(workspace) as service, Client(service.ready()) as client:
            status = good(client.request('status'))
            self.assertEqual((status['version'], status['generation']), (6, 1))
            check_version(client, 6, later_bytes)
            check_version(client, 5, FIXED_BYTES[-1])
            check_version(client, 1, BASE)
            check_version(client, 0, b'')


if __name__ == '__main__':
    unittest.main()
