import base64
import signal
import unittest

from durable_byte_rope.wire import send
from tests.support import Client, Service, check_view, edits_wire, good, oracle, splice


def splice_batch(client, version, edits):
    response = good(splice(client, version, edits))
    assert response['version'] == version + 1
    return response


def journal_apply(data, batch):
    for edit in batch['edits']:
        insert = base64.b64decode(edit['insert_b64'])
        data = data[:edit['offset']] + insert + data[edit['offset'] + edit['delete_length']:]
    return data


class CatchupTests(unittest.TestCase):
    def workspace(self):
        import tempfile
        from pathlib import Path
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def test_enable_pull_ack_semantics(self):
        with Service(self.workspace()) as service, Client(service.ready()) as client:
            seed = [(0, 0, b'one'), (3, 0, b'two')]
            version0 = oracle(b'', seed)
            splice_batch(client, 0, seed)
            # stale enable rejected
            self.assertEqual(client.request('catchup_enable', version=0)['error'], 'conflict')
            enable = good(client.request('catchup_enable', version=1))
            self.assertEqual(enable, {'ok': True, 'enabled': True, 'version': 1, 'head_version': 1})
            # repeated enable must not reset progress
            self.assertEqual(good(client.request('catchup_enable', version=1)), enable)
            self.assertFalse(good(client.request('catchup_pull'))['pending'])
            # pull/ack before enabling on a fresh directory must be rejected
            with Service(self.workspace()) as other_service, Client(other_service.ready()) as other:
                self.assertEqual(other.request('catchup_pull')['error'], 'invalid')
                self.assertEqual(other.request('catchup_ack', version=1)['error'], 'invalid')
            batches = [
                [(1, 1, b'X'), (0, 0, b'@')],
                [(2, 0, b'@@')],
                [(0, 2, b'')],
            ]
            state = version0
            version = 1
            for edits in batches:
                splice_batch(client, version, edits)
                state = oracle(state, edits)
                version += 1
            # pull does not advance progress, survives across connections
            for _ in range(3):
                with Client(service.ready()) as puller:
                    first = good(puller.request('catchup_pull'))
                    self.assertEqual(first['version'], 2)
                    self.assertEqual([e['offset'] for e in first['edits']], [1, 0])
            # gap and future ack rejected
            self.assertEqual(client.request('catchup_ack', version=3)['error'], 'conflict')
            self.assertEqual(client.request('catchup_ack', version=99)['error'], 'conflict')
            # in-order ack, duplicates are no-ops
            replay = version0
            for expected_version in range(2, version + 1):
                with Client(service.ready()) as puller:
                    batch = good(puller.request('catchup_pull'))
                self.assertEqual(batch['version'], expected_version)
                replay = journal_apply(replay, batch)
                acked = good(client.request('catchup_ack', version=expected_version))
                self.assertEqual(acked['version'], expected_version)
                dup = good(client.request('catchup_ack', version=expected_version))
                self.assertEqual(dup, acked)
            self.assertEqual(replay, state)
            self.assertFalse(good(client.request('catchup_pull'))['pending'])
            # ack must not move the object version
            self.assertEqual(good(client.request('status'))['version'], version)

    def test_backlog_capacity_and_retry(self):
        with Service(self.workspace()) as service, Client(service.ready()) as client:
            splice_batch(client, 0, [(0, 0, b'seed')])
            good(client.request('catchup_enable', version=1))
            head = 1
            rejected = None
            for index in range(97):
                edits = [(index % 3, 0, bytes([65 + index % 26]))]
                response = splice(client, head, edits)
                if response.get('ok'):
                    head += 1
                else:
                    self.assertEqual(response['error'], 'backlog')
                    rejected = (head, edits)
                    break
            self.assertEqual(head, 97)
            self.assertIsNotNone(rejected)
            status = good(client.request('status'))
            self.assertEqual(status['catchup_pending_batches'], 96)
            # invalid and stale edits at full backlog do not consume a slot
            stale = splice(client, head - 1, [(0, 0, b'x')])
            self.assertEqual(stale['error'], 'conflict')
            invalid = splice(client, head, [(10_000_000, 0, b'x')])
            self.assertEqual(invalid['error'], 'invalid')
            self.assertEqual(good(client.request('status'))['catchup_pending_batches'], 96)
            still_blocked = splice(client, head, rejected[1])
            self.assertEqual(still_blocked['error'], 'backlog')
            # confirm one, then the original edit retries against the same expected version
            good(client.request('catchup_ack', version=2))
            committed = good(splice(client, rejected[0], rejected[1]))
            self.assertEqual(committed['version'], 98)
            self.assertEqual(good(client.request('status'))['catchup_pending_batches'], 96)

    def test_compaction_preserves_replay_and_releases_when_caught_up(self):
        with Service(self.workspace()) as service, Client(service.ready()) as client:
            splice_batch(client, 0, [(0, 0, b'initial-bytes')])
            good(client.request('catchup_enable', version=1))
            state = b'initial-bytes'
            version = 1
            for index in range(20):
                edits = [(index % 5, 1, bytes([97 + index % 26]))]
                splice_batch(client, version, edits)
                state = oracle(state, edits)
                version += 1
                if index in (6, 13):
                    good(client.request('compact'))
            replay = b'initial-bytes'
            while True:
                batch = good(client.request('catchup_pull'))
                if not batch['pending']:
                    break
                replay = journal_apply(replay, batch)
                good(client.request('catchup_ack', version=batch['version']))
            self.assertEqual(replay, state)
            self.assertTrue((service.root / 'SUB.cj').exists())
            good(client.request('compact'))
            self.assertFalse((service.root / 'SUB.cj').exists())
            self.assertTrue((service.root / 'SUB').exists())
            # post-release edits journal again and remain replayable
            edits = [(0, 1, b'Z')]
            splice_batch(client, version, edits)
            state = oracle(state, edits)
            batch = good(client.request('catchup_pull'))
            self.assertEqual(batch['version'], version + 1)
            self.assertEqual(journal_apply(state[:0] + b'initial-bytes', batch),
                             oracle(b'initial-bytes', edits))

    def test_sigkill_around_edit_ack_and_compaction(self):
        stages = ('splice_before', 'splice_after', 'ack_before', 'ack_after',
                  'compact_before', 'compact_after')
        for stage in stages:
            with self.subTest(stage=stage):
                workspace = self.workspace()
                with Service(workspace) as service, Client(service.ready()) as client:
                    splice_batch(client, 0, [(0, 0, b'abc')])
                    good(client.request('catchup_enable', version=1))
                    splice_batch(client, 1, [(1, 1, b'X')])
                with Service(workspace, stage) as service, Client(service.ready()) as client:
                    if stage.startswith('splice'):
                        request = {'op': 'splice', 'expected_version': 2,
                                   'edits': edits_wire([(0, 1, b'Q')])}
                    elif stage.startswith('ack'):
                        request = {'op': 'catchup_ack', 'version': 2}
                    else:
                        request = {'op': 'compact'}
                    send(client.socket, request)
                    service.wait_until(service.marker.exists, stage)
                    self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                with Service(workspace) as service, Client(service.ready()) as client:
                    status = good(client.request('status'))
                    if stage == 'splice_after':
                        self.assertEqual(status['version'], 3)
                        self.assertEqual(status['catchup_pending_batches'], 2)
                        batch = good(client.request('catchup_pull'))
                        self.assertEqual(batch['version'], 2)
                    else:
                        self.assertEqual(status['version'], 2)
                        if stage.startswith('splice'):
                            self.assertEqual(status['catchup_pending_batches'], 1)
                            batch = good(client.request('catchup_pull'))
                            self.assertEqual(batch['version'], 2)
                    if stage == 'ack_after':
                        self.assertEqual(status['catchup_acked_version'], 2)
                        self.assertFalse(good(client.request('catchup_pull'))['pending'])
                    else:
                        self.assertEqual(status['catchup_acked_version'], 1)
                    if stage.startswith('compact'):
                        self.assertEqual(status['generation'], 1 if stage == 'compact_after' else 0)
                        batch = good(client.request('catchup_pull'))
                        self.assertEqual(batch['version'], 2)
                    # replay every retained batch to the head
                    replay = b'aXc'
                    while True:
                        batch = good(client.request('catchup_pull'))
                        if not batch['pending']:
                            break
                        replay = journal_apply(replay, batch)
                        good(client.request('catchup_ack', version=batch['version']))
                    head = good(client.request('open_view', version=status['version']))
                    check_view(client, head, replay)
                    good(client.request('close_view', handle=head['handle']))

    def test_recovery_chain_with_continued_edits(self):
        workspace = self.workspace()
        with Service(workspace) as service, Client(service.ready()) as client:
            splice_batch(client, 0, [(0, 0, b'chain-seed')])
            good(client.request('catchup_enable', version=1))
            splice_batch(client, 1, [(0, 0, b'A')])
            state = b'Achain-seed'
            version = 2
            committed = [[(0, 0, b'A')]]
        acked = 1
        for stage in ('splice_after', 'ack_after', 'compact_after'):
            with Service(workspace, stage) as service, Client(service.ready()) as client:
                if stage == 'splice_after':
                    edit = (version % 4, 0, b'B')
                    request = {'op': 'splice', 'expected_version': version,
                               'edits': edits_wire([edit])}
                    committed.append([edit])
                elif stage == 'ack_after':
                    request = {'op': 'catchup_ack', 'version': acked + 1}
                else:
                    request = {'op': 'compact'}
                send(client.socket, request)
                service.wait_until(service.marker.exists, stage)
                self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
            with Service(workspace) as service, Client(service.ready()) as client:
                status = good(client.request('status'))
                if stage == 'splice_after':
                    state = state[:version % 4] + b'B' + state[version % 4:]
                    version += 1
                if stage == 'ack_after':
                    acked += 1
                # pull never advances progress; the oldest unacked batch is always re-fetchable
                oldest = good(client.request('catchup_pull'))
                self.assertEqual(oldest['version'], acked + 1)
                self.assertEqual(status['version'], version)
                self.assertEqual(status['catchup_acked_version'], acked)
                head = good(client.request('open_view', version=version))
                check_view(client, head, state)
                good(client.request('close_view', handle=head['handle']))
        # more edits and one more restart, then ack all and replay to the final content
        with Service(workspace) as service, Client(service.ready()) as client:
            edits = [(1, 2, b'ZZ')]
            splice_batch(client, version, edits)
            committed.append(edits)
            state = oracle(state, edits)
            version += 1
        with Service(workspace) as service, Client(service.ready()) as client:
            status = good(client.request('status'))
            self.assertEqual(status['version'], version)
            # fold the already-confirmed prefix locally, then replay every unacked batch
            replay = b'chain-seed'
            for batch_edits in committed[:acked - 1]:
                replay = oracle(replay, batch_edits)
            while True:
                batch = good(client.request('catchup_pull'))
                if not batch['pending']:
                    break
                replay = journal_apply(replay, batch)
                good(client.request('catchup_ack', version=batch['version']))
            self.assertEqual(good(client.request('status'))['catchup_acked_version'], version)
            head = good(client.request('open_view', version=version))
            check_view(client, head, replay)
            self.assertEqual(replay, state)
            good(client.request('close_view', handle=head['handle']))

    def test_space_budget_covers_catchup_files(self):
        with Service(self.workspace()) as service, Client(service.ready()) as client:
            splice_batch(client, 0, [(0, 0, b'budget')])
            good(client.request('catchup_enable', version=1))
            for version in range(1, 40):
                splice_batch(client, version, [(0, 0, bytes([version % 256]) * 1024)])
            status = good(client.request('status'))
            self.assertLess(status['managed_bytes'], 512 * 1024 * 1024)
            self.assertLess(status['managed_files'], 2048)
            names = {path.name for path in service.root.iterdir()}
            self.assertIn('SUB', names)
            self.assertIn('SUB.cj', names)


if __name__ == '__main__':
    unittest.main()
