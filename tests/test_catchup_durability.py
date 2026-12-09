import signal
import unittest
from pathlib import Path
import tempfile

from durable_byte_rope.wire import send
from tests.support import Client, Service, check_view, edits_wire, good, oracle
from tests.test_catchup import journal_apply, splice_batch


def _apply(data, batch):
    return journal_apply(data, batch)


class CatchupDurabilityTests(unittest.TestCase):
    def workspace(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def _prime(self, workspace):
        """Create an enabled subscription with two committed, unacked batches."""
        with Service(workspace) as service, Client(service.ready()) as client:
            splice_batch(client, 0, [(0, 0, b'durable-seed')])
            good(client.request('catchup_enable', version=1))
            splice_batch(client, 1, [(0, 0, b'A')])
            splice_batch(client, 2, [(1, 0, b'B')])

    def _kill_at(self, workspace, stage, request):
        with Service(workspace, stage) as service, Client(service.ready()) as client:
            send(client.socket, request)
            service.wait_until(service.marker.exists, stage)
            self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)

    def test_sigkill_before_and_after_each_publication(self):
        # (stage, request builder, whether the durable effect is expected after the kill)
        cases = []
        for stage, effective in (('splice_before', False), ('splice_after', True)):
            cases.append((stage, effective,
                          lambda c: {'op': 'splice', 'expected_version': 3,
                                     'edits': edits_wire([(0, 0, b'C')])}, 'edit'))
        for stage, effective in (('ack_before', False), ('ack_after', True)):
            cases.append((stage, effective,
                          lambda c: {'op': 'catchup_ack', 'version': 2}, 'ack'))
        for stage, effective in (('compact_before', False), ('compact_after', True)):
            cases.append((stage, effective, lambda c: {'op': 'compact'}, 'compact'))
        for stage, effective, request_builder, kind in cases:
            with self.subTest(stage=stage):
                workspace = self.workspace()
                self._prime(workspace)
                self._kill_at(workspace, stage, request_builder(None))
                with Service(workspace) as service, Client(service.ready()) as client:
                    status = good(client.request('status'))
                    if kind == 'edit':
                        # visible version and the oldest replayable batch must describe the
                        # same commit; a pull never advances progress, so it stays the oldest
                        if effective:
                            self.assertEqual(status['version'], 4)
                            self.assertEqual(status['catchup_pending_batches'], 3)
                            oldest = 2
                        else:
                            self.assertEqual(status['version'], 3)
                            self.assertEqual(status['catchup_pending_batches'], 2)
                            oldest = 2
                        first = good(client.request('catchup_pull'))
                        self.assertEqual((first['pending'], first['version']), (True, oldest))
                        # pull keeps returning the oldest unacked batch; apply then ack each
                        replay = b'durable-seed'
                        cursor = oldest
                        while cursor <= status['version']:
                            batch = good(client.request('catchup_pull'))
                            self.assertEqual(batch['version'], cursor)
                            replay = _apply(replay, batch)
                            good(client.request('catchup_ack', version=cursor))
                            cursor += 1
                        head_view = good(client.request('open_view', version=status['version']))
                        check_view(client, head_view, replay)
                        good(client.request('close_view', handle=head_view['handle']))
                    elif kind == 'ack':
                        if effective:
                            self.assertEqual(status['catchup_acked_version'], 2)
                            first = good(client.request('catchup_pull'))
                            self.assertEqual(first['version'], 3)
                        else:
                            self.assertEqual(status['catchup_acked_version'], 1)
                            first = good(client.request('catchup_pull'))
                            self.assertEqual(first['version'], 2)
                        # compaction interruption must not have advanced progress or lost a batch
                        self.assertEqual(status['version'], 3)
                    else:
                        self.assertEqual(status['generation'], 1 if effective else 0)
                        self.assertEqual(status['catchup_acked_version'], 1)
                        first = good(client.request('catchup_pull'))
                        self.assertEqual(first['version'], 2)
                        self.assertEqual(status['version'], 3)

    def test_first_pull_matches_durable_ack_after_restart(self):
        workspace = self.workspace()
        self._prime(workspace)
        # ack version 2 durably, then kill before the reply can be relied upon
        self._kill_at(workspace, 'ack_after', {'op': 'catchup_ack', 'version': 2})
        with Service(workspace) as service, Client(service.ready()) as client:
            status = good(client.request('status'))
            self.assertEqual(status['catchup_acked_version'], 2)
            first = good(client.request('catchup_pull'))
            self.assertEqual((first['pending'], first['version']), (True, 3))

    def test_continue_confirm_edit_and_restart_to_final_content(self):
        workspace = self.workspace()
        self._prime(workspace)
        state = b'ABdurable-seed'
        version = 3
        # restart after a durable ack of version 2 and continue confirming from that progress
        self._kill_at(workspace, 'ack_after', {'op': 'catchup_ack', 'version': 2})
        with Service(workspace) as service, Client(service.ready()) as client:
            batch = good(client.request('catchup_pull'))
            self.assertEqual(batch['version'], 3)
            good(client.request('catchup_ack', version=3))
            self.assertFalse(good(client.request('catchup_pull'))['pending'])
            more = [(2, 1, b'ZZ')]
            splice_batch(client, version, more)
            state = oracle(state, more)
            version += 1
            batch = good(client.request('catchup_pull'))
            self.assertEqual(batch['version'], version)
        # restart again; the new edit must still be replayable and final content must match
        with Service(workspace) as service, Client(service.ready()) as client:
            status = good(client.request('status'))
            self.assertEqual(status['version'], version)
            replay = b'durable-seed'
            for local_edits in ([(0, 0, b'A')], [(1, 0, b'B')], [(2, 1, b'ZZ')]):
                replay = oracle(replay, local_edits)
            head = good(client.request('open_view', version=version))
            check_view(client, head, replay)
            self.assertEqual(replay, state)
            good(client.request('close_view', handle=head['handle']))


if __name__ == '__main__':
    unittest.main()
