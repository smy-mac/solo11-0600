"""Regression suite for named recovery points: semantics, the fixed-seed
operator workload, SIGKILL publication recovery, space reclamation and
concurrent mutation admission."""
import threading
import time
import unittest
from pathlib import Path

from durable_byte_rope.store import APPEND, DISK, FILES, Reject, Store
from tests.recovery_scenario import (DiskMonitor, crash_replay_case,
                                     run_headline, space_reclaim_case)
from tests.support import Client, Service, good, splice
from tools.verify_baseline import inputs


class RecoveryPointTests(unittest.TestCase):
    def workspace(self):
        import tempfile
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def test_protocol_semantics_and_rejections_preserve_state(self):
        workspace = self.workspace()
        with Service(workspace) as service, Client(service.ready()) as client:
            check = bytes([0, 1]) + b'rope'
            good(splice(client, 0, [(0, 0, check)]))
            self.assertEqual(good(client.request('create_recovery_point',
                                                 name='rp1', expected_version=1))['version'], 1)
            before_status = good(client.request('status'))
            from tests.support import files
            before_files = files(service.root)
            # Duplicate name is an explicit rejection and changes nothing.
            dup = client.request('create_recovery_point', name='rp1', expected_version=1)
            self.assertEqual(dup['error'], 'recovery_point_exists')
            # Stale expected version wins as conflict.
            stale = client.request('create_recovery_point', name='rp2', expected_version=0)
            self.assertEqual(stale['error'], 'conflict')
            stale_restore = client.request('restore_recovery_point', name='rp1', expected_version=0)
            self.assertEqual(stale_restore['error'], 'conflict')
            # Malformed names and fields are rejected.
            self.assertEqual(client.request('create_recovery_point', name='a/b',
                                             expected_version=1)['error'], 'invalid')
            self.assertEqual(client.request('create_recovery_point', name=123,
                                             expected_version=1)['error'], 'invalid')
            # Missing points on restore/delete.
            self.assertEqual(client.request('restore_recovery_point', name='ghost',
                                            expected_version=1)['error'], 'recovery_point_not_found')
            self.assertEqual(client.request('delete_recovery_point', name='ghost')['error'],
                             'recovery_point_not_found')
            self.assertEqual(good(client.request('status'))['version'], before_status['version'])
            self.assertEqual(good(client.request('status')), before_status)
            self.assertEqual(files(service.root), before_files)
            # Create/delete do not advance the version.
            self.assertEqual(good(client.request('status'))['version'], 1)
            listing = good(client.request('list_recovery_points'))
            self.assertEqual(listing['recovery_points'],
                             [{'name': 'rp1', 'version': 1, 'length': len(check)}])
            deleted = good(client.request('delete_recovery_point', name='rp1'))
            self.assertTrue(deleted['ok'])
            self.assertEqual(good(client.request('status'))['version'], 1)
            self.assertEqual(client.request('restore_recovery_point', name='rp1',
                                            expected_version=1)['error'],
                             'recovery_point_not_found')

    def test_empty_recovery_point_and_protocol_aliases(self):
        workspace = self.workspace()
        with Service(workspace) as service, Client(service.ready()) as client:
            created = good(client.request('create_recovery_point', name='empty', expected_version=0))
            self.assertEqual(created['version'], 0)
            self.assertEqual(created['length'], 0)
            restored = good(client.request('restore_recovery_point', name='empty', expected_version=0))
            self.assertEqual((restored['version'], restored['length']), (1, 0))
            view = good(client.request('open_view'))
            self.assertEqual((view['version'], view['length']), (1, 0))
            read = good(client.request('read', handle=view['handle'], offset=0, length=0))
            self.assertEqual(read['data_b64'], '')
            good(client.request('close_view', handle=view['handle']))
            # Compatibility aliases exercise the same implementation.
            self.assertTrue(good(client.request('create_snapshot', name='snap',
                                                expected_version=1))['ok'])
            listing = good(client.request('list_snapshots'))
            self.assertEqual([p['name'] for p in listing['recovery_points']], ['empty', 'snap'])
            restored_alias = good(client.request('restore_snapshot', name='snap',
                                                 expected_version=1))
            self.assertEqual(restored_alias['version'], 2)
            self.assertTrue(good(client.request('delete_snapshot', name='snap'))['ok'])
            self.assertEqual(client.request('delete_snapshot', name='snap')['error'],
                             'recovery_point_not_found')

    def test_existing_directory_without_catalog_opens_and_supports_points(self):
        workspace = self.workspace()
        with Service(workspace) as service, Client(service.ready()) as client:
            good(splice(client, 0, [(0, 0, b'legacy-bytes')]))
            good(splice(client, 1, [(11, 0, b'!')]))
            good(client.request('compact'))
        with Service(workspace) as service, Client(service.ready()) as client:
            status = good(client.request('status'))
            self.assertEqual((status['version'], status['generation'], status['recovery_points']),
                             (2, 1, 0))
            response = good(client.request('create_recovery_point', name='after-upgrade',
                                          expected_version=2))
            self.assertEqual(response['version'], 2)
            good(splice(client, 2, [(0, 1, b'X')]))
            restored = good(client.request('restore_recovery_point', name='after-upgrade',
                                           expected_version=3))
            self.assertEqual(restored['version'], 4)
            view = good(client.request('open_view'))
            from tests.support import check_view
            check_view(client, view, b'legacy-byte!s')

    def test_headline_seed_64127_scenario_with_online_ordering(self):
        blocks, waves, _ = inputs()
        workspace = self.workspace() / 'headline'
        monitor = DiskMonitor(workspace / 'data')
        monitor.start()
        try:
            facts = run_headline(workspace, blocks, waves, monitor=monitor)
        finally:
            monitor.stop()
        self.assertEqual(facts['ordering']['default_view_while_pending'], 128)
        self.assertEqual(facts['restore_v129']['version'], 129)
        self.assertEqual(facts['final_status']['version'], 131)
        self.assertEqual(facts['final_status']['recovery_points'], 1)
        self.assertLessEqual(facts['disk_peak_bytes'], DISK)
        self.assertLessEqual(facts['disk_peak_files'], FILES)
        self.assertLess(facts['peak_rss_kib'], 512 * 1024)

    def test_sigkill_at_restore_and_delete_publication_boundaries(self):
        blocks, waves, _ = inputs()
        root = self.workspace()
        for stage in ('rp_restore_before', 'rp_restore_after',
                      'rp_delete_before', 'rp_delete_after'):
            with self.subTest(stage=stage):
                case_dir = root / f'crash-{stage}'
                result = crash_replay_case(case_dir, blocks, waves, stage)
                self.assertLessEqual(result['disk_peak_bytes'], DISK)
                self.assertLessEqual(result['disk_peak_files'], FILES)

    def test_space_reclamation_after_both_points_deleted(self):
        blocks, waves, _ = inputs()
        workspace = self.workspace() / 'space'
        result = space_reclaim_case(workspace, blocks, waves)
        self.assertTrue(result['segment_files_after_reclaim'])
        self.assertTrue(all(name.split('-', 1)[0] == '5'
                            for name in result['segment_files_after_reclaim']))
        self.assertLessEqual(result['managed_bytes'], DISK)
        self.assertLessEqual(result['managed_files'], FILES)
        self.assertLessEqual(result['disk_peak_bytes'], DISK)

    def test_concurrent_recovery_point_mutations(self):
        workspace = self.workspace()
        monitor = DiskMonitor(workspace / 'data')
        monitor.start()
        try:
            with Service(workspace) as service, Client(service.ready()) as control:
                block = b'C' * 4096
                good(splice(control, 0, [(0, 0, block)]))
                good(control.request('create_recovery_point', name='base', expected_version=1))

                def raced(request, barrier, results):
                    barrier.wait()
                    with Client(service.ready()) as client:
                        results.append(client.request(**request))

                for race_index, (request, expected_counts) in enumerate((
                        ({'op': 'create_recovery_point', 'name': 'dup', 'expected_version': 1},
                         (1, 5, 'ok', 'recovery_point_exists')),
                        ({'op': 'restore_recovery_point', 'name': 'base', 'expected_version': 1},
                         (1, 5, 'ok', 'conflict')),
                        ({'op': 'delete_recovery_point', 'name': 'dup'},
                         (1, 5, 'ok', 'recovery_point_not_found')))):
                    if race_index:
                        time.sleep(0.5)  # let closed connections release server slots
                    barrier = threading.Barrier(6)
                    results = []
                    threads = [threading.Thread(target=raced, args=(request, barrier, results))
                               for _ in range(6)]
                    for thread in threads:
                        thread.start()
                    for thread in threads:
                        thread.join(15)
                        self.assertFalse(thread.is_alive())
                    ok_count, reject_count, ok_key, reject_code = expected_counts
                    oks = [r for r in results if r.get('ok')]
                    rejected = [r for r in results if r.get('error') == reject_code]
                    self.assertEqual((len(oks), len(rejected)), (ok_count, reject_count), results)
                    if request['op'] == 'restore_recovery_point':
                        self.assertEqual(oks[0]['version'], 2)
                    status = good(control.request('status'))
                    if request['op'] == 'create_recovery_point':
                        self.assertEqual((status['version'], status['recovery_points']), (1, 2))
                    elif request['op'] == 'restore_recovery_point':
                        self.assertEqual(status['version'], 2)
                    else:
                        self.assertEqual(status['recovery_points'], 1)
        finally:
            monitor.stop()
        with Service(workspace) as service, Client(service.ready()) as client:
            listing = good(client.request('list_recovery_points'))
            self.assertEqual([p['name'] for p in listing['recovery_points']], ['base'])
            status = good(client.request('status'))
            self.assertEqual(status['version'], 2)

    def test_reserve_enforces_budgets(self):
        workspace = self.workspace()
        store = Store(workspace / 'data')
        try:
            with self.assertRaises(Reject) as raised:
                store.reserve({'huge.seg': APPEND + 1}, APPEND)
            self.assertEqual(raised.exception.code, 'capacity')
            store.reserve({'within.seg': APPEND - 64}, APPEND)
            with self.assertRaises(Reject) as raised:
                store.reserve({f'{i}-0.seg': 1 for i in range(FILES + 1)}, DISK)
            self.assertEqual(raised.exception.code, 'capacity')
            store.reserve({f'{i}-0.seg': 1 for i in range(FILES - 1)}, DISK)
        finally:
            store.lock.close()


if __name__ == '__main__':
    unittest.main()
