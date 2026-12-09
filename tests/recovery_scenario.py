"""End-to-end recovery-point scenarios for the durable byte rope.

The drivers here replay the repository's fixed mixed workload
(seed 64127, 32 x 64 KiB preload blocks, 24 waves / 96 batches /
384 range reads / 3 compactions) and exercise named recovery points,
the publication-ordering window, SIGKILL recovery and space reclamation.
"""
import os
import signal
import threading
from dataclasses import dataclass, field
from pathlib import Path

from durable_byte_rope.store import DISK, FILES, FILE
from tests.support import (Client, Service, check_version, check_view,
                           edits_wire, good, oracle, splice)
from durable_byte_rope.wire import receive, send

SEED_EXPECTED_VERSIONS = {'rp1': 32, 'rp2': 64, 'head': 128}
RP1 = 'rp-v32'
RP2 = 'rp-v64'
READ_OFFSET = 123456
READ_LENGTH = 4096


class DiskMonitor(threading.Thread):
    """Sample managed-file length/count high-water marks in a data directory."""

    def __init__(self, root, interval=0.002):
        super().__init__(daemon=True)
        self.root = Path(root)
        self.interval = interval
        self.peak_bytes = 0
        self.peak_files = 0
        self.samples = 0
        self._stop_event = threading.Event()

    def run(self):
        while not self._stop_event.is_set():
            total = 0
            count = 0
            try:
                with os.scandir(self.root) as entries:
                    for entry in entries:
                        if not FILE.fullmatch(entry.name):
                            continue
                        try:
                            info = entry.stat(follow_symlinks=False)
                        except FileNotFoundError:
                            continue
                        total += info.st_size
                        count += 1
                if total > self.peak_bytes:
                    self.peak_bytes = total
                if count > self.peak_files:
                    self.peak_files = count
            except FileNotFoundError:
                pass
            self.samples += 1
            self._stop_event.wait(self.interval)

    def stop(self):
        self._stop_event.set()
        self.join(5)


@dataclass
class LoadState:
    v32: bytes
    v64: bytes
    v128: bytes
    generation: int
    version: int = 128
    batches: int = 0
    reads: int = 0
    compactions: int = 0
    wave_ends: dict = field(default_factory=dict)


def drive_load(client, blocks, waves, *, rp1_name=RP1, rp2_name=RP2, perform_reads=True):
    """Preload blocks, create RP1 at v32, run all 24 waves, create RP2 at v64
    immediately after wave 8 (which carries the first compaction), and finish
    at v128 / generation 3."""
    current = previous = b''
    version = generation = 0
    batches = reads = compactions = 0
    wave_ends = {}
    for block in blocks:
        edits = [(len(current), 0, block)]
        response = good(splice(client, version, edits))
        version += 1
        previous, current = current, oracle(current, edits)
        assert response['version'] == version and response['length'] == len(current), response
    assert version == 32 and current == b''.join(blocks), (version, len(current))
    v32 = current
    created = good(client.request('create_recovery_point', name=rp1_name, expected_version=version))
    assert created == {'ok': True, 'name': rp1_name, 'version': 32, 'length': len(v32)}, created
    v64 = None
    for wave_index, (offset_lists, batch_list, compact) in enumerate(waves):
        start_version = version
        if perform_reads:
            for role, (offsets, reference, viewed_version) in enumerate(zip(
                    offset_lists, (current, previous), (start_version, start_version - 1), strict=True)):
                view = good(client.request('open_view', version=viewed_version))
                assert view['version'] == viewed_version
                assert view['length'] == len(reference), (wave_index, role, view['length'], len(reference))
                for offset in offsets:
                    response = good(client.request('read', handle=view['handle'],
                                                    offset=offset, length=READ_LENGTH))
                    payload = b64_decode(response['data_b64'])
                    assert payload == reference[offset:offset + READ_LENGTH], (
                        f'bad read wave {wave_index} role {role} offset {offset}')
                    assert response['generation'] == view['generation'], 'view generation drift'
                    reads += 1
                good(client.request('close_view', handle=view['handle']))
        for batch in batch_list:
            response = good(splice(client, version, batch))
            version += 1
            previous, current = current, oracle(current, batch)
            assert response['version'] == version and response['length'] == len(current), response
            batches += 1
        if compact:
            published = good(client.request('compact'))
            generation += 1
            assert published['generation'] == generation, published
            compactions += 1
        wave_ends[version] = current
        if wave_index == 7:
            assert version == 64 and generation == 1, (version, generation)
            v64 = current
            created = good(client.request('create_recovery_point', name=rp2_name, expected_version=64))
            assert created == {'ok': True, 'name': rp2_name, 'version': 64, 'length': len(v64)}, created
    assert (version, generation, batches) == (128, 3, 96), (version, generation, batches)
    if perform_reads:
        assert reads == 384, reads
    assert v64 is not None
    return LoadState(v32=v32, v64=v64, v128=current, generation=generation,
                     version=version, batches=batches, reads=reads,
                     compactions=compactions, wave_ends=dict(wave_ends))


def b64_decode(value):
    import base64
    return base64.b64decode(value, validate=True)


def ordering_and_tail(workspace, state, *, monitor=None, hold_stage='rp_restore_before'):
    """Restart the v128 directory with a hold barrier at restore publication,
    observe the online read ordering window, then complete the headline
    withdraw / delete / edit / compact / restart / RP2 sequence."""
    facts = {'ordering': {}}
    rss = []
    hold_service = Service(workspace, hold=hold_stage)
    try:
        port = hold_service.ready()
        anchor = Client(port)
        anchor_view = good(anchor.request('open_view', version=128))
        assert anchor_view['version'] == 128 and anchor_view['generation'] == state.generation, anchor_view
        assert anchor_view['length'] == len(state.v128)
        anchor_read = good(anchor.request('read', handle=anchor_view['handle'],
                                         offset=READ_OFFSET, length=READ_LENGTH))
        assert b64_decode(anchor_read['data_b64']) == state.v128[READ_OFFSET:READ_OFFSET + READ_LENGTH]
        assert anchor_read['generation'] == anchor_view['generation']

        operator = Client(port)
        request = {'op': 'restore_recovery_point', 'name': RP1, 'expected_version': 128}
        send(operator.socket, request)
        hold_service.wait_hold_reached()

        # Publication is not durable and not visible in memory yet: the old
        # v128 handle still serves bytes and a fresh default view is v128.
        pending_read = good(anchor.request('read', handle=anchor_view['handle'],
                                           offset=READ_OFFSET, length=READ_LENGTH))
        assert b64_decode(pending_read['data_b64']) == state.v128[READ_OFFSET:READ_OFFSET + READ_LENGTH]
        probe = Client(port)
        default_view = good(probe.request('open_view'))
        facts['ordering']['default_view_while_pending'] = default_view['version']
        assert default_view['version'] == 128, default_view
        probe_status = good(probe.request('status'))
        assert probe_status['version'] == 128, probe_status
        probe_read = good(probe.request('read', handle=default_view['handle'],
                                        offset=0, length=READ_LENGTH))
        assert b64_decode(probe_read['data_b64']) == state.v128[:READ_LENGTH]
        good(probe.request('close_view', handle=default_view['handle']))
        probe.socket.close()

        hold_service.release_hold()
        restore_response = receive(operator.socket)
        operator.socket.close()
        assert restore_response.get('ok') is True, restore_response
        assert restore_response['version'] == 129 and restore_response['length'] == len(state.v32), restore_response
        facts['restore_v129'] = restore_response

        fresh = Client(port)
        new_view = good(fresh.request('open_view'))
        assert new_view['version'] == 129 and new_view['length'] == len(state.v32), new_view
        check_view(fresh, new_view, state.v32)
        good(fresh.request('close_view', handle=new_view['handle']))

        # The original v128 handle keeps reading the old generation bytes.
        old_read = good(anchor.request('read', handle=anchor_view['handle'],
                                       offset=READ_OFFSET, length=READ_LENGTH))
        assert b64_decode(old_read['data_b64']) == state.v128[READ_OFFSET:READ_OFFSET + READ_LENGTH]
        check_view(anchor, anchor_view, state.v128)
        good(anchor.request('close_view', handle=anchor_view['handle']))
        anchor.socket.close()

        deleted = good(fresh.request('delete_recovery_point', name=RP1))
        facts['delete_rp1'] = deleted
        assert fresh.request('delete_recovery_point', name=RP1)['error'] == 'recovery_point_not_found'
        stale_restore = fresh.request('restore_recovery_point', name=RP1, expected_version=129)
        assert stale_restore['error'] == 'recovery_point_not_found', stale_restore

        edit = [(0, 0, b'RECOVERY-POINT-FOLLOW-UP')]
        edited = good(fresh.request('splice', expected_version=129, edits=edits_wire(edit)))
        assert edited['version'] == 130, edited
        v130_bytes = oracle(state.v32, edit)
        compacted = good(fresh.request('compact'))
        assert compacted['generation'] == state.generation + 1, compacted
        facts['compact_after_edit'] = compacted
        status_after = good(fresh.request('status'))
        assert (status_after['version'], status_after['generation']) == (130, state.generation + 1)
        fresh.socket.close()
    finally:
        exit_code = hold_service.stop(signal.SIGTERM)
        rss.append(hold_service.usage.ru_maxrss)
    assert exit_code == -signal.SIGTERM, exit_code

    restarted = Service(workspace)
    try:
        port2 = restarted.ready()
        reader = Client(port2)
        check_version(reader, 130, v130_bytes)
        gone = reader.request('restore_recovery_point', name=RP1, expected_version=130)
        assert gone['error'] == 'recovery_point_not_found', gone
        listing = good(reader.request('list_recovery_points'))
        assert [point['name'] for point in listing['recovery_points']] == [RP2], listing
        final_restore = good(reader.request('restore_recovery_point', name=RP2, expected_version=130))
        assert final_restore['version'] == 131 and final_restore['length'] == len(state.v64), final_restore
        check_version(reader, 131, state.v64)
        final_status = good(reader.request('status'))
        facts['final_status'] = {key: final_status[key] for key in (
            'version', 'generation', 'recovery_points', 'recovery_point_versions',
            'managed_bytes', 'managed_files', 'active_views')}
        assert final_status['version'] == 131 and final_status['recovery_points'] == 1
        reader.socket.close()
    finally:
        exit_code2 = restarted.stop(signal.SIGTERM)
        rss.append(restarted.usage.ru_maxrss)
    assert exit_code2 == -signal.SIGTERM, exit_code2
    facts['service_peak_rss_kib'] = max(rss)
    if monitor is not None:
        facts['disk_peak_bytes'] = monitor.peak_bytes
        facts['disk_peak_files'] = monitor.peak_files
        assert monitor.peak_bytes <= DISK, (monitor.peak_bytes, DISK)
        assert monitor.peak_files <= FILES, (monitor.peak_files, FILES)
    return facts


def run_headline(workspace, blocks, waves, *, monitor=None):
    workspace = Path(workspace)
    workspace.mkdir(parents=True, exist_ok=True)
    load_service = Service(workspace)
    try:
        port = load_service.ready()
        with Client(port) as client:
            state = drive_load(client, blocks, waves)
    finally:
        load_exit = load_service.stop(signal.SIGTERM)
    assert load_exit == -signal.SIGTERM, load_exit
    facts = ordering_and_tail(workspace, state, monitor=monitor)
    facts['load_rss_kib'] = load_service.usage.ru_maxrss
    facts['peak_rss_kib'] = max(facts['service_peak_rss_kib'], load_service.usage.ru_maxrss)
    facts['state'] = state
    return facts


def _post_crash_restart_restore_assertions(workspace, stage, state):
    with Service(workspace) as service, Client(service.ready()) as client:
        status = good(client.request('status'))
        if stage == 'rp_restore_before':
            assert (status['version'], status['generation']) == (128, 3), status
            check_version(client, 128, state.v128)
            check_version(client, 124, state.wave_ends[124])
            listing = good(client.request('list_recovery_points'))
            assert {p['name'] for p in listing['recovery_points']} == {RP1, RP2}, listing
            # The withdrawn restore never became durable: RP1 still replays v32.
            response = good(client.request('restore_recovery_point', name=RP1, expected_version=128))
            assert response['version'] == 129 and response['length'] == len(state.v32), response
            check_version(client, 129, state.v32)
            rp2 = good(client.request('restore_recovery_point', name=RP2, expected_version=129))
            assert rp2['version'] == 130 and rp2['length'] == len(state.v64), rp2
            check_version(client, 130, state.v64)
        elif stage == 'rp_restore_after':
            assert (status['version'], status['generation']) == (129, 3), status
            check_version(client, 129, state.v32)
            check_version(client, 128, state.v128)
            check_version(client, 124, state.wave_ends[124])
            listing = good(client.request('list_recovery_points'))
            assert {p['name'] for p in listing['recovery_points']} == {RP1, RP2}, listing
            rp2 = good(client.request('restore_recovery_point', name=RP2, expected_version=129))
            assert rp2['version'] == 130 and rp2['length'] == len(state.v64), rp2
            check_version(client, 130, state.v64)
        elif stage == 'rp_delete_before':
            assert (status['version'], status['generation']) == (129, 3), status
            check_version(client, 129, state.v32)
            listing = good(client.request('list_recovery_points'))
            assert {p['name'] for p in listing['recovery_points']} == {RP1, RP2}, listing
            again = good(client.request('restore_recovery_point', name=RP1, expected_version=129))
            assert again['version'] == 130 and again['length'] == len(state.v32), again
            check_version(client, 130, state.v32)
            rp2 = good(client.request('restore_recovery_point', name=RP2, expected_version=130))
            assert rp2['version'] == 131 and rp2['length'] == len(state.v64), rp2
            check_version(client, 131, state.v64)
        elif stage == 'rp_delete_after':
            assert (status['version'], status['generation']) == (129, 3), status
            check_version(client, 129, state.v32)
            listing = good(client.request('list_recovery_points'))
            assert [p['name'] for p in listing['recovery_points']] == [RP2], listing
            missing = client.request('restore_recovery_point', name=RP1, expected_version=129)
            assert missing['error'] == 'recovery_point_not_found', missing
            gone = client.request('delete_recovery_point', name=RP1)
            assert gone['error'] == 'recovery_point_not_found', gone
            rp2 = good(client.request('restore_recovery_point', name=RP2, expected_version=129))
            assert rp2['version'] == 130 and rp2['length'] == len(state.v64), rp2
            check_version(client, 130, state.v64)
        else:  # pragma: no cover
            raise AssertionError(stage)


def crash_replay_case(workspace, blocks, waves, stage):
    """Build the full v128 state (plus the v129 restore for delete cases),
    SIGKILL the service at one publication boundary, then reopen the dir."""
    workspace = Path(workspace)
    workspace.mkdir(parents=True, exist_ok=True)
    monitor = DiskMonitor(workspace / 'data')
    monitor.start()
    try:
        load_service = Service(workspace)
        try:
            port = load_service.ready()
            with Client(port) as client:
                state = drive_load(client, blocks, waves)
        finally:
            load_service.stop(signal.SIGTERM)

        if stage.startswith('rp_delete'):
            prepare = Service(workspace)
            try:
                port = prepare.ready()
                with Client(port) as client:
                    response = good(client.request('restore_recovery_point', name=RP1,
                                                   expected_version=128))
                    assert response['version'] == 129, response
                    check_version(client, 129, state.v32)
            finally:
                prepare.stop(signal.SIGTERM)

        killer = Service(workspace, stage=stage)
        try:
            port = killer.ready()
            operator = Client(port)
            if stage.startswith('rp_restore'):
                request = {'op': 'restore_recovery_point', 'name': RP1, 'expected_version': 128}
            else:
                request = {'op': 'delete_recovery_point', 'name': RP1}
            send(operator.socket, request)
            killer.wait_until(killer.marker.exists, stage)
            assert killer.stop(signal.SIGKILL) == -signal.SIGKILL
            operator.socket.close()
        finally:
            killer.stop(signal.SIGKILL)

        _post_crash_restart_restore_assertions(workspace, stage, state)
        assert monitor.peak_bytes <= DISK and monitor.peak_files <= FILES
        return {'stage': stage, 'disk_peak_bytes': monitor.peak_bytes,
                'disk_peak_files': monitor.peak_files}
    finally:
        monitor.stop()


def space_reclaim_case(workspace, blocks, waves):
    """Delete both recovery points, close every handle and compact: RP-only
    generations must be reclaimed; ordinary edits survive restart."""
    workspace = Path(workspace)
    workspace.mkdir(parents=True, exist_ok=True)
    monitor = DiskMonitor(workspace / 'data')
    monitor.start()
    try:
        service = Service(workspace)
        try:
            port = service.ready()
            with Client(port) as client:
                state = drive_load(client, blocks, waves)
                status = good(client.request('status'))
                assert status['active_views'] == 0, status
                files_before = {p.name: p.stat().st_size for p in (workspace / 'data').iterdir()
                                if FILE.fullmatch(p.name)}
                assert (workspace / 'data' / '0-0.seg').exists()
                assert any(name.startswith('1-') and name.endswith('.seg') for name in files_before)
                deleted1 = good(client.request('delete_recovery_point', name=RP1))
                deleted2 = good(client.request('delete_recovery_point', name=RP2))
                assert deleted1['ok'] and deleted2['ok']
                status = good(client.request('status'))
                assert status['recovery_points'] == 0, status
                compacted = good(client.request('compact'))
                assert compacted['generation'] == 4, compacted
                edit = [(0, 0, b'after-reclaim-edit')]
                edited = good(client.request('splice', expected_version=128,
                                            edits=edits_wire(edit)))
                assert edited['version'] == 129, edited
                v129 = oracle(state.v128, edit)
                good(client.request('compact'))
        finally:
            service.stop(signal.SIGTERM)

        data_dir = workspace / 'data'
        segment_files = sorted(p.name for p in data_dir.glob('*.seg'))
        assert segment_files, 'expected current-generation segments'
        assert all(name.split('-', 1)[0] == '5' for name in segment_files), segment_files
        assert not (data_dir / '0-0.seg').exists()
        assert not any(name.startswith(('0-', '1-', '2-', '3-', '4-')) for name in segment_files), segment_files
        total = sum(p.stat().st_size for p in data_dir.iterdir() if FILE.fullmatch(p.name))
        count = sum(1 for p in data_dir.iterdir() if FILE.fullmatch(p.name))
        assert total <= DISK and count <= FILES
        assert monitor.peak_bytes <= DISK and monitor.peak_files <= FILES

        restarted = Service(workspace)
        try:
            with Client(restarted.ready()) as client:
                check_version(client, 129, v129)
                status = good(client.request('status'))
                assert status['version'] == 129 and status['recovery_points'] == 0, status
                follow = [(len(v129), 0, b'persisted')]
                response = good(client.request('splice', expected_version=129,
                                               edits=edits_wire(follow)))
                assert response['version'] == 130
                v130 = oracle(v129, follow)
        finally:
            restarted.stop(signal.SIGTERM)

        again = Service(workspace)
        try:
            with Client(again.ready()) as client:
                check_version(client, 130, v130)
        finally:
            again.stop(signal.SIGTERM)
        return {'segment_files_after_reclaim': segment_files, 'managed_bytes': total,
                'managed_files': count, 'disk_peak_bytes': monitor.peak_bytes,
                'disk_peak_files': monitor.peak_files}
    finally:
        monitor.stop()
