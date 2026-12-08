"""Shared orchestration for the fork (working-copy) acceptance regression.

Drives the exact seed-64127 mixed workload from ``tools/verify_baseline.py``
with one source edit connection, two reader connections and one fork
connection (in-process threads, each owning its own framed socket), plus
file-controlled server barriers and SIGKILL replay helpers.
"""
import base64
import json
import os
import queue
import shutil
import signal
import stat as stat_module
import struct
import threading
import time
from pathlib import Path

from durable_byte_rope.wire import FRAME, exact, send

from tests.support import (Client as SupportClient, Service, check_version,
                           edits_wire, files as digest_files, good, oracle)

READ_BYTES = 4096
FORK_SNAPSHOT_STAGE = 'fork_snapshot'
FORK_COMMITTED_STAGE = 'fork_committed'
PEAK_LIMIT_BYTES = 20 * 1024 * 1024
COMPACT_WAVES = (7, 15, 23)


def seed_workload():
    from tools.verify_baseline import inputs
    blocks, waves, input_hash = inputs()
    return blocks, waves, input_hash


def version_oracles(blocks, waves):
    """Byte sequence of every committed version: index == version."""
    versions = [b'']
    data = b''
    for block in blocks:
        data = oracle(data, [(len(data), 0, block)])
        versions.append(data)
    for _reads, batches, _compact in waves:
        for batch in batches:
            data = oracle(data, batch)
            versions.append(data)
    return versions


def wave_generation(wave_index):
    """Generation in effect at the start of wave ``wave_index``."""
    return sum(1 for compact_wave in COMPACT_WAVES if compact_wave < wave_index)


def sum_regular_bytes(paths):
    total = 0
    for raw in paths:
        root = Path(raw)
        if root.is_file():
            try:
                total += root.stat().st_size
            except FileNotFoundError:
                pass
            continue
        if not root.exists():
            continue
        for dirpath, _dirs, names in os.walk(root):
            for name in names:
                try:
                    info = os.lstat(Path(dirpath) / name)
                except FileNotFoundError:
                    continue
                if stat_module.S_ISREG(info.st_mode):
                    total += info.st_size
    return total


class BarrierControl:
    """Arm/entered/release file protocol understood by Store.file_barrier."""

    def __init__(self, directory):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)

    def arm(self, stage):
        (self.dir / f'{stage}.arm').write_text('arm', encoding='utf-8')

    def wait_entered(self, stage, timeout=60):
        marker = self.dir / f'{stage}.entered'
        deadline = time.monotonic() + timeout
        while not marker.exists():
            if time.monotonic() > deadline:
                names = sorted(p.name for p in self.dir.iterdir())
                raise TimeoutError(f'barrier {stage} never entered; files={names}')
            time.sleep(0.005)
        return marker.read_text(encoding='utf-8')

    def release(self, stage):
        (self.dir / f'{stage}.release').write_text('release', encoding='utf-8')


def receive_long(sock, timeout=900):
    deadline = time.monotonic() + timeout
    size, = struct.unpack('>I', exact(sock, 4, deadline))
    if not 0 < size <= FRAME:
        raise ValueError(f'invalid frame length {size}')
    payload = exact(sock, size, deadline)
    return json.loads(payload.decode('utf-8'))


class ForkCall(threading.Thread):
    """One fork request on its own connection with a long response deadline."""

    def __init__(self, endpoint, expected, target, timeout=900):
        super().__init__(daemon=True)
        self.endpoint = endpoint
        self.expected = expected
        self.target = Path(target)
        self.timeout = timeout
        self.response = None
        self.error = None
        self.started_ns = None
        self.finished_ns = None

    def run(self):
        self.started_ns = time.monotonic_ns()
        try:
            with SupportClient(self.endpoint) as client:
                send(client.socket, {'op': 'fork', 'expected_version': self.expected,
                                     'target': str(self.target)})
                self.response = receive_long(client.socket, self.timeout)
        except BaseException as exc:  # handed to the orchestrator
            self.error = exc
        finally:
            self.finished_ns = time.monotonic_ns()

    def join_result(self, timeout=180):
        self.join(timeout)
        if self.is_alive():
            raise TimeoutError('fork call did not finish')
        return self.response, self.error


def fork_call_sync(endpoint, expected, target, timeout=300):
    call = ForkCall(endpoint, expected, target, timeout=timeout)
    call.start()
    response, error = call.join_result(timeout + 30)
    if error is not None:
        raise error
    return response


class SizeSampler(threading.Thread):
    def __init__(self, paths, interval=0.001):
        super().__init__(daemon=True)
        self.paths = [Path(p) for p in paths]
        self.interval = interval
        self.peak = 0
        self.samples = 0
        self._stop_event = threading.Event()

    def run(self):
        while not self._stop_event.is_set():
            total = sum_regular_bytes(self.paths)
            self.samples += 1
            if total > self.peak:
                self.peak = total
            self._stop_event.wait(self.interval)

    def stop(self):
        self._stop_event.set()
        self.join(5)
        return self.peak


class ReaderWorker(threading.Thread):
    """Persistent read connection running the baseline wave protocol."""

    def __init__(self, endpoint, name):
        super().__init__(daemon=True, name=name)
        self.endpoint = endpoint
        self.cmd_q = queue.Queue()
        self.pinned_q = queue.Queue()
        self.result_q = queue.Queue()
        self.error = None

    def run(self):
        try:
            with SupportClient(self.endpoint) as client:
                while True:
                    command = self.cmd_q.get()
                    if command is None:
                        return
                    version, generation, length, offsets, references, first_gate, last_gate = command
                    view = good(client.request('open_view', version=version))
                    if ((view['version'], view['generation'], view['length'])
                            != (version, generation, length)):
                        raise AssertionError(f'reader view mismatch: {view}')
                    self.pinned_q.put('pinned')
                    samples = []
                    for index, (offset, expected_bytes) in enumerate(
                            zip(offsets, references, strict=True)):
                        if index == 0 and not first_gate.wait(60):
                            raise TimeoutError('first read gate')
                        if index == 7 and not last_gate.wait(60):
                            raise TimeoutError('last read gate')
                        started = time.monotonic_ns()
                        response = good(client.request('read', handle=view['handle'],
                                                       offset=offset, length=READ_BYTES))
                        elapsed_ms = (time.monotonic_ns() - started) / 1e6
                        data = base64.b64decode(response['data_b64'])
                        if data != expected_bytes:
                            raise AssertionError(
                                f'{self.name}: bad bytes at version {version} offset {offset}')
                        if response['generation'] != generation:
                            raise AssertionError('reader generation drift')
                        samples.append({'elapsed_ms': elapsed_ms, 'at': time.monotonic(),
                                        'offset': offset})
                    good(client.request('close_view', handle=view['handle']))
                    self.result_q.put(samples)
        except BaseException as exc:
            self.error = exc
            self.pinned_q.put(exc)
            self.result_q.put(exc)

    def shutdown(self):
        self.cmd_q.put(None)
        self.join(10)


def _drain_pinned(reader):
    message = reader.pinned_q.get(timeout=60)
    if message != 'pinned':
        raise AssertionError(f'reader {reader.name} failed to pin: {message!r}')


def run_wave(wave_index, wave, versions, writer, readers, progress):
    """Coordinate one mixed wave with the baseline barrier ordering."""
    offset_lists, batches, compact = wave
    start_version = 32 + wave_index * 4
    current = versions[start_version]
    previous = versions[start_version - 1]
    gates = []
    for index, (reader, offsets, reference) in enumerate(
            zip(readers, offset_lists, (current, previous), strict=True)):
        first_gate = threading.Event()
        last_gate = threading.Event()
        gates.append((first_gate, last_gate))
        expected_slices = [reference[o:o + READ_BYTES] for o in offsets]
        reader.cmd_q.put((start_version - index, wave_generation(wave_index), len(reference),
                          offsets, expected_slices, first_gate, last_gate))
    for reader in readers:
        _drain_pinned(reader)
    for first_gate, _last in gates:
        first_gate.set()
    timings = []
    version = start_version
    for batch in batches:
        started = time.monotonic_ns()
        response = good(writer.request('splice', expected_version=version,
                                        edits=edits_wire(batch)))
        elapsed = (time.monotonic_ns() - started) / 1e6
        version += 1
        if response['version'] != version or response['length'] != len(current):
            raise AssertionError(f'wave {wave_index} splice mismatch: {response}')
        timings.append(elapsed)
        progress.append(('splice', time.monotonic()))
        current = oracle(current, batch)
    published = None
    if compact:
        started = time.monotonic_ns()
        published = good(writer.request('compact'))
        timings.append((time.monotonic_ns() - started) / 1e6)
        progress.append(('compact', time.monotonic()))
    for _first, last_gate in gates:
        last_gate.set()
    observed = []
    for reader in readers:
        result = reader.result_q.get(timeout=180)
        if isinstance(result, BaseException):
            raise result
        observed.extend(result)
        progress.extend(('read', sample['at']) for sample in result)
    if len(observed) != 16:
        raise AssertionError(f'wave {wave_index}: expected 16 read samples, got {len(observed)}')
    return {'version': version, 'commit_ms': timings[:4],
            'read_ms': [s['elapsed_ms'] for s in observed],
            'published': published, 'compact': compact}


def start_source(run_dir, *, controlled=True):
    run_dir = Path(run_dir)
    source_ws = run_dir / 'source'
    source_ws.mkdir(parents=True, exist_ok=True)
    barriers = BarrierControl(run_dir / 'barriers') if controlled else None
    service = Service(source_ws, barrier_dir=barriers.dir if barriers else None)
    endpoint = service.ready()
    return service, endpoint, barriers


def start_target(run_dir):
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    service = Service(run_dir, data_name='target')
    return service, service.ready()


def preload_seed(writer, blocks, versions):
    version = 0
    for block in blocks:
        response = good(writer.request('splice', expected_version=version,
                                        edits=edits_wire([(len(versions[version]), 0, block)])))
        version += 1
        if response['version'] != version or response['length'] != len(versions[version]):
            raise AssertionError(f'preload mismatch at {version}: {response}')


def make_readers(endpoint):
    readers = [ReaderWorker(endpoint, f'fork-reader-{i}') for i in range(2)]
    for reader in readers:
        reader.start()
    return readers


def stop_readers(readers):
    for reader in readers:
        reader.shutdown()
        if reader.error is not None:
            raise AssertionError(f'reader thread failed: {reader.error!r}')


def setup_to_version_60(endpoint, blocks, waves, versions):
    writer = SupportClient(endpoint)
    preload_seed(writer, blocks, versions)
    readers = make_readers(endpoint)
    progress = []
    wave_records = []
    for index in range(7):
        wave_records.append(run_wave(index, waves[index], versions, writer, readers, progress))
    status = good(writer.request('status'))
    if status['version'] != 60 or status['generation'] != 0:
        raise AssertionError(f'expected source at v60/gen0, got {status}')
    return writer, readers, progress, wave_records, status


def paused_waves_8_9(writer, readers, waves, versions, progress):
    records = [run_wave(7, waves[7], versions, writer, readers, progress),
               run_wave(8, waves[8], versions, writer, readers, progress)]
    return records


def verify_window(client, versions, start, end):
    for version in range(start, end + 1):
        check_version(client, version, versions[version])


def run_measured_once(run_dir, label='measured'):
    """One warmup/measured run: v60 fork paused through waves 8-9, release,
    verify the target reads 53..60. Returns the measurement record."""
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    service, endpoint, barriers = start_source(run_dir, controlled=True)
    writer = None
    readers = []
    target_service = None
    sampler = None
    fork = None
    try:
        blocks, waves, input_hash = seed_workload()
        versions = version_oracles(blocks, waves)
        writer, readers, _setup_progress, _setup_waves, _status = setup_to_version_60(
            endpoint, blocks, waves, versions)
        target = run_dir / 'target'
        barriers.arm(FORK_SNAPSHOT_STAGE)
        sampler = SizeSampler([target])
        sampler.start()
        started_ns = time.monotonic_ns()
        fork = ForkCall(endpoint, 60, target)
        fork.start()
        entered = barriers.wait_entered(FORK_SNAPSHOT_STAGE)
        progress = []
        wave_records = paused_waves_8_9(writer, readers, waves, versions, progress)
        release_at = time.monotonic()
        barriers.release(FORK_SNAPSHOT_STAGE)
        response, error = fork.join_result(240)
        finished_ns = time.monotonic_ns()
        peak = sampler.stop()
        sampler = None
        if error is not None:
            raise error
        if not response or response.get('ok') is not True:
            raise AssertionError(f'fork failed: {response}')
        if response['version'] != 60 or response['versions'] != list(range(53, 61)):
            raise AssertionError(f'unexpected fork snapshot: {response}')
        ordering_ok = all(event_time < release_at for _label, event_time in progress)
        source_status = good(writer.request('status'))
        if (source_status['version'], source_status['generation']) != (68, 1):
            raise AssertionError(f'source did not reach v68/gen1: {source_status}')
        with SupportClient(endpoint) as probe:
            stale_view = probe.request('open_view', version=60)
            if stale_view.get('error') != 'version_unavailable':
                raise AssertionError(f'v60 still openable on source: {stale_view}')
        target_service, target_endpoint = start_target(run_dir)
        with SupportClient(target_endpoint) as target_client:
            verify_window(target_client, versions, 53, 60)
            target_status = good(target_client.request('status'))
        target_service.stop()
        target_service = None
        stop_readers(readers)
        readers = []
        writer.socket.close()
        writer = None
        service.stop()
        usage = service.usage
        return {
            'label': label, 'run_dir': str(run_dir), 'pid': service.pid,
            'transport': service.transport, 'barrier_entered': entered,
            'fork_latency_ms': (finished_ns - started_ns) / 1e6,
            'fork_request_to_reply_s': (fork.finished_ns - fork.started_ns) / 1e9,
            'peak_copy_bytes': peak, 'peak_copy_mib': peak / (1 << 20),
            'peak_within_20MiB': peak <= PEAK_LIMIT_BYTES,
            'response_target_managed_bytes': response['target_managed_bytes'],
            'response_target_managed_files': response['target_managed_files'],
            'ordering_success_before_release': ordering_ok,
            'progress_success_events': len(progress),
            'wave8_version': wave_records[0]['version'],
            'wave9_version': wave_records[1]['version'],
            'round8_compact_generation': wave_records[0]['published']['generation'],
            'source_final': {'version': source_status['version'],
                             'generation': source_status['generation'],
                             'managed_bytes': source_status['managed_bytes'],
                             'managed_files': source_status['managed_files']},
            'target_first_start': {'version': target_status['version'],
                                   'generation': target_status['generation'],
                                   'min_version': target_status['min_version'],
                                   'max_version': target_status['max_version'],
                                   'managed_bytes': target_status['managed_bytes'],
                                   'managed_files': target_status['managed_files']},
            'service_peak_rss_kib': usage.ru_maxrss if usage else None,
            'input_sha256': input_hash,
            'fork_response': response,
        }
    finally:
        if sampler is not None:
            sampler.stop()
        if readers:
            stop_readers(readers)
        if writer is not None:
            try:
                writer.socket.close()
            except OSError:
                pass
        if target_service is not None:
            target_service.stop()
        if service.reap() is None:
            service.stop()


def run_functional(run_dir):
    """The full paragraph-1 acceptance flow with divergent follow-up edits,
    restarts of both services and the source-directory-unavailable target
    restart. Returns a report; raises on any violated contract."""
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    checks = {}
    report = {'run_dir': str(run_dir), 'checks': checks}
    service, endpoint, barriers = start_source(run_dir, controlled=True)
    writer = None
    readers = []
    target_service = None
    target_writer = None
    source_restart = None
    target_restart = None
    target_hidden = None
    sampler = None
    try:
        blocks, waves, input_hash = seed_workload()
        versions = version_oracles(blocks, waves)
        writer, readers, _setup_progress, _setup_waves, _status = setup_to_version_60(
            endpoint, blocks, waves, versions)

        target = run_dir / 'target'
        barriers.arm(FORK_SNAPSHOT_STAGE)
        sampler = SizeSampler([target])
        sampler.start()
        fork = ForkCall(endpoint, 60, target)
        fork.start()
        barriers.wait_entered(FORK_SNAPSHOT_STAGE)
        progress = []
        paused_records = paused_waves_8_9(writer, readers, waves, versions, progress)
        release_at = time.monotonic()
        barriers.release(FORK_SNAPSHOT_STAGE)
        response, error = fork.join_result(240)
        peak = sampler.stop()
        sampler = None
        if error is not None:
            raise error
        checks['fork_ok'] = bool(response and response.get('ok') is True)
        checks['fork_window_53_60'] = response['versions'] == list(range(53, 61))
        checks['fork_version_60'] = response['version'] == 60
        checks['ordering_success_before_release'] = all(
            t < release_at for _label, t in progress)
        checks['peak_bytes_within_20MiB'] = peak <= PEAK_LIMIT_BYTES
        report['peak_copy_bytes'] = peak
        report['fork_response'] = response
        report['paused_wave_versions'] = [r['version'] for r in paused_records]
        report['round8_compact'] = paused_records[0]['published']

        source_status_now = good(writer.request('status'))
        checks['source_advanced_to_68_gen1'] = (
            source_status_now['version'] == 68 and source_status_now['generation'] == 1)

        # Target first start must read the complete inherited window.
        target_service, target_endpoint = start_target(run_dir)
        with SupportClient(target_endpoint) as target_client:
            verify_window(target_client, versions, 53, 60)
            target_first = good(target_client.request('status'))
        checks['target_first_start_reads_53_60'] = (
            target_first['version'] == 60 and target_first['min_version'] == 53
            and target_first['max_version'] == 60 and target_first['generation'] == 1)
        report['target_first_status'] = target_first
        # Keep the target connection for its own divergent edit later.
        target_writer = SupportClient(target_endpoint)

        # Source finishes the remaining waves 10..24.
        continue_progress = []
        for index in range(9, len(waves)):
            run_wave(index, waves[index], versions, writer, readers, continue_progress)
        final_source = good(writer.request('status'))
        checks['source_completes_24_waves_v128_gen3'] = (
            final_source['version'] == 128 and final_source['generation'] == 3)
        stop_readers(readers)
        readers = []

        # Divergent source edit + compaction, then restart and verify.
        source_edit = [(4096, 0, b'\x00SOURCE-DIVERGENT-64127')]
        source_edit_wire = edits_wire(source_edit)
        response = good(writer.request('splice', expected_version=128, edits=source_edit_wire))
        checks['source_divergent_commit_129'] = response['version'] == 129
        source_divergent_bytes = oracle(versions[128], source_edit)
        source_compact = good(writer.request('compact'))
        checks['source_divergent_compact_gen4'] = source_compact['generation'] == 4
        writer.socket.close()
        writer = None
        service.stop()
        service = None
        source_restart = Service(run_dir / 'source')
        source_endpoint2 = source_restart.ready()
        with SupportClient(source_endpoint2) as client:
            status = good(client.request('status'))
            checks['source_restart_v129_gen4'] = (
                status['version'] == 129 and status['generation'] == 4)
            verify_window(client, versions, 122, 128)
            check_version(client, 129, source_divergent_bytes)
            checks['source_restart_window_bytes'] = True
        source_restart.stop()
        source_restart = None

        # Divergent target edit + compaction, then restart and verify.
        target_edit = [(8192, 0, b'TARGET-DIVERGENT-\xff\xfe')]
        response = good(target_writer.request('splice', expected_version=60,
                                              edits=edits_wire(target_edit)))
        checks['target_divergent_commit_61'] = response['version'] == 61
        target_v61_bytes = oracle(versions[60], target_edit)
        target_compact = good(target_writer.request('compact'))
        checks['target_divergent_compact_gen2'] = target_compact['generation'] == 2
        target_writer.socket.close()
        target_writer = None
        target_service.stop()
        target_service = None
        target_restart = Service(run_dir, data_name='target')
        target_endpoint2 = target_restart.ready()
        with SupportClient(target_endpoint2) as client:
            status = good(client.request('status'))
            checks['target_restart_window_54_61'] = (
                status['version'] == 61 and status['generation'] == 2
                and status['min_version'] == 54 and status['max_version'] == 61)
            verify_window(client, versions, 54, 60)
            check_version(client, 61, target_v61_bytes)
            checks['target_restart_bytes'] = True
        target_restart.stop()
        target_restart = None

        # Source data directory temporarily inaccessible: target restarts and
        # commits an ordinary edit on its own.
        source_data = run_dir / 'source' / 'data'
        hidden = run_dir / 'source' / 'data.hidden'
        shutil.move(str(source_data), str(hidden))
        checks['source_dir_hidden'] = hidden.exists() and not source_data.exists()
        try:
            target_hidden = Service(run_dir, data_name='target')
            target_endpoint3 = target_hidden.ready()
            hidden_edit = [(12345, 0, b'WHILE-SOURCE-DATA-UNAVAILABLE')]
            with SupportClient(target_endpoint3) as client:
                status = good(client.request('status'))
                checks['target_restart_without_source_v61'] = (
                    status['version'] == 61 and status['generation'] == 2)
                response = good(client.request(
                    'splice', expected_version=61, edits=edits_wire(hidden_edit)))
                checks['target_edit_while_source_hidden_v62'] = response['version'] == 62
                target_v62_bytes = oracle(target_v61_bytes, hidden_edit)
                check_version(client, 62, target_v62_bytes)
                checks['target_read_after_hidden_edit'] = True
            target_hidden.stop()
            target_hidden = None
        finally:
            if hidden.exists() and not source_data.exists():
                shutil.move(str(hidden), str(source_data))

        report['all_checks_passed'] = all(checks.values())
        if not report['all_checks_passed']:
            raise AssertionError(f'functional acceptance checks failed: {checks}')
        return report
    finally:
        if sampler is not None:
            sampler.stop()
        if readers:
            stop_readers(readers)
        if writer is not None:
            try:
                writer.socket.close()
            except OSError:
                pass
        if target_writer is not None:
            try:
                target_writer.socket.close()
            except OSError:
                pass
        for svc in (target_hidden, target_restart, source_restart, target_service, service):
            if svc is not None and svc.reap() is None:
                svc.stop()


def setup_waves_writer_only(writer, waves, count):
    """Run the first ``count`` seed waves on the writer connection only."""
    version = 32
    for index in range(count):
        for batch in waves[index][1]:
            response = good(writer.request('splice', expected_version=version,
                                            edits=edits_wire(batch)))
            version += 1
            if response['version'] != version:
                raise AssertionError(f'setup wave {index} mismatch at {version}')
    return version


def run_kill_replay(root_dir, kind):
    """SIGKILL replay at one of the two fork durability boundaries.

    kind='before_commit': killed while paused at the pre-target barrier;
    the target must never appear and a re-fork from recovered head succeeds.
    kind='after_commit': killed after the target is durable but before the
    reply; the target must restart with versions 53..60 and reject re-fork.
    """
    if kind not in ('before_commit', 'after_commit'):
        raise ValueError(kind)
    root_dir = Path(root_dir) / kind
    root_dir.mkdir(parents=True, exist_ok=True)
    stage = FORK_SNAPSHOT_STAGE if kind == 'before_commit' else FORK_COMMITTED_STAGE
    service, endpoint, barriers = start_source(root_dir, controlled=True)
    writer = None
    readers = []
    target_service = None
    source_restart = None
    fork = None
    result = {'kind': kind, 'stage': stage}
    try:
        blocks, waves, _input_hash = seed_workload()
        versions = version_oracles(blocks, waves)
        writer = SupportClient(endpoint)
        preload_seed(writer, blocks, versions)
        head = setup_waves_writer_only(writer, waves, 7)
        if head != 60:
            raise AssertionError(f'setup ended at v{head}, expected 60')

        target = root_dir / 'target'
        barriers.arm(stage)
        fork = ForkCall(endpoint, 60, target)
        fork.start()
        barriers.wait_entered(stage)

        # Rounds 8 and 9 (waves 7 and 8): all eight batches, the round-8
        # compaction and the planned 4 KiB reads on both connections must be
        # confirmed before the SIGKILL.
        readers = make_readers(endpoint)
        progress = []
        wave7 = run_wave(7, waves[7], versions, writer, readers, progress)
        wave8 = run_wave(8, waves[8], versions, writer, readers, progress)
        result['wave_versions'] = [wave7['version'], wave8['version']]
        result['round8_compact_generation'] = wave7['published']['generation']
        result['progress_success_events'] = len(progress)

        kill_status = service.stop(signal.SIGKILL)
        result['source_kill_status'] = kill_status
        service = None
        _response, error = fork.join_result(60)
        result['fork_client_error'] = repr(error) if error is not None else None
        stop_readers(readers)
        readers = []
        writer.socket.close()
        writer = None

        if kind == 'before_commit':
            result['target_absent_after_kill'] = not target.exists()
            stray = [p for p in root_dir.rglob('*')
                     if p.is_file() and 'source' not in p.parts
                     and 'barriers' not in p.parts]
            result['stray_files_after_kill'] = [str(p.relative_to(root_dir)) for p in stray]
            source_restart = Service(root_dir / 'source')
            restart_endpoint = source_restart.ready()
            with SupportClient(restart_endpoint) as client:
                status = good(client.request('status'))
            result['recovered_source'] = {'version': status['version'],
                                          'generation': status['generation']}
            if (status['version'], status['generation']) != (68, 1):
                raise AssertionError(f'recovered source wrong: {status}')
            orphan = root_dir / 'source' / 'data' / '0-0.seg'
            result['orphan_gen0_segment_reclaimed'] = not orphan.exists()

            refork = good(fork_call_sync(restart_endpoint, 68, target))
            result['refork_ok'] = True
            result['refork_versions'] = refork['versions']
            if refork['versions'] != list(range(61, 69)):
                raise AssertionError(f'refork window wrong: {refork["versions"]}')
            target_service, target_endpoint = start_target(root_dir)
            with SupportClient(target_endpoint) as client:
                verify_window(client, versions, 61, 68)
                tstatus = good(client.request('status'))
            result['refork_target_status'] = {'version': tstatus['version'],
                                              'generation': tstatus['generation'],
                                              'min_version': tstatus['min_version'],
                                              'max_version': tstatus['max_version']}
            target_service.stop()
            target_service = None
            source_restart.stop()
            source_restart = None
            result['passed'] = (result['target_absent_after_kill']
                                 and not result['stray_files_after_kill']
                                 and result['orphan_gen0_segment_reclaimed'])
            if not result['passed']:
                raise AssertionError(f'kill-before-commit replay failed: {result}')
            return result

        result['target_durable_after_kill'] = (target / 'HEAD').exists() and (target / '1.cp').exists()
        source_restart = Service(root_dir / 'source')
        restart_endpoint = source_restart.ready()
        with SupportClient(restart_endpoint) as client:
            status = good(client.request('status'))
        result['recovered_source'] = {'version': status['version'],
                                      'generation': status['generation']}
        if (status['version'], status['generation']) != (68, 1):
            raise AssertionError(f'recovered source wrong: {status}')

        target_service, target_endpoint = start_target(root_dir)
        before = digest_files(target)
        with SupportClient(target_endpoint) as client:
            verify_window(client, versions, 53, 60)
            tstatus = good(client.request('status'))
            reject = client.request('fork', expected_version=60, target=str(target))
        after = digest_files(target)
        result['target_status'] = {'version': tstatus['version'], 'generation': tstatus['generation'],
                                   'min_version': tstatus['min_version'],
                                   'max_version': tstatus['max_version']}
        result['refork_rejected'] = reject.get('ok') is False
        result['refork_error_code'] = reject.get('error')
        result['target_files_unchanged_by_reject'] = before == after
        target_service.stop()
        target_service = None
        source_restart.stop()
        source_restart = None
        result['passed'] = (result['target_durable_after_kill']
                            and result['refork_rejected']
                            and result['target_files_unchanged_by_reject'])
        if not result['passed']:
            raise AssertionError(f'kill-after-commit replay failed: {result}')
        return result
    finally:
        if readers:
            stop_readers(readers)
        if writer is not None:
            try:
                writer.socket.close()
            except OSError:
                pass
        if target_service is not None and target_service.reap() is None:
            target_service.stop()
        if source_restart is not None and source_restart.reap() is None:
            source_restart.stop()
        if service is not None and service.reap() is None:
            service.stop(signal.SIGKILL)

