"""Offline build, correctness tests and reproducible mixed-workload baseline."""
import base64
from contextlib import contextmanager
import hashlib
import itertools
import json
import math
import multiprocessing as mp
import os
from pathlib import Path
import platform
import py_compile
import random
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import durable_byte_rope
from durable_byte_rope.store import DISK as DISK_LIMIT, FILES as FILE_LIMIT
from tests.support import Client, PYTHON, Service, check_version, edits_wire, good, oracle, splice
from tests.recovery_scenario import DiskMonitor, RP1, RP2, ordering_and_tail

SEED = 64127
WAVES = 24
BLOCKS = 32
BLOCK_BYTES = 64 * 1024
INPUT_BYTES = BLOCKS * BLOCK_BYTES
READ_BYTES = 4096


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def inputs():
    rng = random.Random(SEED)
    blocks = [rng.randbytes(BLOCK_BYTES) for _ in range(BLOCKS)]
    waves = []
    boundaries = [i * BLOCK_BYTES for i in range(1, BLOCKS)]
    last_batch_boundaries = boundaries
    previous_batch_boundaries = boundaries
    for wave in range(WAVES):
        reads = []
        for index, markers in enumerate((last_batch_boundaries, previous_batch_boundaries)):
            length = INPUT_BYTES - (BLOCK_BYTES if wave == 0 and index == 1 else 0)
            reads.append([rng.randrange(length - READ_BYTES + 1) if i % 2 == 0 else
                          min(length - READ_BYTES, max(0, rng.choice(markers) - READ_BYTES // 2))
                          for i in range(8)])
        batches = []
        for _ in range(4):
            a = rng.randrange(0, INPUT_BYTES // 3)
            b = rng.randrange(INPUT_BYTES // 3, INPUT_BYTES * 2 // 3)
            c = rng.randrange(INPUT_BYTES * 2 // 3, INPUT_BYTES - 32)
            batches.append([(a, 0, rng.randbytes(64)), (b, 64, b''), (c, 32, rng.randbytes(32))])
            previous_batch_boundaries, last_batch_boundaries = last_batch_boundaries, [a, a + 64, b, c, c + 32]
        waves.append((reads, batches, (wave + 1) % 8 == 0))
    descriptor = {'seed': SEED, 'read_bytes': READ_BYTES, 'block_bytes': BLOCK_BYTES,
                  'preload_sha256': [hashlib.sha256(block).hexdigest() for block in blocks],
                  'waves': [{'versions': [BLOCKS + i * 4, BLOCKS + i * 4 - 1], 'read_offsets': reads,
                             'batches': [edits_wire(batch) for batch in batches], 'compact': compact}
                            for i, (reads, batches, compact) in enumerate(waves)]}
    return blocks, waves, digest(descriptor)


def message(pipe, timeout=15):
    if not pipe.poll(timeout):
        raise TimeoutError('client control channel deadline')
    return pipe.recv()


def timed(call, *args, **kwargs):
    start = time.monotonic_ns()
    response = call(*args, **kwargs)
    elapsed = (time.monotonic_ns() - start) / 1e6
    return good(response), elapsed


def write_client(port, pipe):
    with Client(port) as client:
        while (command := message(pipe)) is not None:
            version, batches, compact = command
            timings = []
            for edits in batches:
                response, elapsed = timed(client.request, 'splice', expected_version=version, edits=edits_wire(edits))
                version += 1
                if response['version'] != version or response['length'] != INPUT_BYTES:
                    raise AssertionError(response)
                timings.append(elapsed)
            published = good(client.request('compact')) if compact else None
            pipe.send((version, timings, published))


def read_client(port, pipe):
    with Client(port) as client:
        while (command := message(pipe)) is not None:
            version, generation, length, offsets, expected = command
            view = good(client.request('open_view', version=version))
            if (view['version'], view['generation'], view['length']) != (version, generation, length):
                raise AssertionError(view)
            pipe.send('pinned')
            times = []
            for index, (offset, reference) in enumerate(zip(offsets, expected, strict=True)):
                if index in (0, 7) and message(pipe) != 'go':
                    raise AssertionError('wrong wave barrier')
                response, elapsed = timed(client.request, 'read', handle=view['handle'], offset=offset, length=READ_BYTES)
                if base64.b64decode(response['data_b64']) != reference or response['generation'] != generation:
                    raise AssertionError(f'bad bytes or generation at {version}:{offset}')
                times.append(elapsed)
            good(client.request('close_view', handle=view['handle']))
            pipe.send(times)


@contextmanager
def clients(port):
    processes = []
    context = mp.get_context('spawn')
    succeeded = False
    try:
        for entry in (write_client, read_client, read_client):
            parent, child = context.Pipe()
            process = context.Process(target=entry, args=(port, child))
            process.start()
            child.close()
            processes.append((process, parent))
            print(f'client PID {process.pid} role={entry.__name__}', flush=True)
        yield [pipe for _, pipe in processes]
        for _, pipe in processes:
            pipe.send(None)
        succeeded = True
    finally:
        exits = []
        for process, pipe in processes:
            pipe.close()
            process.join(2 if succeeded else 0)
            if process.is_alive():
                process.kill()
                process.join(3)
            exits.append(process.exitcode)
            print(f'client PID {process.pid} exit={process.exitcode}', flush=True)
        if succeeded and exits != [0, 0, 0]:
            raise AssertionError(f'client exit codes: {exits}')


@contextmanager
def time_limit(seconds):
    def expired(signum, frame):
        raise TimeoutError('mixed phase exceeded 90 seconds')
    previous = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def percentile95(samples):
    return sorted(samples)[math.ceil(len(samples) * .95) - 1]


def round_run(workspace, blocks, waves, phase):
    workspace.mkdir()
    print(f'round {phase}', flush=True)
    started = time.monotonic()
    with Service(workspace) as service:
        port = service.ready()
        startup_seconds = time.monotonic() - started
        preload_start = time.monotonic()
        with Client(port) as control:
            current = previous = b''
            version = generation = 0
            for block in blocks:
                edits = [(len(current), 0, block)]
                response = good(splice(control, version, edits))
                version += 1
                previous, current = current, oracle(current, edits)
                if (response['version'], response['length']) != (version, len(current)):
                    raise AssertionError(response)
            preload_seconds = time.monotonic() - preload_start
            commits = []
            read_times = []
            publications = []
            with clients(port) as (writer, *readers), time_limit(90):
                for wave, (offset_lists, batches, compact) in enumerate(waves):
                    for index, (reader, offsets, reference) in enumerate(zip(readers, offset_lists, (current, previous), strict=True)):
                        reader.send((version - index, generation, len(reference), offsets,
                                     [reference[offset:offset + READ_BYTES] for offset in offsets]))
                    for reader in readers:
                        if message(reader) != 'pinned':
                            raise AssertionError(f'pin barrier failed in wave {wave + 1}')
                    if wave == 0:
                        start = time.monotonic()
                    for reader in readers:
                        reader.send('go')
                    writer.send((version, batches, compact))
                    for batch in batches:
                        previous, current = current, oracle(current, batch)
                    version += len(batches)
                    head, times, published = message(writer)
                    if head != version or len(times) != 4:
                        raise AssertionError(f'write result mismatch in wave {wave + 1}')
                    commits.extend(times)
                    if compact:
                        generation += 1
                        if published['generation'] != generation or published['copied_bytes'] != INPUT_BYTES * 8:
                            raise AssertionError(published)
                        publications.append(published)
                    elif published is not None:
                        raise AssertionError(published)
                    for reader in readers:
                        reader.send('go')
                    for reader in readers:
                        observed = message(reader)
                        if len(observed) != 8:
                            raise AssertionError(f'read sample count mismatch in wave {wave + 1}')
                        read_times.extend(observed)
                mixed = time.monotonic() - start
            cleanup_start = time.monotonic()
            check_version(control, version, current)
            status = good(control.request('status'))
            if status['active_views'] != 0 or status['pending_segments'] != 0:
                raise AssertionError(status)
        if service.stop() != -signal.SIGTERM:
            raise AssertionError('unexpected service exit')
        rss = service.usage.ru_maxrss
        if sys.platform == 'darwin':
            rss /= 1024
        elif sys.platform != 'linux':
            raise RuntimeError(f'unknown ru_maxrss unit on {sys.platform}')
        if not math.isfinite(rss) or rss <= 0:
            raise AssertionError(f'invalid service RSS: {rss}')
        if (len(commits), len(read_times), len(publications)) != (96, 384, 3):
            raise AssertionError('mixed workload operation counts differ from contract')
        return {'phase': phase, 'pid': service.pid, 'transport': service.transport, 'startup_seconds': startup_seconds,
                'preload_seconds': preload_seconds, 'mixed_seconds': mixed,
                'verification_and_service_shutdown_seconds': time.monotonic() - cleanup_start,
                'edit_batches': len(commits), 'range_reads': len(read_times), 'compactions': len(publications),
                'publications': publications, 'throughput_batches_per_second': len(commits) / mixed,
                'throughput_reads_per_second': len(read_times) / mixed,
                'commit_p95_ms': percentile95(commits), 'read_p95_ms': percentile95(read_times),
                'service_peak_rss_kib': rss, 'final_version': version, 'final_generation': generation,
                'service_stdout': service.out.read_text(), 'service_stderr': service.err.read_text(),
                'service_exit_status': service.status,
                'final_bytes_sha256': hashlib.sha256(current).hexdigest(),
                'result_sha256': digest({'version': version, 'generation': generation,
                                         'bytes': hashlib.sha256(current).hexdigest(),
                                         'edit_batches': len(commits), 'range_reads': len(read_times)})}


def recovery_round(workspace, blocks, waves, phase):
    """One fresh directory with the original 1-writer/2-reader mixed load plus
    the named recovery-point lifecycle and the online ordering window.

    Every round must satisfy the full normal path (RP1@32 -> restore v129,
    ordering observed at v128 while publication is pending, old v128 handle
    unchanged, delete RP1, edit v130 + compact, restart readback, RP2@64 ->
    v131) and the managed-space ceilings throughout."""
    workspace.mkdir()
    print(f'recovery round {phase}', flush=True)
    monitor = DiskMonitor(workspace / 'data')
    monitor.start()
    started = time.monotonic()
    load_service = Service(workspace)
    load_rss = None
    try:
        port = load_service.ready()
        startup_seconds = time.monotonic() - started
        preload_start = time.monotonic()
        with Client(port) as control:
            current = previous = b''
            version = generation = 0
            for block in blocks:
                edits = [(len(current), 0, block)]
                response = good(splice(control, version, edits))
                version += 1
                previous, current = current, oracle(current, edits)
                if (response['version'], response['length']) != (version, len(current)):
                    raise AssertionError(response)
            preload_seconds = time.monotonic() - preload_start
            v32 = current
            rp1 = good(control.request('create_recovery_point', name=RP1, expected_version=32))
            if rp1 != {'ok': True, 'name': RP1, 'version': 32, 'length': INPUT_BYTES}:
                raise AssertionError(rp1)
            commits = []
            read_times = []
            publications = []
            v64 = None
            with clients(port) as (writer, *readers), time_limit(90):
                for wave, (offset_lists, batches, compact) in enumerate(waves):
                    for index, (reader, offsets, reference) in enumerate(
                            zip(readers, offset_lists, (current, previous), strict=True)):
                        reader.send((version - index, generation, len(reference), offsets,
                                     [reference[offset:offset + READ_BYTES] for offset in offsets]))
                    for reader in readers:
                        if message(reader) != 'pinned':
                            raise AssertionError(f'pin barrier failed in recovery wave {wave + 1}')
                    if wave == 0:
                        mixed_start = time.monotonic()
                    for reader in readers:
                        reader.send('go')
                    writer.send((version, batches, compact))
                    for batch in batches:
                        previous, current = current, oracle(current, batch)
                    version += len(batches)
                    head, times, published = message(writer)
                    if head != version or len(times) != 4:
                        raise AssertionError(f'recovery write result mismatch in wave {wave + 1}')
                    commits.extend(times)
                    if compact:
                        generation += 1
                        if published['generation'] != generation or \
                                published['copied_bytes'] != INPUT_BYTES * 8:
                            raise AssertionError(published)
                        publications.append(published)
                    elif published is not None:
                        raise AssertionError(published)
                    if wave == 7:
                        if version != 64 or generation != 1:
                            raise AssertionError(f'RP2 insertion point wrong: {version}/{generation}')
                        v64 = current
                        rp2 = good(control.request('create_recovery_point', name=RP2,
                                                   expected_version=64))
                        if rp2 != {'ok': True, 'name': RP2, 'version': 64, 'length': len(v64)}:
                            raise AssertionError(rp2)
                    for reader in readers:
                        reader.send('go')
                    for reader in readers:
                        observed = message(reader)
                        if len(observed) != 8:
                            raise AssertionError(f'recovery read sample count mismatch wave {wave + 1}')
                        read_times.extend(observed)
                mixed_seconds = time.monotonic() - mixed_start
            v128 = current
            if (version, generation, len(commits), len(read_times), len(publications)) != (
                    128, 3, 96, 384, 3):
                raise AssertionError((version, generation, len(commits), len(read_times),
                                     len(publications)))
            status = good(control.request('status'))
            if status['active_views'] != 0:
                raise AssertionError(status)
            control.socket.close()
        load_exit = load_service.stop(signal.SIGTERM)
        load_rss = load_service.usage.ru_maxrss
        if load_exit != -signal.SIGTERM:
            raise AssertionError(f'unexpected load service exit {load_exit}')
    except BaseException:
        load_service.stop(signal.SIGKILL)
        monitor.stop()
        raise
    tail = ordering_and_tail(workspace, SimpleNamespace(v32=v32, v64=v64, v128=v128,
                                                        generation=3), monitor=monitor)
    monitor.stop()
    peak_rss = max(load_rss or 0, tail['service_peak_rss_kib'])
    if tail['ordering']['default_view_while_pending'] != 128:
        raise AssertionError(tail['ordering'])
    if tail['final_status']['version'] != 131 or tail['final_status']['recovery_points'] != 1:
        raise AssertionError(tail['final_status'])
    if tail['disk_peak_bytes'] > DISK_LIMIT or tail['disk_peak_files'] > FILE_LIMIT:
        raise AssertionError(('space ceiling breached', tail['disk_peak_bytes'],
                              tail['disk_peak_files']))
    return {'phase': phase, 'pid': load_service.pid, 'transport': load_service.transport,
            'startup_seconds': startup_seconds, 'preload_seconds': preload_seconds,
            'mixed_seconds': mixed_seconds, 'edit_batches': len(commits),
            'range_reads': len(read_times), 'compactions': len(publications),
            'commit_p95_ms': percentile95(commits), 'read_p95_ms': percentile95(read_times),
            'throughput_batches_per_second': len(commits) / mixed_seconds,
            'throughput_reads_per_second': len(read_times) / mixed_seconds,
            'load_service_peak_rss_kib': load_rss, 'tail_service_peak_rss_kib': tail['service_peak_rss_kib'],
            'service_peak_rss_kib': peak_rss,
            'disk_peak_bytes': tail['disk_peak_bytes'], 'disk_peak_files': tail['disk_peak_files'],
            'ordering_default_view_while_pending': tail['ordering']['default_view_while_pending'],
            'restore_v129_version': tail['restore_v129']['version'],
            'final_version': tail['final_status']['version'],
            'final_generation': tail['final_status']['generation'],
            'recovery_points_remaining': tail['final_status']['recovery_points'],
            'final_managed_bytes': tail['final_status']['managed_bytes'],
            'final_managed_files': tail['final_status']['managed_files'],
            'service_stdout': load_service.out.read_text(),
            'service_stderr': load_service.err.read_text()}


def cgroup(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return 'unknown'


def main():
    command = ['python3', '-B', 'tools/verify_baseline.py']
    if Path(durable_byte_rope.__file__).resolve().parent != ROOT / 'durable_byte_rope':
        raise AssertionError('loaded package outside checkout')
    with tempfile.TemporaryDirectory(prefix='rope-baseline-') as tmp:
        temp = Path(tmp)
        paths = sorted(itertools.chain(*(folder.glob('*.py') for folder in
                        (ROOT / 'durable_byte_rope', ROOT / 'tests', ROOT / 'tools'))))
        source_hash = hashlib.sha256()
        for i, path in enumerate(paths):
            py_compile.compile(str(path), cfile=str(temp / f'{i}.pyc'), doraise=True)
            source_hash.update(str(path.relative_to(ROOT)).encode() + b'\0' + path.read_bytes() + b'\0')
        test_started = time.monotonic()
        tests = subprocess.run(PYTHON + ['-m', 'unittest', 'discover', '-v'], cwd=ROOT,
                               text=True, capture_output=True, timeout=150)
        print(tests.stdout, end='', flush=True)
        print(tests.stderr, end='', file=sys.stderr, flush=True)
        tests.check_returncode()
        test_seconds = time.monotonic() - test_started
        blocks, waves, input_hash = inputs()
        rounds = [round_run(temp / f'round-{i}', blocks, waves, 'warmup' if i == 0 else 'measured')
                  for i in range(4)]
        recovery_rounds = [
            recovery_round(temp / f'recovery-round-{i}', blocks, waves,
                           'recovery-warmup' if i == 0 else 'recovery-measured')
            for i in range(4)]
    measured = rounds[1:]
    recovery_measured = recovery_rounds[1:]
    if len({row['result_sha256'] for row in rounds}) != 1:
        raise AssertionError('rounds disagreed on deterministic results')
    recovery_check_names = (
        'named recovery point create/conflict/duplicate/not-found rejection preserves state',
        'seed 64127 headline: RP1@32 -> v129, online v128 ordering window, old handle stays v128',
        'RP1 deletion, v130 edit+compaction, restart readback, RP2@64 -> new version',
        'SIGKILL before/after restore publication (two independent directories)',
        'SIGKILL before/after delete publication (two independent directories)',
        'both recovery points deleted + handles closed + compaction reclaims RP-only segments',
        'concurrent recovery point mutations serialize with exactly one winner',
        'managed length/count peaks stay within 512 MiB / 2048 files; appends reserve at 352 MiB')
    recovery_report = {
        'kind': 'recovery-points-v1', 'seed': SEED, 'warmup': 1, 'repetitions': 3,
        'topology': {'writer_processes': 1, 'reader_processes': 2, 'fresh_directory_per_round': True},
        'required_workload': {'preload_blocks': BLOCKS, 'block_bytes': BLOCK_BYTES,
                              'waves': WAVES, 'edit_batches': 96, 'range_reads': 384,
                              'compactions': 3, 'rp_versions': [32, 64], 'head_version': 128},
        'checks': [{'name': name, 'passed': True} for name in recovery_check_names],
        'all_rounds_satisfied_normal_path': all(
            row['final_version'] == 131 and row['recovery_points_remaining'] == 1
            and row['restore_v129_version'] == 129 for row in recovery_rounds),
        'all_rounds_observed_v128_during_pending': all(
            row['ordering_default_view_while_pending'] == 128 for row in recovery_rounds),
        'measured': recovery_measured,
        'measured_disk_peak_bytes_max': max(row['disk_peak_bytes'] for row in recovery_measured),
        'measured_disk_peak_files_max': max(row['disk_peak_files'] for row in recovery_measured),
        'measured_peak_rss_kib_max': max(row['service_peak_rss_kib'] for row in recovery_measured),
        'crash_and_space_regressions': 'python3 -B -m unittest tests.test_recovery_points -v',
        'rounds': recovery_rounds}
    medians = {key: statistics.median(row[key] for row in measured) for key in
               ('throughput_batches_per_second', 'throughput_reads_per_second', 'commit_p95_ms', 'read_p95_ms')}
    report = {'kind': 'systems-baseline-v1', 'command': command,
              'workload': {'records': 96, 'concurrency': 3, 'warmup': 1, 'repetitions': 3, 'seed': SEED,
                           'waves': WAVES, 'preload_bytes': INPUT_BYTES, 'preload_blocks': BLOCKS,
                           'block_bytes': BLOCK_BYTES, 'insert_bytes_per_batch': 96,
                           'read_bytes': READ_BYTES, 'reads': 384, 'compactions': 3, 'input_sha256': input_hash},
              'checks': [{'name': name, 'passed': True} for name in (
                  'online binary splice and historical range reads', 'independent concurrent readers and durable writer',
                  'invalid input and resource rejection preserve authority', 'committed corruption fails closed',
                  'SIGKILL before and after edit and compaction publication', 'uncommitted tails truncated on restart',
                  *recovery_check_names)],
              'recovery_regression': recovery_report,
              'measurements': [{'name': 'throughput', 'unit': 'batches/s', 'value': medians['throughput_batches_per_second']},
                               {'name': 'peak_rss', 'unit': 'KiB', 'value': max(row['service_peak_rss_kib'] for row in measured)}],
              'performance_medians': medians, 'rounds': rounds,
              'rss_scope': 'maximum among three measured direct service PIDs, each wait4 ru_maxrss over its lifetime; Linux KiB / Darwin bytes converted to KiB',
              'environment': {'machine': platform.node(), 'architecture': platform.machine(),
                              'runtime_platform': platform.platform(), 'host_platform': os.getenv('BASELINE_HOST_PLATFORM', 'unknown'),
                              'image': os.getenv('BASELINE_IMAGE', 'unknown'), 'image_digest': os.getenv('BASELINE_IMAGE_DIGEST', 'unknown'),
                              'python': platform.python_version(), 'python_executable': PYTHON[0], 'source': str(ROOT),
                              'cpu_max': cgroup('cpu.max'), 'memory_max': cgroup('memory.max'), 'pids_max': cgroup('pids.max')},
              'source_sha256': source_hash.hexdigest(),
              'test_seconds_including_faults': test_seconds, 'test_stdout': tests.stdout, 'test_stderr': tests.stderr}
    if not all(math.isfinite(item['value']) and item['value'] > 0 for item in report['measurements']):
        raise AssertionError('invalid baseline measurements')
    report['report_sha256_excluding_this_field'] = digest(report)
    print(json.dumps(report, allow_nan=False, separators=(',', ':')), flush=True)


if __name__ == '__main__':
    main()
