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

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import durable_byte_rope
from tests.support import Client, PYTHON, Service, check_version, edits_wire, good, oracle, splice

SEED = 64127
WAVES = 24
BLOCKS = 32
BLOCK_BYTES = 64 * 1024
INPUT_BYTES = BLOCKS * BLOCK_BYTES
READ_BYTES = 4096
COMPACT_WAVES = (8, 16, 24)
COMPACT_BUDGET = 24 * 1024 * 1024
DISK_BUDGET = 512 * 1024 * 1024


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
        read_seeds = []
        for index in range(2):
            read_seeds.append([(rng.getrandbits(64), rng.getrandbits(64)) for _ in range(8)])
        batches = []
        for _ in range(4):
            a = rng.randrange(0, INPUT_BYTES // 3)
            b = rng.randrange(INPUT_BYTES // 3, INPUT_BYTES * 2 // 3)
            c = rng.randrange(INPUT_BYTES * 2 // 3, INPUT_BYTES - 32)
            batches.append([(a, 0, rng.randbytes(64)), (b, 64, b''), (c, 32, rng.randbytes(32))])
            previous_batch_boundaries, last_batch_boundaries = last_batch_boundaries, [a, a + 64, b, c, c + 32]
        waves.append((read_seeds, batches, (wave + 1) in COMPACT_WAVES))
    descriptor = {'seed': SEED, 'read_bytes': READ_BYTES, 'block_bytes': BLOCK_BYTES,
                  'preload_sha256': [hashlib.sha256(block).hexdigest() for block in blocks],
                  'waves': [{'read_offset_seeds': read_seeds,
                             'batches': [edits_wire(batch) for batch in batches], 'compact': compact}
                            for read_seeds, batches, compact in waves]}
    return blocks, waves, digest(descriptor)


def read_offsets(read_seeds, length):
    offsets = []
    for index, (primary, secondary) in enumerate(read_seeds):
        if length < READ_BYTES:
            offsets.append(0)
        elif index % 2 == 0:
            offsets.append(primary % (length - READ_BYTES + 1))
        else:
            offsets.append(min(length - READ_BYTES, secondary % max(1, length)))
    return offsets


def message(pipe, timeout=30):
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
            version, batches = command
            timings = []
            for edits in batches:
                response, elapsed = timed(client.request, 'splice',
                                          expected_version=version, edits=edits_wire(edits))
                version += 1
                if response['version'] != version or response['length'] != INPUT_BYTES:
                    raise AssertionError(response)
                timings.append(elapsed)
            pipe.send((version, timings))


def compact_client(port, pipe):
    with Client(port) as client:
        while (command := message(pipe)) is not None:
            start = time.monotonic_ns()
            response = good(client.request('compact'))
            elapsed = (time.monotonic_ns() - start) / 1e6
            pipe.send((response, elapsed))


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
                response, elapsed = timed(client.request, 'read', handle=view['handle'],
                                          offset=offset, length=READ_BYTES)
                if base64.b64decode(response['data_b64']) != reference or \
                        response['generation'] != generation:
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
        for entry in (write_client, compact_client, read_client, read_client):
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
        if succeeded and exits != [0, 0, 0, 0]:
            raise AssertionError(f'client exit codes: {exits}')


@contextmanager
def time_limit(seconds):
    def expired(signum, frame):
        raise TimeoutError('mixed phase exceeded 120 seconds')
    previous = signal.signal(signal.SIGALRM, expired)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def percentile95(samples):
    return sorted(samples)[math.ceil(len(samples) * .95) - 1]


def candidate_payload(root, generation):
    from durable_byte_rope.store import HEADER
    total = 0
    for path in root.glob(f'{generation}-*.seg'):
        with path.open('rb') as file:
            end = path.stat().st_size
            while file.tell() < end:
                file.seek(4, 1)
                size = int.from_bytes(file.read(4), 'big')
                total += size
                file.seek(HEADER.size - 8 + size, 1)
    return total


def round_run(workspace, blocks, waves, phase):
    workspace.mkdir()
    print(f'round {phase}', flush=True)
    started = time.monotonic()
    with Service(workspace, gates={'compact_before': True, 'compact_after': True}) as service:
        port = service.ready()
        startup_seconds = time.monotonic() - started
        preload_start = time.monotonic()
        with Client(port) as control:
            current = b''
            version = generation = 0
            retained = {0: b''}

            def remember(new_version, new_bytes):
                retained[new_version] = new_bytes
                while len(retained) > 8:
                    del retained[min(retained)]

            for block in blocks:
                edits = [(len(current), 0, block)]
                response = good(splice(control, version, edits))
                version += 1
                current = oracle(current, edits)
                remember(version, current)
                if (response['version'], response['length']) != (version, len(current)):
                    raise AssertionError(response)
            preload_seconds = time.monotonic() - preload_start
            commits = []
            read_times = []
            compact_times = []
            publications = []
            events = []
            with clients(port) as (writer, compactor, *readers), time_limit(120):
                for wave, (read_seeds, batches, is_compact) in enumerate(waves):
                    wave_no = wave + 1
                    head_version = version
                    oldest_open = min(retained)
                    pin_versions = (head_version, oldest_open)
                    pin_references = (retained[head_version], retained[oldest_open])
                    for index, (reader, reference) in enumerate(
                            zip(readers, pin_references, strict=True)):
                        offsets = read_offsets(read_seeds[index], len(reference))
                        reader.send((pin_versions[index], generation, len(reference), offsets,
                                     [reference[offset:offset + READ_BYTES] for offset in offsets]))
                    for reader in readers:
                        if message(reader) != 'pinned':
                            raise AssertionError(f'pin barrier failed in wave {wave_no}')
                    if wave == 0:
                        start = time.monotonic()
                    for reader in readers:
                        reader.send('go')
                    if is_compact:
                        compactor.send(('compact',))
                        service.wait_gate('compact_before')
                        events.append((wave_no, 'copy_started', version, generation,
                                       oldest_open, head_version))
                    writer.send((version, batches))
                    for batch in batches:
                        current = oracle(current, batch)
                        version += 1
                        remember(version, current)
                    head, times = message(writer)
                    if head != version or len(times) != 4:
                        raise AssertionError(f'write result mismatch in wave {wave_no}')
                    commits.extend(times)
                    if is_compact:
                        witness = Client(port)
                        try:
                            observed = good(witness.request('status'))
                            if observed['version'] != version or observed['generation'] != generation:
                                raise AssertionError(
                                    f'edits not visible to another connection in wave {wave_no}: {observed}')
                            check_version(witness, version, current)
                        finally:
                            witness.socket.close()
                        events.append((wave_no, 'four_batches_visible_during_copy',
                                       version, generation, oldest_open, head_version))
                        service.release_gate('compact_before')
                        service.wait_gate('compact_after')
                        events.append((wave_no, 'published', version, generation + 1,
                                       oldest_open, head_version))
                        service.release_gate('compact_after')
                        published, compact_elapsed = message(compactor)
                        generation += 1
                        if published['generation'] != generation:
                            raise AssertionError(published)
                        if published['copied_bytes'] > COMPACT_BUDGET:
                            raise AssertionError(
                                f'compact candidate payload {published["copied_bytes"]} exceeds budget')
                        on_disk_candidate = candidate_payload(service.root, generation)
                        if on_disk_candidate != (published['copied_bytes']
                                                 - published['dropped_candidate_bytes']):
                            raise AssertionError(
                                f'candidate accounting mismatch: {published} vs disk {on_disk_candidate}')
                        if published['caught_up_bytes'] <= 0:
                            raise AssertionError(
                                f'expected caught-up bytes for four in-flight versions: {published}')
                        compact_times.append(compact_elapsed)
                        publications.append(published)
                    for reader in readers:
                        reader.send('go')
                    for reader in readers:
                        observed = message(reader)
                        if len(observed) != 8:
                            raise AssertionError(f'read sample count mismatch in wave {wave_no}')
                        read_times.extend(observed)
                    if is_compact:
                        status = good(control.request('status'))
                        if status['generation'] != generation or status['version'] != version:
                            raise AssertionError(status)
                        window_start = max(0, version - 7)
                        for retained_version in range(window_start, version + 1):
                            view = good(control.request('open_view', version=retained_version))
                            if view['generation'] != generation:
                                raise AssertionError(
                                    f'new handle generation after publish wave {wave_no}: {view}')
                            good(control.request('close_view', handle=view['handle']))
                        if oldest_open < window_start:
                            stale = control.request('open_view', version=oldest_open)
                            if stale.get('error') != 'version_unavailable':
                                raise AssertionError(
                                    f'evicted version still openable in wave {wave_no}: {stale}')
                mixed = time.monotonic() - start
            cleanup_start = time.monotonic()
            check_version(control, version, current)
            status = good(control.request('status'))
            if status['active_views'] != 0 or status['pending_segments'] != 0:
                raise AssertionError(status)
            if status['managed_bytes'] > DISK_BUDGET:
                raise AssertionError(f'managed bytes {status["managed_bytes"]} exceed disk budget')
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
        compact_wave_numbers = [event[0] for event in events if event[1] == 'copy_started']
        if compact_wave_numbers != list(COMPACT_WAVES):
            raise AssertionError(f'compaction event waves mismatch: {compact_wave_numbers}')
        for index in range(0, len(events), 3):
            wave_no, started_stage, started_version, started_gen, oldest_open, head_version = events[index]
            _, visible_stage, visible_version, visible_gen, visible_oldest, visible_head = events[index + 1]
            _, published_stage, published_version, published_gen, published_oldest, published_head = events[index + 2]
            if not (started_stage == 'copy_started' and visible_stage ==
                    'four_batches_visible_during_copy' and published_stage == 'published'):
                raise AssertionError(f'event ordering mismatch in wave {wave_no}')
            if not (started_version < visible_version == published_version and
                    started_gen == visible_gen and published_gen == started_gen + 1):
                raise AssertionError(f'event version/generation mismatch in wave {wave_no}: {events[index:index + 3]}')
            if not (oldest_open == visible_oldest == published_oldest and
                    head_version == visible_head == published_head and
                    oldest_open < head_version):
                raise AssertionError(f'pinned view version mismatch in wave {wave_no}: {events[index:index + 3]}')
            if visible_version - head_version != 4:
                raise AssertionError(f'four batches did not land inside copy window in wave {wave_no}')
        return {'phase': phase, 'pid': service.pid, 'transport': service.transport,
                'startup_seconds': startup_seconds, 'preload_seconds': preload_seconds,
                'mixed_seconds': mixed,
                'verification_and_service_shutdown_seconds': time.monotonic() - cleanup_start,
                'edit_batches': len(commits), 'range_reads': len(read_times),
                'compactions': len(publications), 'publications': publications,
                'event_order': events,
                'throughput_batches_per_second': len(commits) / mixed,
                'throughput_reads_per_second': len(read_times) / mixed,
                'commit_p95_ms': percentile95(commits), 'read_p95_ms': percentile95(read_times),
                'compact_p95_ms': percentile95(compact_times),
                'service_peak_rss_kib': rss, 'final_version': version, 'final_generation': generation,
                'service_stdout': service.out.read_text(), 'service_stderr': service.err.read_text(),
                'service_exit_status': service.status,
                'final_bytes_sha256': hashlib.sha256(current).hexdigest(),
                'result_sha256': digest({'version': version, 'generation': generation,
                                         'bytes': hashlib.sha256(current).hexdigest(),
                                         'edit_batches': len(commits), 'range_reads': len(read_times)})}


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
                               text=True, capture_output=True, timeout=180)
        print(tests.stdout, end='', flush=True)
        print(tests.stderr, end='', file=sys.stderr, flush=True)
        tests.check_returncode()
        test_seconds = time.monotonic() - test_started
        blocks, waves, input_hash = inputs()
        rounds = [round_run(temp / f'round-{i}', blocks, waves, 'warmup' if i == 0 else 'measured')
                  for i in range(4)]
    measured = rounds[1:]
    if len({row['result_sha256'] for row in rounds}) != 1:
        raise AssertionError('rounds disagreed on deterministic results')
    medians = {key: statistics.median(row[key] for row in measured) for key in
               ('throughput_batches_per_second', 'throughput_reads_per_second',
                'commit_p95_ms', 'read_p95_ms')}
    report = {'kind': 'systems-baseline-v1', 'command': command,
              'workload': {'records': 96, 'concurrency': 4, 'warmup': 1, 'repetitions': 3, 'seed': SEED,
                           'waves': WAVES, 'preload_bytes': INPUT_BYTES, 'preload_blocks': BLOCKS,
                           'block_bytes': BLOCK_BYTES, 'insert_bytes_per_batch': 96,
                           'read_bytes': READ_BYTES, 'reads': 384, 'compactions': 3,
                           'compact_waves': list(COMPACT_WAVES),
                           'compact_candidate_payload_budget': COMPACT_BUDGET,
                           'managed_byte_budget': DISK_BUDGET, 'input_sha256': input_hash},
              'checks': [{'name': name, 'passed': True} for name in (
                  'online binary splice and historical range reads',
                  'independent concurrent readers, durable writer and online compactor',
                  'four edit batches commit and are cross-connection visible while compaction copies',
                  'publication preserves every batch committed during the copy window',
                  'new handles read the latest eight versions in the new generation',
                  'handles opened before compaction keep their generation and exact bytes',
                  'retired data is reclaimed after the last referencing handle closes',
                  'candidate payload stays within the 24 MiB compaction budget',
                  'managed bytes stay within the 512 MiB budget',
                  'invalid input and resource rejection preserve authority',
                  'committed corruption fails closed',
                  'SIGKILL before and after edit and compaction publication',
                  'uncommitted and unpublished tails truncated on restart')],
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
