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
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import durable_byte_rope
from tests.support import (Client, PYTHON, Service, check_version, edits_wire,
                          good, oracle, splice)
from durable_byte_rope.store import DISK, FILES

SEED = 64127
WAVES = 24
BLOCKS = 32
BLOCK_BYTES = 64 * 1024
INPUT_BYTES = BLOCKS * BLOCK_BYTES
READ_BYTES = 4096
CATCHUP_ENABLE_VERSION = 32
CATCHUP_LIMIT = 96
MANAGED_BYTES_LIMIT = DISK
MANAGED_FILES_LIMIT = FILES
APPEND_LIMIT = 352 * 1024 * 1024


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


def catchup_writer(port, pipe):
    """Writer used by the catch-up round: only splices; the coordinator runs compactions."""
    with Client(port) as client:
        while (command := message(pipe)) is not None:
            version, batches = command
            timings = []
            for edits in batches:
                response, elapsed = timed(client.request, 'splice', expected_version=version,
                                          edits=edits_wire(edits))
                version += 1
                if response['version'] != version or response['length'] != INPUT_BYTES:
                    raise AssertionError(response)
                timings.append(elapsed)
            pipe.send((version, timings))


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


def journal_apply(data, batch):
    for edit in batch['edits']:
        insert = base64.b64decode(edit['insert_b64'])
        data = (data[:edit['offset']] + insert +
                data[edit['offset'] + edit['delete_length']:])
    return data


def catchup_client(port, pipe, events):
    """Independent catch-up connection; pulls never advance the durable progress."""
    with Client(port) as client:
        while (command := message(pipe)) is not None:
            action = command[0]
            if action == 'enable':
                response = client.request('catchup_enable', version=command[1])
                if not response.get('ok'):
                    raise AssertionError(response)
                pipe.send(response)
            elif action == 'snapshot':
                start = time.monotonic_ns()
                response = good(client.request('catchup_pull'))
                finish = time.monotonic_ns()
                events.append(('catchup_pull', command[1], start, finish, response['version']))
                if response['version'] != 33:
                    raise AssertionError(f'first catch-up batch was {response["version"]}, not 33')
                pipe.send(response)
            else:
                raise AssertionError(f'unknown catch-up command {action}')


def paused_read_client(port, pipe, events):
    """One of the existing read connections performs a 4 KiB read during the pause."""
    with Client(port) as client:
        while (command := message(pipe)) is not None:
            version, generation, offset, expected, wave = command
            view = good(client.request('open_view', version=version))
            if (view['version'], view['generation']) != (version, generation):
                raise AssertionError(view)
            start = time.monotonic_ns()
            response = good(client.request('read', handle=view['handle'],
                                           offset=offset, length=READ_BYTES))
            finish = time.monotonic_ns()
            events.append(('view_read', wave, start, finish, version))
            if base64.b64decode(response['data_b64']) != expected:
                raise AssertionError(f'paused read returned wrong bytes in wave {wave}')
            good(client.request('close_view', handle=view['handle']))
            pipe.send(response['generation'])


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
def catchup_clients(port):
    processes = []
    context = mp.get_context('spawn')
    succeeded = False
    try:
        for entry in (catchup_writer, read_client, read_client):
            parent, child = context.Pipe()
            process = context.Process(target=entry, args=(port, child))
            process.start()
            child.close()
            processes.append((process, parent))
            print(f'catch-up workload client PID {process.pid} role={entry.__name__}', flush=True)
        yield [pipe for _, pipe in processes]
        for _, pipe in processes:
            pipe.send(None)
        succeeded = True
    finally:
        for process, pipe in processes:
            pipe.close()
            process.join(2 if succeeded else 0)
            if process.is_alive():
                process.kill()
                process.join(3)
            print(f'catch-up workload client PID {process.pid} exit={process.exitcode}', flush=True)
        if succeeded and [process.exitcode for process, _ in processes] != [0, 0, 0]:
            raise AssertionError('catch-up workload client exit codes')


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


def space_snapshot(root):
    total = 0
    count = 0
    for path in Path(root).iterdir():
        if path.name == 'LOCK':
            continue
        if not path.is_file():
            continue
        total += path.stat().st_size
        count += 1
    return total, count


class SpaceMonitor:
    """Samples actual managed file lengths and counts, including temporary writes."""

    def __init__(self, root, bytes_limit, files_limit):
        self.root = root
        self.bytes_limit = bytes_limit
        self.files_limit = files_limit
        self.peak_bytes = 0
        self.peak_files = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self.violations = []

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *args):
        self._stop.set()
        self._thread.join(5)
        self.sample()

    def _run(self):
        while not self._stop.wait(0.02):
            self.sample()

    def sample(self):
        try:
            total, count = space_snapshot(self.root)
        except FileNotFoundError:
            return
        self.peak_bytes = max(self.peak_bytes, total)
        self.peak_files = max(self.peak_files, count)
        if total > self.bytes_limit or count > self.files_limit:
            self.violations.append((total, count))


def catchup_round_run(workspace, blocks, waves, phase):
    workspace.mkdir()
    print(f'catch-up round {phase}', flush=True)
    # the single long-lived service pauses only the three workload compaction publications
    with Service(workspace, pause=True, pause_stages=('compact_before',),
                 pause_limit=3) as service, SpaceMonitor(
            service.root, MANAGED_BYTES_LIMIT, MANAGED_FILES_LIMIT) as monitor:
        port = service.ready()
        control = Client(port)
        current = previous = b''
        version = generation = 0
        for block in blocks:
            edits = [(len(current), 0, block)]
            good(splice(control, version, edits))
            version += 1
            previous, current = current, oracle(current, edits)
        assert version == CATCHUP_ENABLE_VERSION
        stale = control.request('catchup_enable', version=version - 1)
        if stale.get('error') != 'conflict':
            raise AssertionError(stale)
        enable = good(control.request('catchup_enable', version=version))
        if enable['version'] != version:
            raise AssertionError(enable)
        if good(control.request('catchup_enable', version=version)) != enable:
            raise AssertionError('re-enable reset catch-up progress')
        replica = current
        events = mp.Manager().list()
        ctx = mp.get_context('spawn')
        catchup_parent, catchup_child = ctx.Pipe()
        paused_parent, paused_child = ctx.Pipe()
        catchup_proc = ctx.Process(target=catchup_client, args=(port, catchup_child, events))
        paused_proc = ctx.Process(target=paused_read_client, args=(port, paused_child, events))
        catchup_proc.start()
        paused_proc.start()
        catchup_child.close()
        paused_child.close()
        print(f'catch-up client PID {catchup_proc.pid}, paused-reader PID {paused_proc.pid}', flush=True)
        pause_count = 0
        try:
            empty = good(control.request('catchup_pull'))
            if empty != {'ok': True, 'pending': False, 'version': version}:
                raise AssertionError(empty)
            with catchup_clients(port) as (writer, *readers), time_limit(150):
                for wave, (offset_lists, batches, compact_flag) in enumerate(waves):
                    for index, (reader, offsets, ref) in enumerate(
                            zip(readers, offset_lists, (current, previous), strict=True)):
                        reader.send((version - index, generation, len(ref), offsets,
                                     [ref[off:off + READ_BYTES] for off in offsets]))
                    for reader in readers:
                        if message(reader) != 'pinned':
                            raise AssertionError(f'pin barrier failed in wave {wave + 1}')
                    for reader in readers:
                        reader.send('go')
                    # the splice-only worker commits this wave's four edit batches
                    writer.send((version, batches))
                    for batch in batches:
                        previous, current = current, oracle(current, batch)
                    version += len(batches)
                    head, times = message(writer)
                    if head != version:
                        raise AssertionError(f'write result mismatch in wave {wave + 1}')
                    if compact_flag:
                        # the coordinator drives the compaction so its controlled pause is
                        # observable while the wave's readers stay pinned to the old generation
                        compactor = Client(port)
                        compact_thread = threading.Thread(
                            target=lambda: compactor.request('compact'), daemon=True)
                        compact_thread.start()
                        service.wait_paused()
                        pause_started = time.monotonic_ns()
                        paused_generation = generation
                        offset = offset_lists[0][0]
                        expected = current[offset:offset + READ_BYTES]
                        paused_parent.send((version, paused_generation, offset, expected, wave))
                        catchup_parent.send(('snapshot', wave))
                        batch33 = message(catchup_parent)
                        read_generation = message(paused_parent)
                        pause_finished = time.monotonic_ns()
                        if read_generation != paused_generation:
                            raise AssertionError('paused read crossed the compaction generation')
                        if batch33['version'] != 33:
                            raise AssertionError(batch33)
                        window = [item for item in events if item[1] == wave]
                        kinds = sorted(item[0] for item in window)
                        if kinds != ['catchup_pull', 'view_read']:
                            raise AssertionError(f'pause event set wrong: {window}')
                        # both full request/response exchanges must complete inside the
                        # pause window, before publication is allowed to resume
                        for item in window:
                            if item[2] < pause_started or item[3] > pause_finished:
                                raise AssertionError(f'response escaped the pause window: {item}')
                        pause_count += 1
                        service.resume_barrier()
                        compact_thread.join(15)
                        if compact_thread.is_alive():
                            raise AssertionError('compaction did not return after resume')
                        compactor.socket.close()
                        generation += 1
                        if good(control.request('status'))['generation'] != generation:
                            raise AssertionError('generation did not advance after resumed compaction')
                    for reader in readers:
                        reader.send('go')
                        observed = message(reader)
                        if len(observed) != 8:
                            raise AssertionError(f'read sample count mismatch in wave {wave + 1}')
            if pause_count != 3:
                raise AssertionError(f'expected three controlled pauses, saw {pause_count}')
        finally:
            catchup_parent.send(None)
            paused_parent.send(None)
            for proc in (catchup_proc, paused_proc):
                proc.join(5)
                if proc.is_alive():
                    proc.kill()
                    proc.join(3)
            print(f'catch-up client exit={catchup_proc.exitcode}, '
                  f'paused-reader exit={paused_proc.exitcode}', flush=True)
            if (catchup_proc.exitcode, paused_proc.exitcode) != (0, 0):
                raise AssertionError('catch-up helper processes failed')
        status = good(control.request('status'))
        if (status['version'], status['catchup_pending_batches']) != (128, CATCHUP_LIMIT):
            raise AssertionError(status)
        rejected_edits = [(0, 0, b'backlog-blocked')]
        blocked = splice(control, 128, rejected_edits)
        if blocked.get('error') != 'backlog':
            raise AssertionError(blocked)
        after = good(control.request('status'))
        if (after['version'], after['length'], after['catchup_pending_batches']) != (
                128, status['length'], CATCHUP_LIMIT):
            raise AssertionError('backlog rejection mutated the object')
        with Client(port) as puller:
            first = good(puller.request('catchup_pull'))
        if first['version'] != 33:
            raise AssertionError(first)
        replica = journal_apply(replica, first)
        ack33 = good(control.request('catchup_ack', version=33))
        if ack33['version'] != 33:
            raise AssertionError(ack33)
        committed = good(splice(control, 128, rejected_edits))
        if committed['version'] != 129:
            raise AssertionError(committed)
        dup = good(control.request('catchup_ack', version=33))
        if dup['version'] != ack33['version']:
            raise AssertionError(dup)
        if control.request('catchup_ack', version=35)['error'] != 'conflict':
            raise AssertionError('gap ack was accepted')
        if control.request('catchup_ack', version=999)['error'] != 'conflict':
            raise AssertionError('future ack was accepted')
        # version 33 is already confirmed; replay the remaining retained batches 34..129
        for expected_version in range(34, 130):
            batch = good(control.request('catchup_pull'))
            if not batch['pending'] or batch['version'] != expected_version:
                raise AssertionError((expected_version, batch))
            replica = journal_apply(replica, batch)
            good(control.request('catchup_ack', version=expected_version))
        empty = good(control.request('catchup_pull'))
        if empty['pending'] or empty['version'] != 129:
            raise AssertionError(empty)
        check_version(control, 129, replica)
        journal_path = service.root / 'SUB.cj'
        if not journal_path.exists():
            raise AssertionError('journal missing before release compaction')
        released = good(control.request('compact'))
        if journal_path.exists():
            raise AssertionError('compaction failed to release caught-up journal')
        managed_bytes, managed_files = space_snapshot(service.root)
        if monitor.violations:
            raise AssertionError(f'managed budget exceeded during the round: {monitor.violations[:3]}')
        if managed_bytes > APPEND_LIMIT:
            raise AssertionError('append budget accounting drifted')
        control.socket.close()
        if service.stop() != -signal.SIGTERM:
            raise AssertionError('unexpected service exit')
        return {'phase': phase, 'pid': service.pid, 'transport': service.transport,
                'final_version': 129, 'pause_count': pause_count,
                'pause_events': [tuple(item) for item in events],
                'release_compaction': released,
                'managed_bytes': managed_bytes, 'managed_files': managed_files,
                'peak_managed_bytes': monitor.peak_bytes,
                'peak_managed_files': monitor.peak_files,
                'replica_sha256': hashlib.sha256(replica).hexdigest(),
                'service_exit_status': service.status}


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
        catchup_rounds = [catchup_round_run(temp / f'catchup-{i}', blocks, waves,
                                            'warmup' if i == 0 else 'measured') for i in range(4)]
    measured = rounds[1:]
    if len({row['result_sha256'] for row in rounds}) != 1:
        raise AssertionError('rounds disagreed on deterministic results')
    catchup_measured = catchup_rounds[1:]
    if len({row['replica_sha256'] for row in catchup_rounds}) != 1:
        raise AssertionError('catch-up rounds disagreed on replica bytes')
    if any(row['pause_count'] != 3 for row in catchup_rounds):
        raise AssertionError('a catch-up round missed a controlled pause')
    if any(row['peak_managed_bytes'] > MANAGED_BYTES_LIMIT
           or row['peak_managed_files'] > MANAGED_FILES_LIMIT for row in catchup_rounds):
        raise AssertionError('catch-up retention exceeded the managed budget')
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
                  'durable catch-up enable/pull/ack with idempotent progress',
                  '96-batch backlog rejection and same-version retry',
                  'compaction pause serves pull and view read before publication resumes',
                  'offline replay from version 32 reproduces the primary bytes',
                  'SIGKILL around edit, ack and compaction preserves replay and progress',
                  'catch-up retention stays inside the 512 MiB / 2048 file budget')],
              'measurements': [{'name': 'throughput', 'unit': 'batches/s', 'value': medians['throughput_batches_per_second']},
                               {'name': 'peak_rss', 'unit': 'KiB', 'value': max(row['service_peak_rss_kib'] for row in measured)}],
              'performance_medians': medians, 'rounds': rounds,
              'catchup_rounds': catchup_rounds,
              'catchup_summary': {
                  'repetitions_passed': len(catchup_measured),
                  'pause_events_per_round': [len(row['pause_events']) for row in catchup_rounds],
                  'max_managed_bytes': max(row['peak_managed_bytes'] for row in catchup_rounds),
                  'max_managed_files': max(row['peak_managed_files'] for row in catchup_rounds),
                  'managed_bytes_limit': MANAGED_BYTES_LIMIT,
                  'managed_files_limit': MANAGED_FILES_LIMIT,
                  'append_limit': APPEND_LIMIT,
                  'replica_sha256': catchup_rounds[0]['replica_sha256']},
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
