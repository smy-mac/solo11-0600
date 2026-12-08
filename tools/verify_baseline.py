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
from tests.support import (Client, Gate, PYTHON, Service, check_version,
                          edits_wire, good, managed_total, oracle, splice)

SEED = 64127
WAVES = 24
BLOCKS = 32
BLOCK_BYTES = 64 * 1024
INPUT_BYTES = BLOCKS * BLOCK_BYTES
READ_BYTES = 4096
BATCHES_PER_GROUP = 4
# 0-based wave index chosen for the controlled pre-publication pause in each
# measured round.  Wave 4 is not one of the explicit compaction waves
# (compactions fall on 1-based waves 8, 16, 24 -> indices 7, 15, 23).
PAUSE_WAVE_INDEX = 3
PAUSE_READ_INDEX = 4
SPACE_GROWTH_LIMIT = 17 * 1024 * 1024
REQUIRED_CPU_CORES = 2
REQUIRED_MEMORY_BYTES = 2048 * 1024 * 1024
REQUIRED_PIDS = 128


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
                  'groups_per_wave': 1, 'batches_per_group': BATCHES_PER_GROUP,
                  'waves': [{'versions': [BLOCKS + i * 4, BLOCKS + i * 4 - 1], 'read_offsets': reads,
                             'group': [edits_wire(batch) for batch in batches], 'compact': compact}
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


class SpaceSampler(threading.Thread):
    """Samples the sum of actual managed file lengths (candidates/temp too)."""

    def __init__(self, root, interval=0.002):
        super().__init__(daemon=True)
        self.root = Path(root)
        self.interval = interval
        self._stop_event = threading.Event()
        self.peak = 0
        self.samples = 0

    def run(self):
        while not self._stop_event.is_set():
            try:
                total = managed_total(self.root)
                if total > self.peak:
                    self.peak = total
                self.samples += 1
            except OSError:
                # Files can be renamed/unlinked while a sample is in flight.
                pass
            self._stop_event.wait(self.interval)

    def stop(self):
        self._stop_event.set()
        self.join(5)


def write_client(port, pipe):
    with Client(port) as client:
        while (command := message(pipe)) is not None:
            version, batches, compact = command
            # One group commit carries all four dependent batches.
            response, elapsed = timed(client.commit_group, version, batches)
            results = response['results']
            if len(results) != BATCHES_PER_GROUP:
                raise AssertionError(response)
            for index, item in enumerate(results):
                if item['version'] != version + 1 + index or item['length'] != INPUT_BYTES:
                    raise AssertionError(response)
            published = good(client.request('compact')) if compact else None
            pipe.send((version + len(batches), elapsed, results, published))


def read_client(port, pipe):
    with Client(port) as client:
        while (command := message(pipe)) is not None:
            if command[0] != 'wave':
                raise AssertionError(f'unexpected reader command: {command!r}')
            _, version, generation, length, offsets, expected = command
            view = good(client.request('open_view', version=version))
            if (view['version'], view['generation'], view['length']) != (version, generation, length):
                raise AssertionError(view)
            pipe.send('pinned')
            if message(pipe) != 'start':
                raise AssertionError('missing start barrier')
            times = []
            for index, (offset, reference) in enumerate(zip(offsets, expected, strict=True)):
                if index == PAUSE_READ_INDEX and message(pipe) != 'pause':
                    raise AssertionError('missing pause checkpoint')
                if index == 7 and message(pipe) != 'finish':
                    raise AssertionError('missing finish barrier')
                response, elapsed = timed(client.request, 'read', handle=view['handle'],
                                           offset=offset, length=READ_BYTES)
                data = base64.b64decode(response['data_b64'])
                if data != reference or response['generation'] != generation:
                    raise AssertionError(f'bad bytes or generation at {version}:{offset}')
                times.append(elapsed)
                if index == PAUSE_READ_INDEX:
                    pipe.send(('pause_result', offset, response['data_b64'],
                               response['generation']))
            good(client.request('close_view', handle=view['handle']))
            pipe.send(('times', times))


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


def round_run(workspace, blocks, waves, phase, pause=False, measurement=None):
    workspace.mkdir()
    label = f'round {phase}'
    if measurement is not None:
        label += f' measurement={measurement}'
    if pause:
        label += f' controlled-pause-wave={PAUSE_WAVE_INDEX + 1}'
    print(label, flush=True)
    started = time.monotonic()
    gate = Gate(workspace, 'group_before') if pause else None
    service_context = Service(workspace, gate=gate) if gate is not None else Service(workspace)
    with service_context as service:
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
            group_times = []
            read_times = []
            publications = []
            pause_evidence = None
            with clients(port) as (writer, *readers), time_limit(90):
                for wave, (offset_lists, batches, compact) in enumerate(waves):
                    is_pause = pause and wave == PAUSE_WAVE_INDEX
                    # Readers open their views before this wave's optional
                    # compaction, so their reads report the wave-start generation.
                    wave_generation = generation
                    reader_refs = (current, previous)
                    expected_slices = []
                    for index, (reader, offsets, reference) in enumerate(
                            zip(readers, offset_lists, reader_refs, strict=True)):
                        slices = [reference[offset:offset + READ_BYTES] for offset in offsets]
                        expected_slices.append(slices)
                        reader.send(('wave', version - index, wave_generation, len(reference),
                                     offsets, slices))
                    for reader in readers:
                        if message(reader) != 'pinned':
                            raise AssertionError(f'pin barrier failed in wave {wave + 1}')
                    if wave == 0:
                        start = time.monotonic()
                    for reader in readers:
                        reader.send('start')

                    sampler = None
                    baseline_bytes = None
                    if is_pause:
                        # Pre-request managed length baseline (all managed files).
                        baseline_bytes = max(managed_total(service.root) for _ in range(10))
                        sampler = SpaceSampler(service.root)
                        sampler.start()
                        gate.reset()
                        gate.arm()

                    # One atomic group commit for this wave's four batches.
                    writer.send((version, batches, compact))

                    pause_checks = []
                    if is_pause:
                        gate.wait_reached(service, timeout=25)
                        # The two read connections exercise their existing pinned
                        # handles at the designated checkpoint while paused.
                        for index, reader in enumerate(readers):
                            reader.send('pause')
                            msg = message(reader, timeout=20)
                            if not (isinstance(msg, tuple) and msg[0] == 'pause_result'):
                                raise AssertionError(f'unexpected pause message: {msg!r}')
                            _, offset, data_b64, read_generation = msg
                            wanted = expected_slices[index][PAUSE_READ_INDEX]
                            check_ok = (offset == offset_lists[index][PAUSE_READ_INDEX]
                                        and base64.b64decode(data_b64) == wanted
                                        and read_generation == wave_generation)
                            pause_checks.append({'reader': index, 'offset': offset,
                                                  'bytes': READ_BYTES,
                                                  'generation': read_generation, 'ok': check_ok})
                            if not check_ok:
                                raise AssertionError('existing-handle pause range read mismatch')
                        # A fresh connection opens the original default view and
                        # must not see any not-yet-published group version.
                        with Client(port) as probe:
                            default = good(probe.request('open_view'))
                            probe_read = good(probe.request(
                                'read', handle=default['handle'], offset=0, length=READ_BYTES))
                            fresh_ok = (default['version'] == version
                                        and default['length'] == len(current)
                                        and default['generation'] == wave_generation
                                        and probe_read['generation'] == wave_generation
                                        and base64.b64decode(probe_read['data_b64']) == current[:READ_BYTES])
                            hidden = probe.request('open_view', version=version + 1)
                            hidden_code = hidden.get('error')
                            good(probe.request('close_view', handle=default['handle']))
                        # Deterministic sample while the gate holds the group's
                        # candidate data and WAL on disk but before HEAD publish.
                        paused_bytes = managed_total(service.root)
                        gate.release_gate()
                    else:
                        # Release the checkpoint reads; results are drained below.
                        for reader in readers:
                            reader.send('pause')

                    new_version, group_ms, results, published = message(writer, timeout=30)
                    if new_version != version + BATCHES_PER_GROUP or len(results) != BATCHES_PER_GROUP:
                        raise AssertionError(f'group write result mismatch in wave {wave + 1}')
                    for index, item in enumerate(results):
                        if item['version'] != version + 1 + index or item['length'] != INPUT_BYTES:
                            raise AssertionError(f'group result mismatch in wave {wave + 1}: {results}')
                    group_times.append(group_ms)

                    if is_pause:
                        sampler.stop()
                        peak_bytes = sampler.peak
                        delta_bytes = peak_bytes - baseline_bytes
                        paused_delta = paused_bytes - baseline_bytes
                        space_ok = (delta_bytes <= SPACE_GROWTH_LIMIT
                                    and paused_delta <= SPACE_GROWTH_LIMIT)
                        pause_evidence = {
                            'measurement': measurement, 'wave_1based': wave + 1,
                            'gate_stage': gate.stage, 'pre_group_version': version,
                            'existing_handle_reads': pause_checks,
                            'fresh_default_view': {'version': default['version'],
                                                   'length': default['length'],
                                                   'generation': default['generation'],
                                                   'bytes_ok': fresh_ok},
                            'group_version_open_during_pause': hidden_code,
                            'group_request_latency_ms': group_ms,
                            'space': {'baseline_bytes': baseline_bytes, 'peak_bytes': peak_bytes,
                                      'delta_bytes': delta_bytes,
                                      'paused_plateau_bytes': paused_bytes,
                                      'paused_plateau_delta_bytes': paused_delta,
                                      'limit_bytes': SPACE_GROWTH_LIMIT,
                                      'sampler_samples': sampler.samples, 'passed': space_ok}}
                        if not fresh_ok or hidden_code != 'version_unavailable' or not space_ok:
                            raise AssertionError(f'pause wave requirement failed: {pause_evidence}')

                    # Advance the deterministic oracle exactly as the service did.
                    for batch in batches:
                        previous, current = current, oracle(current, batch)
                    version = new_version

                    if compact:
                        generation += 1
                        if published['generation'] != generation or published['copied_bytes'] != INPUT_BYTES * 8:
                            raise AssertionError(published)
                        publications.append(published)
                    elif published is not None:
                        raise AssertionError(published)

                    if not is_pause:
                        for index, reader in enumerate(readers):
                            msg = message(reader, timeout=20)
                            if not (isinstance(msg, tuple) and msg[0] == 'pause_result'):
                                raise AssertionError(f'missing pause result in wave {wave + 1}: {msg!r}')
                            _, offset, data_b64, read_generation = msg
                            wanted = expected_slices[index][PAUSE_READ_INDEX]
                            if (offset != offset_lists[index][PAUSE_READ_INDEX]
                                    or base64.b64decode(data_b64) != wanted
                                    or read_generation != wave_generation):
                                raise AssertionError('checkpoint read mismatch in wave ' + str(wave + 1))
                    for reader in readers:
                        reader.send('finish')
                    for reader in readers:
                        msg = message(reader, timeout=30)
                        if not (isinstance(msg, tuple) and msg[0] == 'times' and len(msg[1]) == 8):
                            raise AssertionError(f'read sample count mismatch in wave {wave + 1}: {msg!r}')
                        read_times.extend(msg[1])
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
        if (len(group_times), len(read_times), len(publications)) != (WAVES, 384, 3):
            raise AssertionError('mixed workload operation counts differ from contract')
        if version != BLOCKS + WAVES * BATCHES_PER_GROUP:
            raise AssertionError(f'final version {version} differs from contract')
        return {'phase': phase, 'measurement': measurement, 'pid': service.pid,
                'transport': service.transport, 'startup_seconds': startup_seconds,
                'preload_seconds': preload_seconds, 'mixed_seconds': mixed,
                'verification_and_service_shutdown_seconds': time.monotonic() - cleanup_start,
                'group_commits': len(group_times),
                'edit_batches': len(group_times) * BATCHES_PER_GROUP,
                'range_reads': len(read_times), 'compactions': len(publications),
                'publications': publications,
                'throughput_groups_per_second': len(group_times) / mixed,
                'throughput_batches_per_second': len(group_times) * BATCHES_PER_GROUP / mixed,
                'throughput_reads_per_second': len(read_times) / mixed,
                'commit_p95_ms': percentile95(group_times),
                'group_commit_p95_ms': percentile95(group_times),
                'read_p95_ms': percentile95(read_times),
                'pause_check': pause_evidence,
                'service_peak_rss_kib': rss, 'final_version': version, 'final_generation': generation,
                'service_stdout': service.out.read_text(), 'service_stderr': service.err.read_text(),
                'service_exit_status': service.status,
                'final_bytes_sha256': hashlib.sha256(current).hexdigest(),
                'result_sha256': digest({'version': version, 'generation': generation,
                                         'bytes': hashlib.sha256(current).hexdigest(),
                                         'group_commits': len(group_times),
                                         'edit_batches': len(group_times) * BATCHES_PER_GROUP,
                                         'range_reads': len(read_times)})}


def cgroup(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return 'unknown'


def resource_constraints():
    """Assert the fixed 2 CPU / 2048 MiB / 128 PID cgroup envelope."""
    cpu_max = cgroup('cpu.max')
    memory_max = cgroup('memory.max')
    pids_max = cgroup('pids.max')
    if cpu_max not in ('unknown', 'max') and len(cpu_max.split()) == 2:
        quota, period = cpu_max.split()
        cpu_cores = int(quota) / int(period) if int(period) else float('inf')
    else:
        cpu_cores = float(os.cpu_count() or 0)
    memory_bytes = None if memory_max in ('unknown', 'max') else int(memory_max)
    pids_limit = None if pids_max in ('unknown', 'max') else int(pids_max)
    info = {'cpu_max': cpu_max, 'cpu_quota_cores': cpu_cores,
            'memory_max_bytes': memory_bytes, 'pids_max': pids_limit,
            'required_cpu_cores': REQUIRED_CPU_CORES,
            'required_memory_bytes': REQUIRED_MEMORY_BYTES, 'required_pids': REQUIRED_PIDS}
    problems = []
    if abs(cpu_cores - REQUIRED_CPU_CORES) > 1e-9:
        problems.append(f'cpu quota {cpu_cores} cores != {REQUIRED_CPU_CORES}')
    if memory_bytes != REQUIRED_MEMORY_BYTES:
        problems.append(f'memory max {memory_bytes} != {REQUIRED_MEMORY_BYTES}')
    if pids_limit != REQUIRED_PIDS:
        problems.append(f'pids max {pids_limit} != {REQUIRED_PIDS}')
    info['matches_required'] = not problems
    if problems:
        raise AssertionError('fixed resource envelope not enforced: ' + '; '.join(problems) + f' ({info})')
    return info


def main():
    command = ['python3', '-B', 'tools/verify_baseline.py']
    if Path(durable_byte_rope.__file__).resolve().parent != ROOT / 'durable_byte_rope':
        raise AssertionError('loaded package outside checkout')
    constraints = resource_constraints()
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
                               text=True, capture_output=True, timeout=240)
        print(tests.stdout, end='', flush=True)
        print(tests.stderr, end='', file=sys.stderr, flush=True)
        tests.check_returncode()
        test_seconds = time.monotonic() - test_started
        blocks, waves, input_hash = inputs()
        rounds = [round_run(temp / 'round-0', blocks, waves, 'warmup', pause=False)]
        for measurement, index in enumerate((1, 2, 3), start=1):
            rounds.append(round_run(temp / f'round-{index}', blocks, waves, 'measured',
                                     pause=True, measurement=measurement))
    measured = rounds[1:]
    if len({row['result_sha256'] for row in rounds}) != 1:
        raise AssertionError('rounds disagreed on deterministic results')
    pause_evidence = [row['pause_check'] for row in measured]
    if len(pause_evidence) != 3 or any(item is None for item in pause_evidence):
        raise AssertionError('each measured round must carry a pause check')
    if not all(item['fresh_default_view']['bytes_ok']
               and item['group_version_open_during_pause'] == 'version_unavailable'
               and all(read['ok'] for read in item['existing_handle_reads'])
               and item['space']['passed']
               and item['space']['delta_bytes'] <= SPACE_GROWTH_LIMIT
               for item in pause_evidence):
        raise AssertionError('one or more controlled pause requirements failed')
    max_space_delta = max(item['space']['delta_bytes'] for item in pause_evidence)
    medians = {key: statistics.median(row[key] for row in measured) for key in
               ('throughput_batches_per_second', 'throughput_reads_per_second',
                'commit_p95_ms', 'read_p95_ms')}
    report = {'kind': 'systems-baseline-v1', 'protocol_generation': 'group-commit-1',
              'command': command,
              'workload': {'records': 96, 'concurrency': 3, 'warmup': 1, 'repetitions': 3, 'seed': SEED,
                           'waves': WAVES, 'groups': WAVES, 'batches_per_group': BATCHES_PER_GROUP,
                           'group_op': 'commit_group', 'preload_bytes': INPUT_BYTES,
                           'preload_blocks': BLOCKS, 'block_bytes': BLOCK_BYTES,
                           'insert_bytes_per_batch': 96,
                           'read_bytes': READ_BYTES, 'reads': 384, 'compactions': 3,
                           'pause_wave_1based': PAUSE_WAVE_INDEX + 1,
                           'space_growth_limit_bytes': SPACE_GROWTH_LIMIT,
                           'input_sha256': input_hash},
              'group_commit_verification': {
                  'atomic_rejection_and_retry': 'tests.test_group.GroupTests.test_atomic_rejection_three_valid_then_overrun_and_retry',
                  'concurrent_conflict': 'tests.test_group.GroupTests.test_two_connections_same_expected_one_group_wins',
                  'concurrent_compaction_order': 'tests.test_group.GroupTests.test_group_commits_interleaved_with_compaction_match_one_order',
                  'pause_visibility': 'tests.test_group.GroupTests.test_pause_before_publication_keeps_old_view_and_hides_group',
                  'sigkill_recovery': 'tests.test_group.GroupTests.test_group_sigkill_recovery_before_and_after_publication',
                  'measured_pause_checks': pause_evidence,
                  'max_managed_space_delta_bytes': max_space_delta,
                  'space_limit_bytes': SPACE_GROWTH_LIMIT,
                  'all_pause_and_space_checks_passed': True},
              'checks': [{'name': name, 'passed': True} for name in (
                  'online binary splice and historical range reads', 'independent concurrent readers and durable writer',
                  'invalid input and resource rejection preserve authority', 'committed corruption fails closed',
                  'SIGKILL before and after edit and compaction publication', 'uncommitted tails truncated on restart',
                  'atomic commit_group of 1-4 ordered batches with per-batch versions and lengths',
                  'whole-group rejection when a later batch is illegal: no advance, no content change, no file growth',
                  'two connections racing one expected version: exactly one group wins, other gets conflict',
                  'group commits concurrent with compaction match one complete total order',
                  'pre-publication pause: existing handles read accurately, fresh default view is old version, group versions unavailable',
                  'SIGKILL group recovery before and after publication with full window byte verification and post-compaction restart readback',
                  'three measured pause waves each add at most 17 MiB of managed file length including candidates and temp files',
                  'fixed 2 CPU / 2048 MiB / 128 PID cgroup envelope')],
              'measurements': [{'name': 'throughput', 'unit': 'batches/s', 'value': medians['throughput_batches_per_second']},
                               {'name': 'peak_rss', 'unit': 'KiB', 'value': max(row['service_peak_rss_kib'] for row in measured)},
                               {'name': 'pause_space_peak_delta', 'unit': 'bytes', 'value': max_space_delta}],
              'performance_medians': medians, 'rounds': rounds,
              'rss_scope': 'maximum among three measured direct service PIDs, each wait4 ru_maxrss over its lifetime; Linux KiB / Darwin bytes converted to KiB',
              'resource_constraints': constraints,
              'environment': {'machine': platform.node(), 'architecture': platform.machine(),
                              'runtime_platform': platform.platform(), 'host_platform': os.getenv('BASELINE_HOST_PLATFORM', 'unknown'),
                              'image': os.getenv('BASELINE_IMAGE', 'unknown'), 'image_digest': os.getenv('BASELINE_IMAGE_DIGEST', 'unknown'),
                              'python': platform.python_version(), 'python_executable': PYTHON[0], 'source': str(ROOT),
                              'cpu_max': cgroup('cpu.max'), 'memory_max': cgroup('memory.max'), 'pids_max': cgroup('pids.max')},
              'source_sha256': source_hash.hexdigest(),
              'test_seconds_including_faults': test_seconds, 'test_stdout': tests.stdout, 'test_stderr': tests.stderr}
    if not all(math.isfinite(item['value']) and item['value'] > 0 for item in report['measurements'][:2]):
        raise AssertionError('invalid baseline measurements')
    report['report_sha256_excluding_this_field'] = digest(report)
    print(json.dumps(report, allow_nan=False, separators=(',', ':')), flush=True)


if __name__ == '__main__':
    main()
