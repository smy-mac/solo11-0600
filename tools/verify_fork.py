"""Offline fork (working-copy) acceptance and measurement driver.

Reproduces the seed-64127 mixed workload of tools/verify_baseline.py and the
full fork acceptance from the task specification:

* round-7 end at source version 60, fork expected_version=60 into a fresh
  target while the request is controlled-paused after snapshot selection and
  before the target becomes visible;
* rounds 8-9 (eight ordinary batches plus the round-8 compaction and the two
  readers' planned 4 KiB reads) are confirmed before release; source reaches
  v68 and v60 leaves the opening window;
* the released copy still reads exactly versions 53..60 on first target start;
* one warmup and three measured runs in independent directories with one
  source edit connection, two reader connections and one fork connection;
  the target + fork temp files peak at <= 20 MiB by actual file length;
* the full functional continuation (remaining waves, divergent edits and
  compactions on source and target, restarts, source-directory-inaccessible
  target restart) runs once;
* SIGKILL replays at the pre-commit and post-commit boundaries.

The last stdout line is the machine-readable ``systems-fork-acceptance-v1``
report. Exit status is non-zero when any contract check fails.
"""
import argparse
import hashlib
import itertools
import json
import os
from pathlib import Path
import platform
import py_compile
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from tests.fork_support import (PEAK_LIMIT_BYTES, run_functional,
                                run_kill_replay, run_measured_once)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def cgroup(name):
    try:
        return (Path('/sys/fs/cgroup') / name).read_text().strip()
    except OSError:
        return 'unknown'


def source_fingerprint():
    paths = sorted(itertools.chain(*(folder.glob('*.py') for folder in
                    (ROOT / 'durable_byte_rope', ROOT / 'tests', ROOT / 'tools'))))
    source_hash = hashlib.sha256()
    with tempfile.TemporaryDirectory(prefix='fork-pyc-') as pyc_dir:
        for i, path in enumerate(paths):
            py_compile.compile(str(path), cfile=str(Path(pyc_dir) / f'{i}.pyc'), doraise=True)
            source_hash.update(str(path.relative_to(ROOT)).encode() + b'\0' + path.read_bytes() + b'\0')
    return source_hash.hexdigest(), [str(p.relative_to(ROOT)) for p in paths]


def median(values):
    values = sorted(values)
    middle = len(values) // 2
    if len(values) % 2:
        return values[middle]
    return (values[middle - 1] + values[middle]) / 2


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--keep', action='store_true', help='keep the temporary work root')
    parser.add_argument('--root', help='use this work root instead of a fresh temp directory')
    args = parser.parse_args()

    started = time.monotonic()
    failures = []
    report = {'kind': 'systems-fork-acceptance-v1', 'command': ['python3', '-B', 'tools/verify_fork.py'],
              'seed': 64127, 'peak_limit_bytes': PEAK_LIMIT_BYTES}
    work_root = Path(args.root) if args.root else Path(tempfile.mkdtemp(prefix='rope-fork-accept-'))
    work_root.mkdir(parents=True, exist_ok=True)
    report['work_root'] = str(work_root)
    temp_root_owned = args.root is None and not args.keep

    try:
        source_sha, sources = source_fingerprint()
        report['source_sha256'] = source_sha
        report['source_files'] = sources

        print('== functional acceptance (pause at v60, rounds 8-9, divergence, restarts) ==', flush=True)
        functional = run_functional(work_root / 'functional')
        report['functional'] = {k: v for k, v in functional.items() if k != 'fork_response'}
        if not functional['all_checks_passed']:
            failures.append('functional checks failed')

        print('== warmup + three measured rounds ==', flush=True)
        rounds = []
        rounds.append(run_measured_once(work_root / 'round-warmup', 'warmup'))
        for index in range(3):
            rounds.append(run_measured_once(work_root / f'round-measured-{index + 1}',
                                            f'measured-{index + 1}'))
        measured = rounds[1:]
        report['rounds'] = [{k: v for k, v in row.items() if k != 'fork_response'} for row in rounds]
        for row in rounds:
            if not row['peak_within_20MiB']:
                failures.append(f"{row['label']}: peak {row['peak_copy_bytes']} > 20 MiB")
            if not row['ordering_success_before_release']:
                failures.append(f"{row['label']}: success responses not before barrier release")
            if (row['source_final']['version'], row['source_final']['generation']) != (68, 1):
                failures.append(f"{row['label']}: source did not reach v68/gen1")
            if (row['target_first_start']['version'], row['target_first_start']['min_version'],
                    row['target_first_start']['max_version']) != (60, 53, 60):
                failures.append(f"{row['label']}: target window is not 53..60")

        latencies = [row['fork_latency_ms'] for row in measured]
        peaks = [row['peak_copy_bytes'] for row in rounds]
        report['measurements'] = {
            'fork_latency_ms_median_of_three': median(latencies),
            'fork_latency_ms_max_of_three': max(latencies),
            'peak_copy_bytes_max_all_runs': max(peaks),
            'peak_copy_mib_max_all_runs': max(peaks) / (1 << 20),
            'peak_within_20MiB': max(peaks) <= PEAK_LIMIT_BYTES,
            'service_peak_rss_kib_max': max(row['service_peak_rss_kib'] or 0 for row in rounds),
        }

        print('== SIGKILL recovery replays ==', flush=True)
        kill_before = run_kill_replay(work_root / 'kill', 'before_commit')
        kill_after = run_kill_replay(work_root / 'kill', 'after_commit')
        report['kill_replay_before_commit'] = kill_before
        report['kill_replay_after_commit'] = kill_after
        if not kill_before.get('passed'):
            failures.append('kill before commit replay failed')
        if not kill_after.get('passed'):
            failures.append('kill after commit replay failed')

        report['environment'] = {
            'machine': platform.node(), 'architecture': platform.machine(),
            'runtime_platform': platform.platform(), 'python': platform.python_version(),
            'cpu_max': cgroup('cpu.max'), 'memory_max': cgroup('memory.max'),
            'pids_max': cgroup('pids.max'),
        }
        report['elapsed_seconds'] = time.monotonic() - started
        report['passed'] = not failures
        report['failures'] = failures
        report['report_sha256_excluding_this_field'] = digest(
            {k: v for k, v in report.items() if k != 'report_sha256_excluding_this_field'})
        print(json.dumps(report, allow_nan=False, separators=(',', ':')), flush=True)
        return 0 if not failures else 1
    except Exception as exc:
        traceback.print_exc()
        report['passed'] = False
        report['fatal_error'] = f'{type(exc).__name__}: {exc}'
        report['elapsed_seconds'] = time.monotonic() - started
        try:
            report['report_sha256_excluding_this_field'] = digest(
                {k: v for k, v in report.items() if k != 'report_sha256_excluding_this_field'})
        except Exception:
            pass
        print(json.dumps(report, allow_nan=False, separators=(',', ':')), flush=True)
        return 1
    finally:
        if temp_root_owned:
            shutil_rmtree(work_root)


def shutil_rmtree(path):
    import shutil
    shutil.rmtree(path, ignore_errors=True)


if __name__ == '__main__':
    sys.exit(main())
