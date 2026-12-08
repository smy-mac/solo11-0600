"""Single-directory durable storage and immutable byte-range views."""
import bisect
import fcntl
import hashlib
import json
import os
import re
import stat
import struct
import threading
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

MIB = 1 << 20
LENGTH = 16 * MIB
PIECES = 4096
CHUNK = MIB // 4
SEGMENT = 4 * MIB
WAL = 8 * MIB
META = 4 * MIB
FILES = 2048
DISK = 512 * MIB
APPEND = 352 * MIB
WINDOW = 8
MAX_ID = (1 << 53) - 1
FORK_GENERATION = 1
FORK_PAUSE_STAGES = ('fork_snapshot', 'fork_selected', 'fork_copy_start',
                     'fork_before_target', 'fork_before_create', 'fork_before_publish',
                     'fork_before', 'fork_pause', 'fork_select', 'fork')
FORK_COMMIT_STAGES = ('fork_committed', 'fork_persisted', 'fork_target_published',
                      'fork_after_target', 'fork_after_publish', 'fork_after_commit',
                      'fork_after_response_prep', 'fork_after', 'fork_published',
                      'fork_complete', 'fork_done')
FILE = re.compile(r'HEAD(?:\.tmp)?|[0-9]{1,16}\.(?:wal|cp)|[0-9]{1,16}-[0-9]{1,9}\.seg')
HEADER = struct.Struct('>4sI32s')


class Reject(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class Corrupt(Exception):
    pass


def integer(value, limit=MAX_ID):
    if type(value) is not int or not 0 <= value <= limit:
        raise Reject('invalid', f'expected an integer in [0, {limit}]')
    return value


def encode(value):
    return json.dumps(value, separators=(',', ':'), allow_nan=False).encode()


def frame(tag, payload):
    return HEADER.pack(tag, len(payload), hashlib.sha256(payload).digest()) + payload


def inventory(root):
    """Regular managed files (actual lengths) in one data directory."""
    result = {}
    with os.scandir(root) as files:
        for item in files:
            if not FILE.fullmatch(item.name):
                continue
            try:
                info = item.stat(follow_symlinks=False)
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode):
                raise Corrupt(f'{item.name}:0: expected regular file')
            result[item.name] = info.st_size
            if len(result) > FILES:
                raise Corrupt('directory:0: managed file limit exceeded')
    return result


def write_file(root, name, data, start=0):
    root = Path(root)
    with open(root / name, 'ab') as file:
        if file.tell() != start:
            raise OSError(f'{name}: unexpected append position')
        file.write(data)
        file.flush()
        os.fsync(file.fileno())


def sync_directory(root):
    fd = os.open(Path(root), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_at(root, head):
    root = Path(root)
    write_file(root, 'HEAD.tmp', frame(b'DBH1', encode(head)))
    os.replace(root / 'HEAD.tmp', root / 'HEAD')
    sync_directory(root)


def file_barrier(directory, poll_seconds=0.005, deadline_seconds=900):
    """Controllable test barrier: arm with ``<stage>.arm``; the handler creates
    ``<stage>.entered`` and blocks until ``<stage>.release`` appears."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)

    def barrier(stage):
        arm = directory / f'{stage}.arm'
        if not arm.exists():
            return
        (directory / f'{stage}.entered').write_text(f'{os.getpid()} {stage}', encoding='utf-8')
        release = directory / f'{stage}.release'
        started = time.monotonic()
        while not release.exists():
            if time.monotonic() - started > deadline_seconds:
                raise RuntimeError(f'controlled barrier {stage} was never released')
            time.sleep(poll_seconds)

    return barrier


def unpack(file, tag, stop, limit):
    position = file.tell()
    try:
        if stop - position < HEADER.size:
            raise ValueError('truncated header')
        magic, size, digest = HEADER.unpack(file.read(HEADER.size))
        if magic != tag or size > limit or size > stop - file.tell():
            raise ValueError('invalid format or length')
        payload = file.read(size)
        if len(payload) != size or hashlib.sha256(payload).digest() != digest:
            raise ValueError('payload checksum or length mismatch')
        return payload
    except (ValueError, struct.error) as exc:
        raise Corrupt(f'{file.name}:{position}: {exc}') from exc


@dataclass(frozen=True)
class Directory:
    generation: int
    pieces: tuple
    ends: tuple

    @property
    def length(self):
        return self.ends[-1] if self.ends else 0

    @property
    def segments(self):
        return {piece[0] for piece in self.pieces}

    def ranges(self, offset, length):
        if not length:
            return
        index = bisect.bisect_right(self.ends, offset)
        remaining = length
        while remaining:
            name, start, size = self.pieces[index]
            relative = offset - (self.ends[index] - size)
            take = min(size - relative, remaining)
            yield name, start + relative, take
            offset += take
            remaining -= take
            index += 1


def directory(generation, pieces):
    merged = []
    ends = []
    length = 0
    for name, start, size in pieces:
        length += size
        if merged and merged[-1][0] == name and sum(merged[-1][1:]) == start:
            merged[-1] = (name, merged[-1][1], merged[-1][2] + size)
            ends[-1] = length
        else:
            merged.append((name, start, size))
            ends.append(length)
    if length > LENGTH or len(merged) > PIECES:
        raise Reject('capacity', 'sequence or piece limit exceeded')
    return Directory(generation, tuple(merged), tuple(ends))


def apply(view, offset, delete, piece):
    integer(offset, view.length)
    integer(delete, view.length - offset)
    stop = offset + delete
    return directory(view.generation, [*view.ranges(0, offset), *([piece] if piece else []),
                                       *view.ranges(stop, view.length - stop)])


class SegmentWriter:
    def __init__(self, store, generation, ends, plan=False):
        self.store = store
        self.generation = generation
        self.ends = dict(ends)
        self.index = max((int(name.split('-')[1].split('.')[0]) for name in ends), default=0)
        self.plan = plan

    def put(self, payload):
        size = payload if self.plan else len(payload)
        name = f'{self.generation}-{self.index}.seg'
        start = self.ends.get(name, 0)
        if start + HEADER.size + size > SEGMENT:
            self.index += 1
            name = f'{self.generation}-{self.index}.seg'
            start = 0
        self.ends[name] = start + HEADER.size + size
        if not self.plan:
            self.store.write(name, frame(b'DBR1', payload), start)
        return name, start + HEADER.size, size


class _DirectorySink:
    """Minimal SegmentWriter sink writing frames into another directory."""

    def __init__(self, root):
        self.root = Path(root)

    def write(self, name, data, start=0):
        write_file(self.root, name, data, start)


class Store:
    def __init__(self, root, barrier=lambda stage: None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.barrier = barrier
        self.state = threading.Lock()
        self.mutator = threading.Lock()
        self.pending = threading.BoundedSemaphore(9)
        self.pins = Counter()
        self.views = 0
        self.retired = set()
        self.reclaiming = set()
        self.fork_claims = set()
        self.fork_claim_lock = threading.Lock()
        self.lock = open(self.root / 'LOCK', 'ab')
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.recover()
        except BaseException:
            self.lock.close()
            raise

    def sync_dir(self):
        sync_directory(self.root)

    def inventory(self):
        return inventory(self.root)

    def write(self, name, data, start=0):
        write_file(self.root, name, data, start)

    def publish(self, head):
        publish_at(self.root, head)

    def read_meta(self, name, tag):
        with open(self.root / name, 'rb') as file:
            size = os.fstat(file.fileno()).st_size
            value = json.loads(unpack(file, tag, size, META))
            if file.tell() != size:
                raise Corrupt(f'{name}:{file.tell()}: trailing data')
            return value

    def recover(self):
        sizes = self.inventory()
        if sum(sizes.values()) > DISK:
            raise Corrupt('directory:0: managed byte limit exceeded')
        if 'HEAD' not in sizes:
            if set(sizes) - {'HEAD.tmp'}:
                raise Corrupt('HEAD:0: missing authority')
            (self.root / 'HEAD.tmp').unlink(missing_ok=True)
            self.publish([0, 0, 0])
            sizes = self.inventory()
        context = 'HEAD:0'
        try:
            generation, version, wal_end = self.read_meta('HEAD', b'DBH1')
            integer(generation)
            integer(version)
            integer(wal_end, WAL)
            wal_name = f'{generation}.wal'
            ends = {}
            versions = {0: directory(0, [])}
            if generation:
                context = f'{generation}.cp:0'
                base, ends, raw = self.read_meta(f'{generation}.cp', b'DBC1')
                integer(base, version)
                if len(raw) != min(base + 1, WINDOW) or len(ends) >= FILES:
                    raise ValueError('invalid checkpoint window or file count')
                records = {}
                for name, end in ends.items():
                    self.segment_name(name, generation)
                    integer(end, SEGMENT)
                    context = f'{name}:0'
                    with open(self.root / name, 'rb') as file:
                        spans = []
                        while file.tell() < end:
                            start = file.tell() + HEADER.size
                            payload = unpack(file, b'DBR1', end, CHUNK)
                            if not payload:
                                raise ValueError('empty segment record')
                            spans.append((start, file.tell()))
                            if len(spans) > LENGTH // CHUNK:
                                raise ValueError('too many checkpoint records in segment')
                    records[name] = spans
                context = f'{generation}.cp:0'
                versions = {}
                for v, pieces in enumerate(raw, base - len(raw) + 1):
                    if len(pieces) > PIECES:
                        raise ValueError('checkpoint piece limit exceeded')
                    for name, start, size in pieces:
                        integer(start, SEGMENT)
                        integer(size, CHUNK)
                        spans = records[name]
                        index = bisect.bisect_right(spans, (start, SEGMENT + 1)) - 1
                        if not size or index < 0 or start + size > spans[index][1]:
                            raise ValueError('invalid checkpoint piece reference')
                    versions[v] = directory(generation, pieces)
                if {name for view in versions.values() for name in view.segments} != set(ends):
                    raise ValueError('checkpoint segment references do not match extents')
            context = f'{wal_name}:0'
            base = max(versions)
            if wal_end > sizes.get(wal_name, 0) or (generation and wal_name not in sizes):
                raise ValueError('missing or truncated committed WAL')
            if wal_end:
                with open(self.root / wal_name, 'rb') as file:
                    while file.tell() < wal_end:
                        context = f'{wal_name}:{file.tell()}'
                        v, edits = json.loads(unpack(file, b'DBW1', wal_end, 16384))
                        if integer(v) != base + 1 or not 1 <= len(edits) <= 16:
                            raise ValueError('invalid WAL version or batch')
                        view = versions[base]
                        inserted = 0
                        for offset, delete, piece in edits:
                            if piece is not None:
                                name, start, size = piece
                                self.segment_name(name, generation)
                                integer(size, CHUNK)
                                inserted += size
                                if not size or inserted > CHUNK or integer(start, SEGMENT) != ends.get(name, 0) + HEADER.size or start + size > SEGMENT:
                                    raise ValueError('invalid segment append reference')
                                try:
                                    with open(self.root / name, 'rb') as segment:
                                        segment.seek(start - HEADER.size)
                                        if len(unpack(segment, b'DBR1', start + size, CHUNK)) != size:
                                            raise Corrupt(f'{name}:{start}: record length mismatch')
                                except OSError as exc:
                                    raise Corrupt(f'{name}:{start}: {exc}') from exc
                                ends[name] = start + size
                            view = apply(view, offset, delete, piece)
                        versions[v] = view
                        self.trim(versions)
                        base = v
            if base != version:
                raise ValueError('published version differs from replay')
        except (ValueError, KeyError, TypeError, OSError, Reject, RecursionError) as exc:
            raise Corrupt(f'{context}: {exc}') from exc
        keep = {'HEAD': sizes['HEAD'], **ends}
        if wal_name in sizes:
            keep[wal_name] = wal_end
        if generation:
            keep[f'{generation}.cp'] = sizes[f'{generation}.cp']
        for name, size in sizes.items():
            if name not in keep:
                (self.root / name).unlink()
            elif size != keep[name]:
                with open(self.root / name, 'r+b') as file:
                    file.truncate(keep[name])
                    os.fsync(file.fileno())
        self.sync_dir()
        self.generation, self.version, self.wal_end = generation, version, wal_end
        self.versions, self.ends = versions, ends

    @staticmethod
    def segment_name(name, generation):
        if not re.fullmatch(rf'{generation}-(?:0|[1-9][0-9]{{0,8}})\.seg', name):
            raise ValueError('invalid segment identifier')

    @staticmethod
    def trim(versions):
        if len(versions) > WINDOW:
            del versions[min(versions)]

    def reserve(self, additions, ceiling):
        sizes = self.inventory()
        if len(sizes.keys() | additions.keys()) > FILES or sum(sizes.values()) + sum(additions.values()) > ceiling:
            raise Reject('capacity', 'managed file or disk budget exceeded')

    def splice(self, expected, edits):
        if expected != self.version:
            raise Reject('conflict', 'expected version differs from head')
        if self.version == MAX_ID:
            raise Reject('capacity', 'version exhausted')
        planner = SegmentWriter(self, self.generation, self.ends, plan=True)
        view = self.versions[self.version]
        encoded = []
        for offset, delete, payload in edits:
            piece = planner.put(len(payload)) if payload else None
            view = apply(view, offset, delete, piece)
            encoded.append([offset, delete, piece])
        version = self.version + 1
        wal = frame(b'DBW1', encode([version, encoded]))
        end = self.wal_end + len(wal)
        if end > WAL:
            raise Reject('capacity', 'WAL limit reached, compact required')
        head = [self.generation, version, end]
        wal_name = f'{self.generation}.wal'
        additions = {name: size - self.ends.get(name, 0) for name, size in planner.ends.items()}
        self.reserve({**additions, wal_name: len(wal), 'HEAD.tmp': HEADER.size + len(encode(head))}, APPEND)
        writer = SegmentWriter(self, self.generation, self.ends)
        for _, _, payload in edits:
            if payload:
                writer.put(payload)
        self.sync_dir()
        self.write(wal_name, wal, self.wal_end)
        self.sync_dir()
        self.barrier('splice_before')
        self.publish(head)
        self.barrier('splice_after')
        with self.state:
            self.version, self.wal_end, self.ends = version, end, writer.ends
            self.versions[version] = view
            self.trim(self.versions)
        return {'version': version, 'length': view.length}

    def read(self, view, offset, length):
        integer(offset, view.length)
        integer(length, min(CHUNK, view.length - offset))
        data = bytearray()
        for name, start, size in view.ranges(offset, length):
            with open(self.root / name, 'rb') as file:
                file.seek(start)
                payload = file.read(size)
                if len(payload) != size:
                    raise OSError(f'{name}:{start}: short read')
                data.extend(payload)
        return bytes(data)

    def open_view(self, version):
        with self.state:
            if self.views == 16:
                raise Reject('capacity', 'view limit reached')
            view = self.versions.get(self.version if version is None else version)
            if view is None:
                raise Reject('version_unavailable', 'version outside opening window')
            self.views += 1
            self.pins.update(view.segments)
            return (self.version if version is None else version), view

    def close_view(self, view):
        with self.state:
            self.views -= 1
            for name in view.segments:
                self.pins[name] -= 1
                if not self.pins[name]:
                    del self.pins[name]
        self.reclaim()

    def reclaim(self):
        with self.state:
            removed = self.retired.difference(self.pins, self.reclaiming)
            self.reclaiming.update(removed)
        if removed:
            for name in removed:
                (self.root / name).unlink()
            self.sync_dir()
            with self.state:
                self.retired.difference_update(removed)
                self.reclaiming.difference_update(removed)
        return len(removed)

    def compact(self):
        generation = self.generation + 1
        if generation > MAX_ID:
            raise Reject('capacity', 'generation exhausted')
        planner = SegmentWriter(self, generation, {}, plan=True)
        layouts = {}
        for version, view in self.versions.items():
            layouts[version] = directory(generation, (
                planner.put(min(CHUNK, view.length - offset)) for offset in range(0, view.length, CHUNK)))
        cp = frame(b'DBC1', encode([self.version, planner.ends, [view.pieces for view in layouts.values()]]))
        head = [generation, self.version, 0]
        self.reserve({**planner.ends, f'{generation}.cp': len(cp), f'{generation}.wal': 0,
                      'HEAD.tmp': HEADER.size + len(encode(head))}, DISK)
        writer = SegmentWriter(self, generation, {})
        for view in self.versions.values():
            for offset in range(0, view.length, CHUNK):
                writer.put(self.read(view, offset, min(CHUNK, view.length - offset)))
        self.write(f'{generation}.cp', cp)
        self.write(f'{generation}.wal', b'')
        self.sync_dir()
        self.barrier('compact_before')
        self.publish(head)
        self.barrier('compact_after')
        previous = self.generation
        with self.state:
            self.retired.update(self.ends)
            self.generation, self.wal_end = generation, 0
            self.versions, self.ends = layouts, writer.ends
        (self.root / f'{previous}.wal').unlink(missing_ok=True)
        if previous:
            (self.root / f'{previous}.cp').unlink()
        self.sync_dir()
        removed = self.reclaim()
        with self.state:
            pinned = sum(name in self.pins for name in self.retired)
        return {'generation': generation, 'copied_bytes': sum(view.length for view in layouts.values()),
                'pinned_segments': pinned, 'reclaimed_segments': removed}

    def fork_copy(self, expected, target):
        """Materialize an independent copy of the whole open version window.

        The snapshot version is the source head at acceptance and must equal
        ``expected``. The captured Directory objects and segment pins keep the
        exact version bytes readable even if the source advances and compacts
        while the request is paused at the fork barrier. Nothing is written to
        the source directory and the source version is never advanced.
        """
        if type(target) is not str or not target:
            raise Reject('invalid', 'target must be a non-empty directory path')
        target_path = Path(target).expanduser()
        if not target_path.is_absolute():
            target_path = Path.cwd() / target_path
        target_path = target_path.absolute()
        if target_path.exists() or target_path.is_symlink():
            raise Reject('conflict', 'target directory already exists')
        if not target_path.parent.is_dir():
            raise Reject('invalid', 'target parent directory does not exist')
        key = str(target_path)
        with self.fork_claim_lock:
            if key in self.fork_claims:
                raise Reject('conflict', 'a fork to this target is already in progress')
            self.fork_claims.add(key)
        pin_counts = Counter()
        try:
            with self.state:
                if expected != self.version:
                    raise Reject('conflict', 'expected version differs from head')
                version = self.version
                views = dict(self.versions)
                if version not in views or not views:
                    raise Reject('version_unavailable', 'source version window is empty')
                # Strong references to the immutable layouts plus segment pins
                # survive source compaction, WAL unlinking and reclaim.
                for view in views.values():
                    pin_counts.update(view.segments)
                self.pins.update(pin_counts)
            # Controlled pause point 1: snapshot chosen, target not visible.
            for stage in FORK_PAUSE_STAGES:
                self.barrier(stage)
            # Pure planning and budget validation happen before the target
            # directory is created, so a rejection leaves no residue.
            plan = self._plan_fork_target(version, views)
            try:
                os.mkdir(target_path, 0o755)
            except FileExistsError as exc:
                raise Reject('conflict', 'target directory already exists') from exc
            sync_directory(target_path.parent)
            result = self._write_fork_target(target_path, version, views, plan)
            # Controlled pause point 2: target is durable and published, the
            # success response has not been sent yet.
            for stage in FORK_COMMIT_STAGES:
                self.barrier(stage)
            return result
        finally:
            with self.state:
                for name, count in pin_counts.items():
                    self.pins[name] -= count
                    if self.pins[name] <= 0:
                        del self.pins[name]
            self.reclaim()
            with self.fork_claim_lock:
                self.fork_claims.discard(key)

    def _plan_fork_target(self, version, views):
        """Compute the target layout and frames without touching the disk."""
        generation = FORK_GENERATION
        ordered = sorted(views)
        # Plan mode never invokes the sink; only the size/rotation bookkeeping
        # on the writer is used.
        planner = SegmentWriter(object(), generation, {}, plan=True)
        layouts = {}
        for view_version in ordered:
            view = views[view_version]
            pieces = []
            for offset in range(0, view.length, CHUNK):
                size = min(CHUNK, view.length - offset)
                pieces.append(planner.put(size))
            layouts[view_version] = directory(generation, pieces)
        checkpoint = frame(b'DBC1', encode(
            [version, planner.ends, [layouts[v].pieces for v in ordered]]))
        head = [generation, version, 0]
        authority_size = HEADER.size + len(encode(head))
        additions = dict(planner.ends)
        additions[f'{generation}.cp'] = len(checkpoint)
        additions[f'{generation}.wal'] = 0
        additions['HEAD.tmp'] = authority_size
        if len(additions) > FILES or sum(additions.values()) > DISK:
            raise Reject('capacity', 'fork target managed file or byte budget exceeded')
        if len(checkpoint) > META or authority_size > META:
            raise Reject('capacity', 'fork target checkpoint or authority body exceeds limit')
        return {'ordered': ordered, 'ends': dict(planner.ends), 'checkpoint': checkpoint,
                'head': head}

    def _write_fork_target(self, target, version, views, plan):
        """Materialize the planned checkpoint store in the new target directory."""
        target = Path(target)
        generation = FORK_GENERATION
        ordered = plan['ordered']
        sink = _DirectorySink(target)
        writer = SegmentWriter(sink, generation, {})
        copied_bytes = 0
        for view_version in ordered:
            view = views[view_version]
            for offset in range(0, view.length, CHUNK):
                size = min(CHUNK, view.length - offset)
                payload = self.read(view, offset, size)
                writer.put(payload)
                copied_bytes += len(payload)
        if writer.ends != plan['ends']:
            raise Corrupt('fork target layout diverged from plan')
        write_file(target, f'{generation}.cp', plan['checkpoint'])
        write_file(target, f'{generation}.wal', b'')
        sync_directory(target)
        publish_at(target, plan['head'])
        sizes = inventory(target)
        return {'version': version, 'length': views[version].length,
                'target': str(target), 'generation': generation,
                'versions': ordered, 'copied_bytes': copied_bytes,
                'target_managed_bytes': sum(sizes.values()),
                'target_managed_files': len(sizes)}

    def status(self):
        with self.state:
            sizes = self.inventory()
            return {'version': self.version, 'length': self.versions[self.version].length,
                    'min_version': min(self.versions), 'max_version': self.version,
                    'generation': self.generation, 'committed_wal_bytes': self.wal_end,
                    'managed_bytes': sum(sizes.values()), 'managed_files': len(sizes),
                    'active_views': self.views, 'pending_segments': len(self.retired),
                    'pending_segment_bytes': sum(sizes.get(name, 0) for name in self.retired)}
