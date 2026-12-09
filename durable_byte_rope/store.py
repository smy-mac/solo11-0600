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
        self.payload_total = 0

    def put(self, payload):
        size = payload if self.plan else len(payload)
        name = f'{self.generation}-{self.index}.seg'
        start = self.ends.get(name, 0)
        if start + HEADER.size + size > SEGMENT:
            self.index += 1
            name = f'{self.generation}-{self.index}.seg'
            start = 0
        self.ends[name] = start + HEADER.size + size
        self.payload_total += size
        if not self.plan:
            self.store.write(name, frame(b'DBR1', payload), start)
        return name, start + HEADER.size, size


class Store:
    def __init__(self, root, barrier=lambda stage: None):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.barrier = barrier
        self.state = threading.Lock()
        self.mutator = threading.RLock()
        self.compact_gate = threading.Lock()
        self.pending = threading.BoundedSemaphore(9)
        self.pins = Counter()
        self.views = 0
        self.retired = set()
        self.reclaiming = set()
        self.lock = open(self.root / 'LOCK', 'ab')
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.recover()
        except BaseException:
            self.lock.close()
            raise

    def sync_dir(self):
        fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def inventory(self):
        result = {}
        with os.scandir(self.root) as files:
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

    def write(self, name, data, start=0):
        with open(self.root / name, 'ab') as file:
            if file.tell() != start:
                raise OSError(f'{name}: unexpected append position')
            file.write(data)
            file.flush()
            os.fsync(file.fileno())

    def publish(self, head):
        self.write('HEAD.tmp', frame(b'DBH1', encode(head)))
        os.replace(self.root / 'HEAD.tmp', self.root / 'HEAD')
        self.sync_dir()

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

    def compact_catchup(self, generation, layouts, writer):
        if writer.ends:
            writer.index += 1
        for version, view in tuple(sorted(self.versions.items())):
            if version in layouts:
                continue
            layouts[version] = directory(generation, (
                writer.put(self.read(view, offset, min(CHUNK, view.length - offset)))
                for offset in range(0, view.length, CHUNK)))
        return writer

    def discard_candidate(self, generation):
        for path in self.root.glob(f'{generation}-*.seg'):
            path.unlink()
        (self.root / f'{generation}.cp').unlink(missing_ok=True)
        (self.root / f'{generation}.wal').unlink(missing_ok=True)
        (self.root / 'HEAD.tmp').unlink(missing_ok=True)
        self.sync_dir()

    def compact_discard(self, generation, referenced):
        removed = []
        dropped_payload = 0
        for path in self.root.glob(f'{generation}-*.seg'):
            if path.name not in referenced:
                dropped_payload += self.segment_payload(path)
                path.unlink()
                removed.append(path.name)
        if removed:
            self.sync_dir()
        return removed, dropped_payload

    @staticmethod
    def segment_payload(path):
        total = 0
        with open(path, 'rb') as file:
            end = path.stat().st_size
            while file.tell() < end:
                file.seek(4, 1)
                size = int.from_bytes(file.read(4), 'big')
                total += size
                file.seek(HEADER.size - 8 + size, 1)
        return total

    def compact(self):
        with self.compact_gate:
            generation = self.generation + 1
            if generation > MAX_ID:
                raise Reject('capacity', 'generation exhausted')
            with self.state:
                snapshot = tuple(sorted(self.versions.items()))
            planner = SegmentWriter(self, generation, {}, plan=True)
            layouts = {}
            for version, view in snapshot:
                layouts[version] = directory(generation, (
                    planner.put(min(CHUNK, view.length - offset)) for offset in range(0, view.length, CHUNK)))
            cp = frame(b'DBC1', encode([self.version, planner.ends,
                                        [view.pieces for view in layouts.values()]]))
            head = [generation, self.version, 0]
            self.reserve({**planner.ends, f'{generation}.cp': len(cp), f'{generation}.wal': 0,
                          'HEAD.tmp': HEADER.size + len(encode(head))}, DISK)
            writer = SegmentWriter(self, generation, {})
            for _, view in snapshot:
                for offset in range(0, view.length, CHUNK):
                    writer.put(self.read(view, offset, min(CHUNK, view.length - offset)))
            self.barrier('compact_before')
            if not self.mutator.acquire(timeout=10):
                self.discard_candidate(generation)
                raise Reject('busy', 'compaction publication deadline exceeded')
            published = False
            try:
                writer = self.compact_catchup(generation, layouts, writer)
                version = self.version
                window = tuple(sorted(v for v in self.versions if v >= version - WINDOW + 1))
                if len(window) > WINDOW or window[-1] != version or \
                        window[0] != version - len(window) + 1 or \
                        any(v not in layouts for v in window):
                    raise AssertionError('compaction window gap')
                live = tuple((v, layouts[v]) for v in window)
                referenced = {name for _, view in live for name in view.segments}
                discarded, dropped_payload = self.compact_discard(generation, referenced)
                final_ends = {name: end for name, end in writer.ends.items()
                              if name in referenced}
                cp = frame(b'DBC1', encode([version, final_ends,
                                            [view.pieces for _, view in live]]))
                head = [generation, version, 0]
                sizes = self.inventory()
                growth = {name: end - sizes.get(name, 0) for name, end in final_ends.items()
                          if end > sizes.get(name, 0)}
                self.reserve({**growth, f'{generation}.cp': len(cp), f'{generation}.wal': 0,
                              'HEAD.tmp': HEADER.size + len(encode(head))}, DISK)
                self.write(f'{generation}.cp', cp)
                self.write(f'{generation}.wal', b'')
                self.sync_dir()
                self.publish(head)
                published = True
                self.barrier('compact_after')
                previous = self.generation
                with self.state:
                    self.retired.update(self.ends)
                    self.generation, self.wal_end = generation, 0
                    self.versions, self.ends = dict(live), final_ends
                (self.root / f'{previous}.wal').unlink(missing_ok=True)
                if previous:
                    (self.root / f'{previous}.cp').unlink()
                self.sync_dir()
            except BaseException:
                if not published:
                    self.discard_candidate(generation)
                raise
            else:
                caught_up = sum(view.length for v, view in live if v not in dict(snapshot))
                copied = writer.payload_total
            finally:
                self.mutator.release()
            removed = self.reclaim()
            with self.state:
                pinned = sum(name in self.pins for name in self.retired)
            return {'generation': generation, 'copied_bytes': copied,
                    'caught_up_bytes': caught_up, 'dropped_candidate_bytes': dropped_payload,
                    'pinned_segments': pinned, 'reclaimed_segments': removed}

    def status(self):
        with self.state:
            sizes = self.inventory()
            return {'version': self.version, 'length': self.versions[self.version].length,
                    'min_version': min(self.versions), 'max_version': self.version,
                    'generation': self.generation, 'committed_wal_bytes': self.wal_end,
                    'managed_bytes': sum(sizes.values()), 'managed_files': len(sizes),
                    'active_views': self.views, 'pending_segments': len(self.retired),
                    'pending_segment_bytes': sum(sizes.get(name, 0) for name in self.retired)}
