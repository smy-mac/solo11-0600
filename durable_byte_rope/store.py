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
RP_FILE = 'RP'
RP_TMP = 'RP.tmp'
RP_TAG = b'DBP1'
WAL_IMAGE_TAG = b'DBW2'
RP_LIMIT = 32
RP_NAME_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$')
SEGMENT_NAME_RE = re.compile(r'^[0-9]{1,16}-(?:0|[1-9][0-9]{0,8})\.seg$')
FILE = re.compile(r'HEAD(?:\.tmp)?|RP(?:\.tmp)?|[0-9]{1,16}\.(?:wal|cp)|[0-9]{1,16}-[0-9]{1,9}\.seg')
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


def read_frame(file, tags, stop, limit):
    """Read one framed record whose magic must be one of ``tags``."""
    position = file.tell()
    try:
        if stop - position < HEADER.size:
            raise ValueError('truncated header')
        magic, size, digest = HEADER.unpack(file.read(HEADER.size))
        if magic not in tags or size > limit or size > stop - file.tell():
            raise ValueError('invalid format or length')
        payload = file.read(size)
        if len(payload) != size or hashlib.sha256(payload).digest() != digest:
            raise ValueError('payload checksum or length mismatch')
        return magic, payload
    except (ValueError, struct.error) as exc:
        raise Corrupt(f'{file.name}:{position}: {exc}') from exc


@dataclass(frozen=True)
class RecoveryPoint:
    name: str
    version: int
    length: int
    pieces: tuple

    @property
    def segments(self):
        return {piece[0] for piece in self.pieces}

    def to_json(self):
        return {'name': self.name, 'version': self.version, 'length': self.length,
                'pieces': [list(piece) for piece in self.pieces]}


def recovery_point_from_json(item):
    if not isinstance(item, dict) or set(item) != {'name', 'version', 'length', 'pieces'}:
        raise ValueError('invalid recovery point record')
    name = item['name']
    if not isinstance(name, str) or not RP_NAME_RE.fullmatch(name):
        raise ValueError('invalid recovery point name')
    version = integer(item['version'])
    length = integer(item['length'], LENGTH)
    raw_pieces = item['pieces']
    if not isinstance(raw_pieces, list) or len(raw_pieces) > PIECES:
        raise ValueError('invalid recovery point pieces')
    pieces = []
    total = 0
    for piece in raw_pieces:
        if not isinstance(piece, list) or len(piece) != 3:
            raise ValueError('invalid recovery point piece')
        seg_name, start, size = piece
        if not isinstance(seg_name, str) or not SEGMENT_NAME_RE.fullmatch(seg_name):
            raise ValueError('invalid recovery point segment identifier')
        integer(start, SEGMENT)
        integer(size, CHUNK)
        if not size:
            raise ValueError('empty recovery point piece')
        total += size
        pieces.append((seg_name, start, size))
    if total != length:
        raise ValueError('recovery point length mismatch')
    return RecoveryPoint(name, version, length, tuple(pieces))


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
        self.recovery_points = {}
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
                        magic, body = read_frame(file, (b'DBW1', WAL_IMAGE_TAG), wal_end, 16384)
                        record = json.loads(body)
                        if magic == WAL_IMAGE_TAG:
                            v, raw_pieces = record
                            if integer(v) != base + 1 or not isinstance(raw_pieces, list) or len(raw_pieces) > PIECES:
                                raise ValueError('invalid image WAL record')
                            pieces = []
                            for piece in raw_pieces:
                                name, start, size = piece
                                self.validate_append_piece(name, start, size, ends, generation)
                                pieces.append((name, start, size))
                            versions[v] = directory(generation, pieces)
                            self.trim(versions)
                            base = v
                            continue
                        v, edits = record
                        if integer(v) != base + 1 or not 1 <= len(edits) <= 16:
                            raise ValueError('invalid WAL version or batch')
                        view = versions[base]
                        inserted = 0
                        for offset, delete, piece in edits:
                            if piece is not None:
                                name, start, size = piece
                                integer(size, CHUNK)
                                inserted += size
                                if not size or inserted > CHUNK:
                                    raise ValueError('invalid batch insert budget')
                                self.validate_append_piece(name, start, size, ends, generation)
                            view = apply(view, offset, delete, piece)
                        versions[v] = view
                        self.trim(versions)
                        base = v
            if base != version:
                raise ValueError('published version differs from replay')
            rps, rp_segments = self.load_recovery_points(sizes)
        except (ValueError, KeyError, TypeError, OSError, Reject, RecursionError) as exc:
            raise Corrupt(f'{context}: {exc}') from exc
        keep = {'HEAD': sizes['HEAD'], **ends}
        if wal_name in sizes:
            keep[wal_name] = wal_end
        if generation:
            keep[f'{generation}.cp'] = sizes[f'{generation}.cp']
        if RP_FILE in sizes:
            keep[RP_FILE] = sizes[RP_FILE]
        for name in rp_segments:
            keep.setdefault(name, sizes.get(name, 0))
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
        self.recovery_points = rps
        for rp in rps.values():
            self.pins.update(rp.segments)

    def validate_append_piece(self, name, start, size, ends, generation):
        self.segment_name(name, generation)
        integer(size, CHUNK)
        if not size or integer(start, SEGMENT) != ends.get(name, 0) + HEADER.size or start + size > SEGMENT:
            raise ValueError('invalid segment append reference')
        try:
            with open(self.root / name, 'rb') as segment:
                segment.seek(start - HEADER.size)
                if len(unpack(segment, b'DBR1', start + size, CHUNK)) != size:
                    raise Corrupt(f'{name}:{start}: record length mismatch')
        except OSError as exc:
            raise Corrupt(f'{name}:{start}: {exc}') from exc
        ends[name] = start + size

    def load_recovery_points(self, sizes):
        if RP_FILE not in sizes:
            return {}, set()
        catalog = self.read_meta(RP_FILE, RP_TAG)
        points = catalog.get('points') if isinstance(catalog, dict) else None
        if not isinstance(points, list) or len(points) > RP_LIMIT:
            raise ValueError('invalid recovery point catalog')
        rps = {}
        segments = set()
        for item in points:
            rp = recovery_point_from_json(item)
            if rp.name in rps:
                raise ValueError('duplicate recovery point in catalog')
            for name, start, size in rp.pieces:
                if name not in sizes:
                    raise Corrupt(f'{name}:{start}: recovery point segment missing')
                try:
                    with open(self.root / name, 'rb') as segment:
                        segment.seek(start - HEADER.size)
                        if len(unpack(segment, b'DBR1', start + size, CHUNK)) != size:
                            raise Corrupt(f'{name}:{start}: recovery point record mismatch')
                except OSError as exc:
                    raise Corrupt(f'{name}:{start}: {exc}') from exc
                segments.add(name)
            rps[rp.name] = rp
        return rps, segments

    def publish_recovery_catalog(self, points):
        body = encode({'points': [rp.to_json() for rp in points]})
        if HEADER.size + len(body) > META:
            raise Reject('capacity', 'recovery point catalog exceeds metadata limit')
        self.write(RP_TMP, frame(RP_TAG, body))
        os.replace(self.root / RP_TMP, self.root / RP_FILE)
        self.sync_dir()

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

    @staticmethod
    def check_rp_name(name):
        if not isinstance(name, str) or not RP_NAME_RE.fullmatch(name):
            raise Reject('invalid', 'recovery point name must be 1–64 characters from [A-Za-z0-9_.-] and start alphanumeric')
        return name

    def create_recovery_point(self, name, expected):
        if expected != self.version:
            raise Reject('conflict', 'expected version differs from head')
        self.check_rp_name(name)
        with self.state:
            if name in self.recovery_points:
                raise Reject('recovery_point_exists', f'recovery point {name!r} already exists')
            if len(self.recovery_points) >= RP_LIMIT:
                raise Reject('capacity', 'recovery point limit reached')
            view = self.versions[self.version]
            rp = RecoveryPoint(name, self.version, view.length, tuple(view.pieces))
            points = [*self.recovery_points.values(), rp]
        body = encode({'points': [item.to_json() for item in points]})
        self.reserve({RP_TMP: HEADER.size + len(body)}, DISK)
        self.barrier('rp_create_before')
        self.publish_recovery_catalog(points)
        self.barrier('rp_create_after')
        with self.state:
            self.recovery_points[name] = rp
            self.pins.update(rp.segments)
        return {'name': name, 'version': rp.version, 'length': rp.length}

    def delete_recovery_point(self, name):
        self.check_rp_name(name)
        with self.state:
            rp = self.recovery_points.get(name)
            if rp is None:
                raise Reject('recovery_point_not_found', f'no recovery point named {name!r}')
            points = [item for item in self.recovery_points.values() if item.name != name]
        body = encode({'points': [item.to_json() for item in points]})
        self.reserve({RP_TMP: HEADER.size + len(body)}, DISK)
        self.barrier('rp_delete_before')
        self.publish_recovery_catalog(points)
        self.barrier('rp_delete_after')
        with self.state:
            self.recovery_points.pop(name, None)
            for seg_name in rp.segments:
                self.pins[seg_name] -= 1
                if not self.pins[seg_name]:
                    del self.pins[seg_name]
        reclaimed = self.reclaim()
        return {'name': name, 'reclaimed_segments': reclaimed}

    def restore_recovery_point(self, name, expected):
        if expected != self.version:
            raise Reject('conflict', 'expected version differs from head')
        if self.version == MAX_ID:
            raise Reject('capacity', 'version exhausted')
        self.check_rp_name(name)
        with self.state:
            rp = self.recovery_points.get(name)
            if rp is None:
                raise Reject('recovery_point_not_found', f'no recovery point named {name!r}')
        source = directory(0, rp.pieces)
        planner = SegmentWriter(self, self.generation, self.ends, plan=True)
        layout = []
        for offset in range(0, rp.length, CHUNK):
            layout.append(planner.put(min(CHUNK, rp.length - offset)))
        view = directory(self.generation, layout)
        version = self.version + 1
        wal = frame(WAL_IMAGE_TAG, encode([version, [list(piece) for piece in view.pieces]]))
        end = self.wal_end + len(wal)
        if end > WAL:
            raise Reject('capacity', 'WAL limit reached, compact required')
        head = [self.generation, version, end]
        wal_name = f'{self.generation}.wal'
        additions = {seg_name: size - self.ends.get(seg_name, 0)
                     for seg_name, size in planner.ends.items()}
        additions[wal_name] = len(wal)
        additions['HEAD.tmp'] = HEADER.size + len(encode(head))
        self.reserve(additions, DISK)
        writer = SegmentWriter(self, self.generation, self.ends)
        for offset in range(0, rp.length, CHUNK):
            length = min(CHUNK, rp.length - offset)
            writer.put(self.read(source, offset, length))
        self.sync_dir()
        self.write(wal_name, wal, self.wal_end)
        self.sync_dir()
        self.barrier('rp_restore_before')
        self.publish(head)
        self.barrier('rp_restore_after')
        with self.state:
            self.version, self.wal_end, self.ends = version, end, writer.ends
            self.versions[version] = view
            self.trim(self.versions)
        return {'version': version, 'length': view.length, 'recovery_point': name}

    def list_recovery_points(self):
        with self.state:
            return [{'name': rp.name, 'version': rp.version, 'length': rp.length}
                    for rp in self.recovery_points.values()]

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

    def status(self):
        with self.state:
            sizes = self.inventory()
            rp_segments = {name for rp in self.recovery_points.values() for name in rp.segments}
            return {'version': self.version, 'length': self.versions[self.version].length,
                    'min_version': min(self.versions), 'max_version': self.version,
                    'generation': self.generation, 'committed_wal_bytes': self.wal_end,
                    'managed_bytes': sum(sizes.values()), 'managed_files': len(sizes),
                    'active_views': self.views, 'pending_segments': len(self.retired),
                    'pending_segment_bytes': sum(sizes.get(name, 0) for name in self.retired),
                    'recovery_points': len(self.recovery_points),
                    'recovery_point_versions': sorted(rp.version for rp in self.recovery_points.values()),
                    'recovery_pinned_segments': len(rp_segments)}
