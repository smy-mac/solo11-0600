"""Single-directory durable storage, immutable byte-range views and catch-up replay."""
import base64
import binascii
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
BACKLOG = 96
MAX_ID = (1 << 53) - 1
FILE = re.compile(r'HEAD(?:\.tmp)?|SUB(?:\.tmp)?(?:\.cj)?|[0-9]{1,16}\.(?:wal|cp)|[0-9]{1,16}-[0-9]{1,9}\.seg')
HEADER = struct.Struct('>4sI32s')
SUB_STATE = 'SUB'
SUB_TMP = 'SUB.tmp'
JOURNAL = 'SUB.cj'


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
        self.sub_enabled = False
        self.sub_ack = 0
        self.journal = []
        self.journal_end = 0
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
            head_value = self.read_meta('HEAD', b'DBH1')
            if not isinstance(head_value, list) or len(head_value) not in (3, 4):
                raise ValueError('invalid HEAD body')
            generation, version, wal_end = head_value[:3]
            journal_end = head_value[3] if len(head_value) == 4 else 0
            integer(generation)
            integer(version)
            integer(wal_end, WAL)
            integer(journal_end)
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
            context = 'SUB:0'
            sub_enabled = False
            sub_ack = 0
            if SUB_STATE in sizes:
                sub_value = self.read_meta(SUB_STATE, b'DBS1')
                if not isinstance(sub_value, list) or len(sub_value) != 2:
                    raise ValueError('invalid subscription body')
                sub_enabled, sub_ack = sub_value
                if not isinstance(sub_enabled, bool) or integer(sub_ack) > version:
                    raise ValueError('invalid subscription state')
            context = f'{JOURNAL}:0'
            journal = []
            journal_size = sizes.get(JOURNAL, 0)
            if journal_end > journal_size:
                raise ValueError('missing or truncated catch-up journal')
            if journal_end:
                with open(self.root / JOURNAL, 'rb') as file:
                    while file.tell() < journal_end:
                        entry = json.loads(unpack(file, b'DBJ1', journal_end, META))
                        if not isinstance(entry, list) or len(entry) != 2:
                            raise ValueError('invalid journal record')
                        record_version, record_edits = entry
                        integer(record_version)
                        if not isinstance(record_edits, list) or not 1 <= len(record_edits) <= 16:
                            raise ValueError('invalid journal batch')
                        decoded = []
                        for item in record_edits:
                            if not isinstance(item, list) or len(item) != 3:
                                raise ValueError('invalid journal edit')
                            record_offset, record_delete, record_b64 = item
                            integer(record_offset, LENGTH)
                            integer(record_delete, LENGTH)
                            if not isinstance(record_b64, str):
                                raise ValueError('journal insertion must be Base64')
                            try:
                                insert = base64.b64decode(record_b64, validate=True)
                            except (ValueError, binascii.Error) as exc:
                                raise ValueError('invalid journal insertion encoding') from exc
                            if base64.b64encode(insert).decode('ascii') != record_b64 or len(insert) > CHUNK:
                                raise ValueError('journal insertion encoding or size mismatch')
                            decoded.append([record_offset, record_delete, insert])
                        journal.append([record_version, decoded])
                total = len(journal)
                if [item[0] for item in journal] != list(range(version - total + 1, version + 1)):
                    raise ValueError('journal version sequence mismatch')
                if sub_enabled and not version - total <= sub_ack <= version:
                    raise ValueError('subscription does not bracket journal range')
        except (ValueError, KeyError, TypeError, OSError, Reject, RecursionError) as exc:
            raise Corrupt(f'{context}: {exc}') from exc
        keep = {'HEAD': sizes['HEAD'], **ends}
        if wal_name in sizes:
            keep[wal_name] = wal_end
        if generation:
            keep[f'{generation}.cp'] = sizes[f'{generation}.cp']
        if sub_enabled:
            keep[SUB_STATE] = sizes[SUB_STATE]
        if journal_end:
            keep[JOURNAL] = journal_end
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
        self.sub_enabled, self.sub_ack = sub_enabled, sub_ack
        self.journal, self.journal_end = journal, journal_end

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

    def publish_sub(self, enabled, ack):
        body = encode([enabled, ack])
        self.reserve({SUB_TMP: HEADER.size + len(body)}, DISK)
        self.write(SUB_TMP, frame(b'DBS1', body))
        os.replace(self.root / SUB_TMP, self.root / SUB_STATE)
        self.sync_dir()

    def enable_catchup(self, version):
        with self.state:
            if version != self.version:
                raise Reject('conflict', 'catch-up enable version differs from head')
            if self.sub_enabled:
                return {'enabled': True, 'version': self.sub_ack, 'head_version': self.version}
            enabled, ack = True, version
        self.publish_sub(enabled, ack)
        with self.state:
            self.sub_enabled, self.sub_ack = enabled, ack
        return {'enabled': True, 'version': ack, 'head_version': self.version}

    def ack_catchup(self, version):
        with self.state:
            if not self.sub_enabled:
                raise Reject('invalid', 'catch-up is not enabled')
            if version == self.sub_ack:
                return {'version': self.sub_ack, 'head_version': self.version}
            if version != self.sub_ack + 1 or version > self.version:
                raise Reject('conflict', 'ack must advance to the next committed version')
            next_ack = version
        self.barrier('ack_before')
        self.publish_sub(True, next_ack)
        self.barrier('ack_after')
        with self.state:
            self.sub_ack = next_ack
        return {'version': next_ack, 'head_version': self.version}

    def pull_catchup(self):
        with self.state:
            if not self.sub_enabled:
                raise Reject('invalid', 'catch-up is not enabled')
            if self.sub_ack == self.version:
                return {'pending': False, 'version': self.version}
            for record_version, record_edits in self.journal:
                if record_version == self.sub_ack + 1:
                    return {'pending': True, 'version': record_version,
                            'edits': [{'offset': offset, 'delete_length': delete,
                                       'insert_b64': base64.b64encode(payload).decode('ascii')}
                                      for offset, delete, payload in record_edits]}
        raise Reject('version_unavailable', 'oldest unacked batch is no longer retained')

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
        with self.state:
            if self.sub_enabled and self.version - self.sub_ack >= BACKLOG:
                raise Reject('backlog', 'catch-up backlog limit reached')
            journal_frame = b''
            if self.sub_enabled:
                journal_frame = frame(b'DBJ1', encode([version, [
                    [offset, delete, base64.b64encode(payload).decode('ascii')]
                    for offset, delete, payload in edits]]))
        head = [self.generation, version, end, self.journal_end + len(journal_frame)]
        wal_name = f'{self.generation}.wal'
        additions = {name: size - self.ends.get(name, 0) for name, size in planner.ends.items()}
        self.reserve({**additions, wal_name: len(wal),
                      'HEAD.tmp': HEADER.size + len(encode(head))}, APPEND)
        if journal_frame:
            self.reserve({JOURNAL: len(journal_frame),
                          'HEAD.tmp': HEADER.size + len(encode(head))}, DISK)
        writer = SegmentWriter(self, self.generation, self.ends)
        for _, _, payload in edits:
            if payload:
                writer.put(payload)
        self.sync_dir()
        self.write(wal_name, wal, self.wal_end)
        if journal_frame:
            self.write(JOURNAL, journal_frame, self.journal_end)
        self.sync_dir()
        self.barrier('splice_before')
        self.publish(head)
        self.barrier('splice_after')
        journal_entry = None
        if journal_frame:
            journal_entry = [version, [[offset, delete, payload] for offset, delete, payload in edits]]
        with self.state:
            self.version, self.wal_end, self.ends = version, end, writer.ends
            self.versions[version] = view
            self.trim(self.versions)
            if journal_entry:
                self.journal.append(journal_entry)
                self.journal_end += len(journal_frame)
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
        with self.state:
            reset_journal = self.sub_enabled and self.sub_ack == self.version
            new_journal_end = 0 if reset_journal else self.journal_end
        head = [generation, self.version, 0, new_journal_end]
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
            if reset_journal:
                self.journal = []
                self.journal_end = 0
        if reset_journal:
            (self.root / JOURNAL).unlink(missing_ok=True)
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
            return {'version': self.version, 'length': self.versions[self.version].length,
                    'min_version': min(self.versions), 'max_version': self.version,
                    'generation': self.generation, 'committed_wal_bytes': self.wal_end,
                    'managed_bytes': sum(sizes.values()), 'managed_files': len(sizes),
                    'active_views': self.views, 'pending_segments': len(self.retired),
                    'pending_segment_bytes': sum(sizes.get(name, 0) for name in self.retired),
                    'catchup_enabled': self.sub_enabled, 'catchup_acked_version': self.sub_ack,
                    'catchup_pending_batches': max(0, self.version - self.sub_ack) if self.sub_enabled else 0}
