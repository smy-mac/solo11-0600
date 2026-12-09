import base64
import signal
import tempfile
import threading
import unittest
from pathlib import Path

from tests.support import Client, Service, check_version, check_view, good, oracle, splice

BLOCK_BYTES = 64 * 1024
READ_BYTES = 4096
WINDOW = 8
PRELOAD = 32


def make_blocks(count):
    return [bytes((i * 7 + j * 3) % 256 for j in range(BLOCK_BYTES)) for i in range(count)]


def preload(client, blocks):
    data = b''
    version = 0
    history = {0: b''}
    for block in blocks:
        edits = [(len(data), 0, block)]
        good(splice(client, version, edits))
        version += 1
        data = oracle(data, edits)
        history[version] = data
    return data, version, history


def four_batches(seed):
    batches = []
    state = seed
    for index in range(4):
        state = (state * 1103515245 + 12345 + index) & 0x7fffffff
        first = bytes((state >> b) & 0xff for b in range(64))
        state = (state * 1103515245 + 67) & 0x7fffffff
        third = bytes((state >> b) & 0xff for b in range(32))
        batches.append([(64 + index, 0, first), (2 * BLOCK_BYTES, 64, b''),
                        (5 * BLOCK_BYTES, 32, third)])
    return batches


def apply_batches(history, base_version, initial, batches):
    data = initial
    version = base_version
    for batch in batches:
        data = oracle(data, batch)
        version += 1
        history[version] = data
    return history, data


def managed_bytes(root):
    return sum(path.stat().st_size for path in root.iterdir() if path.name != 'LOCK')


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


def slurp(client, view):
    data = bytearray()
    offset = 0
    while offset < view['length']:
        take = min(READ_BYTES, view['length'] - offset)
        response = good(client.request('read', handle=view['handle'], offset=offset, length=take))
        data.extend(base64.b64decode(response['data_b64']))
        offset += take
    return bytes(data)


class OnlineCompactTests(unittest.TestCase):
    def workspace(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def test_splices_commit_during_copy_and_publish_preserves_them(self):
        workspace = self.workspace()
        blocks = make_blocks(PRELOAD)
        with Service(workspace, gates={'compact_before': True, 'compact_after': True}) as service:
            port = service.ready()
            with Client(port) as control:
                initial, head, version_history = preload(control, blocks)
                status = good(control.request('status'))
                oldest_version = status['min_version']
                with Client(port) as old_reader, Client(port) as new_reader:
                    old_view = good(old_reader.request('open_view', version=oldest_version))
                    new_view = good(new_reader.request('open_view', version=head))
                    old_bytes = slurp(old_reader, old_view)
                    new_bytes = slurp(new_reader, new_view)
                    batches = four_batches(64127)
                    history, current = apply_batches(
                        dict(version_history), head, initial, batches)
                    result = {}

                    def run_compact():
                        result['response'] = control.request('compact')

                    worker = threading.Thread(target=run_compact)
                    worker.start()
                    service.wait_gate('compact_before')
                    copy_phase_payload = candidate_payload(service.root, 1)
                    self.assertGreater(copy_phase_payload, 0)
                    with Client(port) as editor:
                        version = head
                        for batch in batches:
                            response = good(splice(editor, version, batch))
                            version += 1
                            self.assertEqual(response['version'], version)
                        head = version
                    with Client(port) as witness:
                        witness_status = good(witness.request('status'))
                        self.assertEqual(witness_status['version'], head)
                        check_version(witness, head, current)
                    check_view(old_reader, old_view, old_bytes)
                    check_view(new_reader, new_view, new_bytes)
                    service.release_gate('compact_before')
                    service.wait_gate('compact_after')
                    service.release_gate('compact_after')
                    worker.join(30)
                    self.assertFalse(worker.is_alive())
                    compact = good(result['response'])
                    self.assertEqual(compact['generation'], 1)
                    self.assertEqual(compact['caught_up_bytes'], len(current) * 4)
                    self.assertGreaterEqual(compact['copied_bytes'], copy_phase_payload)
                    self.assertLessEqual(compact['copied_bytes'], 24 * 1024 * 1024)
                    retained_payload = candidate_payload(service.root, 1)
                    self.assertLessEqual(retained_payload, compact['copied_bytes'])
                    check_view(old_reader, old_view, old_bytes)
                    check_view(new_reader, new_view, new_bytes)
                    self.assertEqual(old_view['generation'], 0)
                    self.assertEqual(new_view['generation'], 0)
                    with Client(port) as after:
                        status = good(after.request('status'))
                        self.assertEqual((status['generation'], status['version']), (1, head))
                        window_start = head - WINDOW + 1
                        for version in range(window_start, head + 1):
                            check_version(after, version, history[version])
                        self.assertEqual(after.request('open_view', version=oldest_version)['error'],
                                         'version_unavailable')
                    good(old_reader.request('close_view', handle=old_view['handle']))
                    good(new_reader.request('close_view', handle=new_view['handle']))
                status = good(control.request('status'))
                self.assertEqual((status['active_views'], status['pending_segments']), (0, 0))
                self.assertEqual(list(service.root.glob('0-*.seg')), [])
                self.assertLessEqual(managed_bytes(service.root), 512 * 1024 * 1024)
                edit = [(10, 3, b'post-reclaim')]
                response = good(splice(control, head, edit))
                head = response['version']
                current = oracle(current, edit)

                def second_compact():
                    second_result['response'] = control.request('compact')

                second_result = {}
                worker = threading.Thread(target=second_compact)
                worker.start()
                service.drain_gates(('compact_before', 'compact_after'))
                worker.join(30)
                self.assertFalse(worker.is_alive())
                second = good(second_result['response'])
                self.assertEqual(second['generation'], 2)
                check_version(control, head, current)

    def test_sigkill_before_and_after_publish_with_four_committed_batches(self):
        for point in ('before_publish', 'after_publish'):
            with self.subTest(point=point):
                workspace = self.workspace()
                blocks = make_blocks(PRELOAD)
                gates = (['compact_before', 'compact_after'] if point == 'after_publish'
                         else ['compact_before'])
                with Service(workspace, gates={stage: True for stage in gates}) as service:
                    port = service.ready()
                    with Client(port) as control:
                        initial, head, version_history = preload(control, blocks)
                        batches = four_batches(64127 + 1)
                        history, current = apply_batches(
                            dict(version_history), head, initial, batches)
                        captured = {}

                        def run_compact():
                            captured['response'] = control.request('compact')

                        worker = threading.Thread(target=run_compact)
                        worker.start()
                        service.wait_gate('compact_before')
                        with Client(port) as editor:
                            version = head
                            for batch in batches:
                                good(splice(editor, version, batch))
                                version += 1
                            head = version
                        if point == 'before_publish':
                            self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                            worker.join(5)
                            expected_generation = 0
                        else:
                            service.release_gate('compact_before')
                            service.wait_gate('compact_after')
                            self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                            worker.join(5)
                            expected_generation = 1
                with Service(workspace) as service, Client(service.ready()) as client:
                    status = good(client.request('status'))
                    self.assertEqual(status['version'], head)
                    self.assertEqual(status['generation'], expected_generation)
                    window_start = head - WINDOW + 1
                    for version in range(window_start, head + 1):
                        check_version(client, version, history[version])
                    self.assertEqual(splice(client, head - 1, [(0, 0, b'stale')])['error'],
                                     'conflict')
                    next_edit = [(17, 5, b'after recovery')]
                    response = good(splice(client, head, next_edit))
                    self.assertEqual(response['version'], head + 1)
                    recovered = oracle(current, next_edit)
                    check_version(client, head + 1, recovered)
                    self.assertLessEqual(managed_bytes(service.root), 512 * 1024 * 1024)
                with Service(workspace) as service, Client(service.ready()) as client:
                    status = good(client.request('status'))
                    self.assertEqual((status['version'], status['generation']),
                                     (head + 1, expected_generation))
                    check_version(client, head + 1, recovered)


if __name__ == '__main__':
    unittest.main()
