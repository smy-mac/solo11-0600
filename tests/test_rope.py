import hashlib
import multiprocessing as mp
from pathlib import Path
import signal
import struct
import subprocess
import tempfile
import threading
import time
import unittest

from durable_byte_rope.wire import receive
from tests.support import Client, PYTHON, ROOT, Service, check_version, check_view, files, good, oracle, splice


def pin_worker(port, version, expected, pipe):
    with Client(port) as client:
        view = good(client.request('open_view', version=version))
        check_view(client, view, expected)
        pipe.send('pinned')
        while pipe.poll(12):
            action = pipe.recv()
            if action == 'read':
                check_view(client, view, expected)
                pipe.send('read')
            elif action == 'close':
                good(client.request('close_view', handle=view['handle']))
                pipe.send('closed')
                return
        raise TimeoutError('pin worker control deadline')


def result(pipe):
    if not pipe.poll(12):
        raise TimeoutError('worker response deadline')
    return pipe.recv()


class RopeTests(unittest.TestCase):
    def workspace(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        return Path(temp.name)

    def test_normal_illegal_and_limits(self):
        with Service(self.workspace()) as service, Client(service.ready()) as client:
            check_version(client, 0, b'')
            batch = [(0, 0, b'\0\xffabc'), (1, 2, b'x'), (4, 0, b'!')]
            expected = oracle(b'', batch)
            self.assertEqual(good(splice(client, 0, batch))['version'], 1)
            before = files(service.root)
            status = good(client.request('status'))
            for edits, code in [([(0, 1, b'new'), (20, 1, b'')], 'invalid'),
                                ([(True, 0, b'')], 'invalid'),
                                ([(0, 0, b'a' * (256 * 1024 + 1))], 'capacity')]:
                self.assertEqual(splice(client, 1, edits)['error'], code)
                self.assertEqual(files(service.root), before)
                self.assertEqual(good(client.request('status')), status)
                check_version(client, 1, expected)
            self.assertEqual(splice(client, 0, batch)['error'], 'conflict')
            self.assertEqual(client.request('splice', expected_version=1, edits=[
                {'offset': 0, 'delete_length': 0, 'insert_b64': 'YR=='}])['error'], 'invalid')
            handles = [good(client.request('open_view'))['handle'] for _ in range(16)]
            self.assertEqual(client.request('open_view')['error'], 'capacity')
            self.assertEqual(client.request('read', handle=handles[0], offset=3, length=20)['error'], 'invalid')
            self.assertEqual(good(client.request('read', handle=handles[0], offset=len(expected), length=0))['data_b64'], '')
            with Client(service.ready()) as other:
                self.assertEqual(other.request('read', handle=handles[0], offset=0, length=1)['error'], 'invalid_handle')
                other.socket.sendall(struct.pack('>I', 512 * 1024 + 1))
                self.assertEqual(receive(other.socket)['error'], 'frame_limit')
            lock = subprocess.run(PYTHON + ['-m', 'durable_byte_rope', 'serve', '--dir', str(service.root)],
                                  cwd=ROOT, capture_output=True, timeout=10)
            print(lock.stdout.decode(), lock.stderr.decode(), end='')
            self.assertNotEqual(lock.returncode, 0)
            self.assertIn('BlockingIOError', lock.stderr.decode())

    def test_concurrent_views_and_generation(self):
        workspace = self.workspace()
        with Service(workspace) as service, Client(service.ready()) as writer:
            blocks = [hashlib.shake_256(str(i).encode()).digest(256 * 1024) for i in range(17)]
            versions = [b'']
            for block in blocks:
                data = versions[-1]
                edit = [(len(data), 0, block)]
                good(splice(writer, len(versions) - 1, edit))
                versions.append(oracle(data, edit))
            old_segments = set(service.root.glob('0-*.seg'))
            self.assertGreaterEqual(len(old_segments), 2)
            with Client(service.ready()) as reader:
                view = good(reader.request('open_view'))
                offset = 15 * 256 * 1024 - 23
                data = good(reader.request('read', handle=view['handle'], offset=offset, length=47))
                from tests.support import b64
                self.assertEqual(data['data_b64'], b64(versions[17][offset:offset + 47]))
            workers = []
            ctx = mp.get_context('spawn')
            try:
                for version in (16, 17):
                    parent, child = ctx.Pipe()
                    worker = ctx.Process(target=pin_worker, args=(service.ready(), version, versions[version], child))
                    worker.start()
                    child.close()
                    workers.append((worker, parent))
                    self.assertEqual(result(parent), 'pinned')
                barrier = threading.Barrier(2, timeout=10)
                responses = []

                def race(value):
                    with Client(service.ready()) as connection:
                        barrier.wait()
                        response = splice(connection, 17, [(0, 0, value)])
                        responses.append((value, response))

                contenders = [threading.Thread(target=race, args=(value,)) for value in (b'A', b'B')]
                for thread in contenders:
                    thread.start()
                for thread in contenders:
                    thread.join(12)
                self.assertEqual(len(responses), 2)
                self.assertEqual([r['error'] for _, r in responses if not r['ok']], ['conflict'])
                winner = [value for value, r in responses if r['ok']][0]
                versions.append(oracle(versions[-1], [(0, 0, winner)]))
                for count in range(8):
                    edit = [(count, 2, bytes([count]))]
                    good(splice(writer, len(versions) - 1, edit))
                    versions.append(oracle(versions[-1], edit))
                self.assertEqual(writer.request('open_view', version=17)['error'], 'version_unavailable')
                for _, pipe in workers:
                    pipe.send('read')
                    self.assertEqual(result(pipe), 'read')
                compact = good(writer.request('compact'))
                self.assertEqual(compact['generation'], 1)
                self.assertEqual(compact['copied_bytes'], sum(map(len, versions[-8:])))
                self.assertEqual(compact['pinned_segments'], len(old_segments))
                for version in range(len(versions) - 8, len(versions)):
                    view = good(writer.request('open_view', version=version))
                    self.assertEqual(view['generation'], 1)
                    check_view(writer, view, versions[version])
                    good(writer.request('close_view', handle=view['handle']))
                for _, pipe in workers:
                    pipe.send('read')
                    self.assertEqual(result(pipe), 'read')
                    pipe.send('close')
                    self.assertEqual(result(pipe), 'closed')
                    if pipe is workers[0][1]:
                        self.assertTrue(all(path.exists() for path in old_segments))
                self.assertTrue(all(not path.exists() for path in old_segments))
                edit = [(123, 17, b'after compaction')]
                good(splice(writer, len(versions) - 1, edit))
                versions.append(oracle(versions[-1], edit))
            finally:
                for worker, pipe in workers:
                    pipe.close()
                    worker.join(2)
                    if worker.is_alive():
                        worker.kill()
                        worker.join(3)
                    self.assertEqual(worker.exitcode, 0)
        with Service(workspace) as service, Client(service.ready()) as reader:
            for version in range(len(versions) - 8, len(versions)):
                check_version(reader, version, versions[version])

    def test_sigkill_at_four_publication_boundaries(self):
        for stage in ('splice_before', 'splice_after', 'compact_before', 'compact_after'):
            with self.subTest(stage=stage):
                workspace = self.workspace()
                with Service(workspace) as service, Client(service.ready()) as client:
                    initial = [(0, 0, bytes(range(256)) * 9)]
                    previous = oracle(b'', initial)
                    good(splice(client, 0, initial))
                    edit = [(123, 18, b'\0new\xff'), (0, 2, b'AB')]
                    confirmed = oracle(previous, edit)
                    good(splice(client, 1, edit))
                edit = [(27, 6, b'\0at boundary\xff'), (3, 0, b'!')]
                with Service(workspace, stage) as service, Client(service.ready()) as client:
                    view = good(client.request('open_view', version=1))
                    with Client(service.ready()) as mutator:
                        from durable_byte_rope.wire import send
                        from tests.support import edits_wire
                        request = ({'op': 'splice', 'expected_version': 2, 'edits': edits_wire(edit)}
                                   if stage.startswith('splice') else {'op': 'compact'})
                        send(mutator.socket, request)
                        service.wait_until(service.marker.exists, stage)
                        check_view(client, view, previous)
                        self.assertEqual(service.stop(signal.SIGKILL), -signal.SIGKILL)
                        with self.assertRaises(EOFError):
                            receive(mutator.socket)
                head = 3 if stage == 'splice_after' else 2
                generation = int(stage == 'compact_after')
                expected = oracle(confirmed, edit) if head == 3 else confirmed
                with Service(workspace) as service, Client(service.ready()) as client:
                    status = good(client.request('status'))
                    self.assertEqual((status['version'], status['generation']), (head, generation))
                    self.assertEqual({p.name.split('-')[0] for p in service.root.glob('*.seg')}, {str(generation)})
                    check_version(client, 1, previous)
                    check_version(client, 2, confirmed)
                    check_version(client, head, expected)
                    result = splice(client, 2, edit) if head == 3 else None
                    if result is not None:
                        self.assertEqual(result['error'], 'conflict')
                    later = [(1, 1, b'after restart')]
                    good(splice(client, head, later))
                    check_version(client, head + 1, oracle(expected, later))

    def test_uncommitted_tails_and_committed_corruption(self):
        for damage in ('tails', 'wal', 'segment', 'checkpoint', 'head'):
            with self.subTest(damage=damage):
                workspace = self.workspace()
                data = b'\xff\0rope bytes'
                with Service(workspace) as service, Client(service.ready()) as client:
                    good(splice(client, 0, [(0, 0, data)]))
                    if damage == 'checkpoint':
                        good(client.request('compact'))
                    root = service.root
                intact = files(root)
                wal, segment = root / '0.wal', root / '0-0.seg'
                if damage == 'tails':
                    for path, prefix in [(wal, b'DBW1\0\0'), (segment, b'DBR1\0\0')]:
                        with path.open('ab') as file:
                            file.write(prefix)
                    self.assertNotEqual(files(root), intact)
                    with Service(workspace) as service, Client(service.ready()) as client:
                        self.assertEqual(files(root), intact)
                        check_version(client, 1, data)
                else:
                    path = {'wal': wal, 'segment': segment, 'checkpoint': root / '1.cp', 'head': root / 'HEAD'}[damage]
                    with path.open('r+b') as file:
                        file.seek(-1, 2)
                        value = file.read(1)
                        file.seek(-1, 2)
                        file.write(bytes([value[0] ^ 1]))
                    damaged = files(root)
                    with Service(workspace) as service:
                        deadline = time.monotonic() + 8
                        while service.reap() is None and time.monotonic() < deadline:
                            time.sleep(.01)
                        self.assertEqual(service.status, 1)
                        self.assertIn(path.name, service.err.read_text())
                        self.assertIn('checksum', service.err.read_text())
                        self.assertEqual(service.out.read_text(), '')
                    self.assertEqual(files(root), damaged)
