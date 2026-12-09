import array
import base64
import errno
import hashlib
import json
import multiprocessing
import shutil
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time

from durable_byte_rope.wire import Client as TCPClient

ROOT = Path(__file__).resolve().parents[1]
EXECUTABLE = sys.executable or shutil.which('python3') or os.readlink('/proc/self/exe')
PYTHON = [EXECUTABLE, '-B']
multiprocessing.set_executable(EXECUTABLE)

def transport():
    try:
        with socket.socket() as probe:
            probe.bind(('127.0.0.1', 0))
            probe.listen()
    except OSError as exc:
        if exc.errno not in (errno.EPERM, errno.EACCES):
            raise
        return 'unix_socketpair_test_listener'
    return 'tcp_loopback'


class PairSocket(socket.socket):
    def sendall(self, data):
        rest = memoryview(data)
        deadline = time.monotonic() + self.gettimeout()
        while rest:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError('test socket write deadline')
            self.settimeout(remaining)
            count = self.sendmsg([rest])
            if not count:
                raise EOFError('test socket closed')
            rest = rest[count:]

    def recv_into(self, buffer):
        return self.recvmsg_into([buffer])[0]


class PairEndpoint:
    def __init__(self, channel):
        self.channel = channel

    def connect(self):
        client, server = socket.socketpair()
        try:
            self.channel.sendmsg([b'C'], [(socket.SOL_SOCKET, socket.SCM_RIGHTS,
                                         array.array('i', [server.fileno()]))])
        except BaseException:
            client.close()
            raise
        finally:
            server.close()
        return PairSocket(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=client.detach())


class Client(TCPClient):
    def __init__(self, endpoint):
        if isinstance(endpoint, PairEndpoint):
            self.socket = endpoint.connect()
        else:
            super().__init__(endpoint)


class PairListener:
    def __init__(self, fd):
        self.channel = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM, 0, fileno=fd)

    def getsockname(self):
        return ('test-socketpair', 0)

    def accept(self):
        _, ancillary, _, _ = self.channel.recvmsg(1, socket.CMSG_SPACE(array.array('i').itemsize))
        for level, kind, payload in ancillary:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                descriptors = array.array('i')
                descriptors.frombytes(payload)
                return PairSocket(socket.AF_UNIX, socket.SOCK_STREAM, 0, fileno=descriptors[0]), None
        raise RuntimeError('missing test connection descriptor')

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.channel.close()


TEST_ENTRY = """
import os, sys, time
from durable_byte_rope.__main__ import main
from tests.support import PairListener
fd = int(sys.argv.pop(1))
mode = sys.argv.pop(1)
stage_or_stages = sys.argv.pop(1)
marker = sys.argv.pop(1)
pause_limit = int(sys.argv.pop(1))
pause_stages = set(stage_or_stages.split(',')) if mode == 'pause' else set()
stage_to_stop = stage_or_stages if mode == 'kill' else ''
pause_count = 0
def barrier(stage):
    global pause_count
    if mode == 'pause':
        if stage in pause_stages and pause_count < pause_limit:
            pause_count += 1
            with open(marker, 'x') as output:
                output.write(stage)
            resume = marker + '.resume'
            deadline = time.monotonic() + 300
            while not os.path.exists(resume):
                if time.monotonic() > deadline:
                    raise RuntimeError('fault controller failed to resume ' + stage)
                time.sleep(0.01)
            os.unlink(marker)
    elif stage == stage_to_stop:
        with open(marker, 'x') as output:
            output.write(stage)
        time.sleep(20)
        raise RuntimeError('fault controller failed to kill at ' + stage)
sys.exit(main(barrier, None if fd < 0 else lambda: PairListener(fd)))
"""


def b64(data):
    return base64.b64encode(data).decode('ascii')


def edits_wire(edits):
    return [{'offset': offset, 'delete_length': delete, 'insert_b64': b64(data)}
            for offset, delete, data in edits]


def splice(client, version, edits):
    return client.request('splice', expected_version=version, edits=edits_wire(edits))


def oracle(data, edits):
    for offset, delete, insertion in edits:
        data = data[:offset] + insertion + data[offset + delete:]
    return data


def good(response):
    if response.get('ok') is not True:
        raise AssertionError(response)
    return response


def check_view(client, view, expected):
    if view['length'] != len(expected):
        raise AssertionError((view['length'], len(expected)))
    for offset in range(0, len(expected) + 1, 256 * 1024):
        read = good(client.request('read', handle=view['handle'], offset=offset,
                                   length=min(256 * 1024, len(expected) - offset)))
        if base64.b64decode(read['data_b64']) != expected[offset:offset + 256 * 1024]:
            raise AssertionError(f'wrong bytes at version {view["version"]}, offset {offset}')
        if read['generation'] != view['generation']:
            raise AssertionError('view generation drift')


def check_version(client, version, data):
    view = good(client.request('open_view', version=version))
    check_view(client, view, data)
    good(client.request('close_view', handle=view['handle']))


def files(root):
    result = {}
    for path in root.iterdir():
        if path.name != 'LOCK':
            with path.open('rb') as file:
                result[path.name] = hashlib.file_digest(file, 'sha256').hexdigest()
    return result



class Service:
    def __init__(self, workspace, stage=None, pause=False, pause_stages=(), pause_limit=10 ** 9):
        self.workspace = Path(workspace)
        self.root = self.workspace / 'data'
        self.marker = self.workspace / 'barrier'
        self.resume = self.workspace / 'barrier.resume'
        self.marker.unlink(missing_ok=True)
        self.resume.unlink(missing_ok=True)
        self.transport = transport()
        self.endpoint = None
        channel = None
        if self.transport != 'tcp_loopback':
            parent, channel = socket.socketpair(socket.AF_UNIX, socket.SOCK_DGRAM)
            parent.settimeout(10)
            self.endpoint = PairEndpoint(parent)
        fd = channel.fileno() if channel else -1
        mode = 'pause' if pause else 'kill'
        stage_arg = ','.join(pause_stages) if pause else (stage or '')
        serve_args = ['serve', '--dir', str(self.root), '--port', '0']
        if not pause and stage is None and fd < 0:
            command = PYTHON + ['-m', 'durable_byte_rope'] + serve_args
        else:
            command = (PYTHON + ['-c', TEST_ENTRY, str(fd), mode, stage_arg, str(self.marker),
                                 str(pause_limit)] + serve_args)
        self.out = self.workspace / 'service.stdout'
        self.err = self.workspace / 'service.stderr'
        try:
            with self.out.open('wb') as out, self.err.open('wb') as err:
                self.process = subprocess.Popen(command, cwd=ROOT, stdout=out, stderr=err,
                                                pass_fds=(fd,) if channel else ())
        finally:
            if channel:
                channel.close()
        self.pid = self.process.pid
        self.status = None
        self.usage = None
        print(f'service PID {self.pid} stage={stage or "normal"} transport={self.transport}', flush=True)

    def reap(self):
        if self.status is None:
            pid, status, usage = os.wait4(self.pid, os.WNOHANG)
            if pid:
                self.status = self.process.returncode = os.waitstatus_to_exitcode(status)
                self.usage = usage
        return self.status

    def wait_until(self, predicate, phase, timeout=12):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            if self.reap() is not None:
                break
            time.sleep(.01)
        raise AssertionError(f'PID {self.pid} failed at {phase}: {self.err.read_text()}')

    def wait_paused(self):
        self.wait_until(self.marker.exists, 'controlled pause')

    def resume_barrier(self):
        self.resume.touch()
        self.wait_until(lambda: self.reap() is not None or not self.marker.exists(), 'resume')
        self.resume.unlink(missing_ok=True)

    def ready(self):
        self.wait_until(lambda: '\n' in self.out.read_text(), 'startup')
        record = json.loads(self.out.read_text().splitlines()[0])
        if record['pid'] != self.pid or Path(record['module']).resolve().parent != ROOT / 'durable_byte_rope':
            raise AssertionError(record)
        return self.endpoint or record['port']

    def stop(self, sig=signal.SIGTERM):
        if self.reap() is None:
            os.kill(self.pid, sig)
            deadline = time.monotonic() + 5
            while self.reap() is None and time.monotonic() < deadline:
                time.sleep(.01)
            if self.status is None:
                os.kill(self.pid, signal.SIGKILL)
                _, status, self.usage = os.wait4(self.pid, 0)
                self.status = self.process.returncode = os.waitstatus_to_exitcode(status)
        return self.status

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.stop()
        if self.endpoint:
            self.endpoint.channel.close()
        print(f'PID {self.pid} exit={self.status} stdout={self.out.read_text()!r} '
              f'stderr={self.err.read_text()!r}', flush=True)
