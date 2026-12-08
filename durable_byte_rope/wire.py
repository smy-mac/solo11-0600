"""Length-delimited JSON over a loopback TCP connection."""
import base64
import binascii
import json
import socket
import struct
import time

from .store import Reject, encode

FRAME = 512 * 1024
TIMEOUT = 15


def exact(sock, size, deadline):
    buffer = bytearray(size)
    rest = memoryview(buffer)
    while rest:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('frame deadline')
        sock.settimeout(remaining)
        count = sock.recv_into(rest)
        if count == 0:
            raise EOFError('connection closed')
        rest = rest[count:]
    return buffer


def receive(sock):
    deadline = time.monotonic() + TIMEOUT
    size, = struct.unpack('>I', exact(sock, 4, deadline))
    if not 0 < size <= FRAME:
        raise Reject('frame_limit', 'invalid frame length')
    try:
        return json.loads(exact(sock, size, deadline).decode('utf-8'))
    except (ValueError, RecursionError) as exc:
        raise Reject('invalid', 'invalid UTF-8 JSON') from exc


def send(sock, value):
    payload = encode(value)
    if len(payload) > FRAME:
        raise Reject('frame_limit', 'outgoing frame exceeds limit')
    sock.settimeout(TIMEOUT)
    sock.sendall(struct.pack('>I', len(payload)) + payload)


def decode_bytes(value):
    if not isinstance(value, str):
        raise Reject('invalid', 'expected Base64 string')
    try:
        data = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise Reject('invalid', 'invalid Base64') from exc
    if base64.b64encode(data).decode('ascii') != value:
        raise Reject('invalid', 'Base64 must use canonical padding and bits')
    return data


def edit_message(offset, delete_length, data):
    return {'offset': offset, 'delete_length': delete_length,
            'insert_b64': base64.b64encode(data).decode('ascii')}


class Client:
    def __init__(self, port):
        self.socket = socket.create_connection(('127.0.0.1', port), timeout=TIMEOUT)

    def request(self, op, **fields):
        send(self.socket, {'op': op, **fields})
        return receive(self.socket)

    def splice(self, expected_version, edits):
        return self.request('splice', expected_version=expected_version,
                            edits=[edit_message(offset, delete, data)
                                   for offset, delete, data in edits])

    def commit_group(self, expected_version, batches, op='commit_group'):
        """Submit 1–4 ordered batches (each a list of (offset, delete, bytes))."""
        return self.request(op, expected_version=expected_version,
                            batches=[[edit_message(offset, delete, data)
                                      for offset, delete, data in batch]
                                     for batch in batches])

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.socket.close()
