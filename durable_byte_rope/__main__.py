import argparse
import base64
import json
import os
import secrets
import socket
import sys
import threading
import traceback

from .store import CHUNK, LENGTH, Corrupt, Reject, Store, integer
from .wire import FRAME, Client, decode_bytes, receive, send


def error(exc):
    return {'ok': False, 'error': exc.code, 'message': str(exc)}


# Alternative names accepted for the recovery-point operations. The canonical
# wire names are the recovery_point ones documented in README.md.
OP_ALIASES = {'create_snapshot': 'create_recovery_point',
               'restore_snapshot': 'restore_recovery_point',
               'delete_snapshot': 'delete_recovery_point',
               'list_snapshots': 'list_recovery_points'}


def dispatch(store, views, request):
    if not isinstance(request, dict):
        raise Reject('invalid', 'expected a JSON object')
    op = request.get('op')
    if isinstance(op, str) and op in OP_ALIASES:
        op = OP_ALIASES[op]
    schemas = {'status': set(), 'splice': {'expected_version', 'edits'}, 'compact': set(),
               'read': {'handle', 'offset', 'length'}, 'close_view': {'handle'},
               'create_recovery_point': {'name', 'expected_version'},
               'restore_recovery_point': {'name', 'expected_version'},
               'delete_recovery_point': {'name'},
               'list_recovery_points': set()}
    fields = request.keys() - {'op'}
    if not isinstance(op, str) or (fields not in (set(), {'version'}) if op == 'open_view'
                                   else op not in schemas or fields != schemas[op]):
        raise Reject('invalid', 'unknown operation or unexpected fields')
    if op == 'status':
        return store.status()
    if op == 'list_recovery_points':
        return {'recovery_points': store.list_recovery_points()}
    if op == 'open_view':
        version, view = store.open_view(integer(request['version']) if 'version' in request else None)
        handle = secrets.token_hex(16)
        views[handle] = view
        return {'handle': handle, 'version': version, 'length': view.length, 'generation': view.generation}
    if op in ('read', 'close_view'):
        handle = request['handle']
        if not isinstance(handle, str) or handle not in views:
            raise Reject('invalid_handle', 'unknown view on this connection')
        if op == 'close_view':
            store.close_view(views.pop(handle))
            return {}
        offset = integer(request['offset'], LENGTH)
        length = integer(request['length'], CHUNK)
        view = views[handle]
        return {'data_b64': base64.b64encode(store.read(view, offset, length)).decode('ascii'),
                'generation': view.generation}
    if op == 'splice':
        expected = integer(request['expected_version'])
        raw = request['edits']
        if not isinstance(raw, list) or not 1 <= len(raw) <= 16:
            raise Reject('invalid', 'expected 1 to 16 edits')
        edits = []
        total = 0
        for item in raw:
            if not isinstance(item, dict) or item.keys() != {'offset', 'delete_length', 'insert_b64'}:
                raise Reject('invalid', 'unexpected edit fields')
            offset = integer(item['offset'], LENGTH)
            delete = integer(item['delete_length'], LENGTH)
            payload = decode_bytes(item['insert_b64'])
            total += len(payload)
            if total > CHUNK:
                raise Reject('capacity', 'batch insert budget exceeded')
            edits.append((offset, delete, payload))
        mutation = lambda: store.splice(expected, edits)
    elif op == 'compact':
        mutation = store.compact
    elif op == 'create_recovery_point':
        rp_name = request['name']
        rp_expected = integer(request['expected_version'])
        mutation = lambda: store.create_recovery_point(rp_name, rp_expected)
    elif op == 'restore_recovery_point':
        rp_name = request['name']
        rp_expected = integer(request['expected_version'])
        mutation = lambda: store.restore_recovery_point(rp_name, rp_expected)
    else:  # delete_recovery_point
        rp_name = request['name']
        mutation = lambda: store.delete_recovery_point(rp_name)
    if not store.pending.acquire(blocking=False):
        raise Reject('busy', 'mutation channel full')
    try:
        if not store.mutator.acquire(timeout=10):
            raise Reject('busy', 'mutation queue deadline exceeded')
        try:
            try:
                return mutation()
            except Reject:
                raise
            except Exception:
                fatal()
        finally:
            store.mutator.release()
    finally:
        store.pending.release()


def fatal():
    traceback.print_exc()
    sys.stderr.flush()
    os._exit(1)


def session(store, peer, slots):
    views = {}
    try:
        with peer:
            while True:
                try:
                    try:
                        request = receive(peer)
                    except Reject as exc:
                        send(peer, error(exc))
                        return
                    try:
                        response = {'ok': True, **dispatch(store, views, request)}
                    except Reject as exc:
                        response = error(exc)
                    except Exception:
                        fatal()
                    send(peer, response)
                except (OSError, EOFError):
                    return
    finally:
        try:
            for view in views.values():
                store.close_view(view)
        except Exception:
            fatal()
        finally:
            slots.release()


def serve(root, port, barrier, listener_factory=None):
    store = Store(root, barrier)
    slots = threading.BoundedSemaphore(8)
    with (listener_factory() if listener_factory else socket.socket()) as listener:
        if listener_factory is None:
            listener.bind(('127.0.0.1', port))
            listener.listen(8)
        print(json.dumps({'port': listener.getsockname()[1], 'pid': os.getpid(),
                          'module': os.path.realpath(__file__)}), flush=True)
        while True:
            peer, _ = listener.accept()
            if slots.acquire(blocking=False):
                threading.Thread(target=session, args=(store, peer, slots), daemon=True).start()
            else:
                with peer:
                    try:
                        peer.settimeout(0.1)
                        peer.sendall(b'\x00\x00\x00\x1b{"ok":false,"error":"busy"}')
                    except OSError:
                        pass


def main(barrier=lambda stage: None, listener_factory=None):
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest='command', required=True)
    server = sub.add_parser('serve')
    server.add_argument('--dir', required=True)
    server.add_argument('--port', type=int, default=0)
    client = sub.add_parser('client')
    client.add_argument('--port', type=int, required=True)
    client.add_argument('request_file', nargs='?')
    args = parser.parse_args()
    if not 0 <= args.port <= 65535:
        parser.error('port outside 0–65535')
    try:
        if args.command == 'serve':
            serve(args.dir, args.port, barrier, listener_factory)
        else:
            source = open(args.request_file, 'rb') if args.request_file else sys.stdin.buffer
            try:
                with Client(args.port) as connection:
                    while line := source.readline(FRAME + 2):
                        if len(line.rstrip(b'\r\n')) > FRAME:
                            raise Reject('frame_limit', 'input line exceeds limit')
                        if line.strip():
                            send(connection.socket, json.loads(line.decode('utf-8')))
                            print(json.dumps(receive(connection.socket)), flush=True)
            finally:
                if args.request_file:
                    source.close()
    except (Corrupt, OSError, EOFError, ValueError, Reject) as exc:
        print(f'{type(exc).__name__}: {exc}', file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
