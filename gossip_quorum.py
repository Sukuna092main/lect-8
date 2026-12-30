import argparse
import json
import random
import shlex
import socket
import socketserver
import threading
import uuid

HOST = '127.0.0.1'
NAMES = ('S1', 'S2', 'S3', 'S4', 'S5')
LIMIT = 1024 * 1024


def rpc(name, base, message, timeout=1):
    with socket.create_connection((HOST, base + NAMES.index(name) + 1), timeout) as sock:
        sock.sendall((json.dumps(message) + '\n').encode())
        line = sock.makefile('rb').readline(LIMIT)
        if not line:
            raise ConnectionError(f'{name} closed the connection')
        result = json.loads(line)
        if not result.get('ok'):
            raise ValueError(result.get('error', 'Invalid response'))
        return result


def rank(record):
    return (record['version_number'], record['writer']) if record else (0, '')


def validate_record(record):
    if not isinstance(record, dict):
        raise ValueError('Record must be an object')
    version = record.get('version_number')
    deleted = record.get('is_tombstone')
    writer = record.get('writer')
    if type(version) is not int or version < 1 or type(deleted) is not bool:
        raise ValueError('Invalid version or tombstone flag')
    if not isinstance(writer, str) or not 1 <= len(writer) <= 64:
        raise ValueError('Invalid writer ID')
    value = record.get('value')
    if (deleted and value is not None) or (not deleted and not isinstance(value, str)):
        raise ValueError('Invalid record value')


def validate_quorum(nr, nw):
    # Keep one configuration per key/experiment; read/write overlap must hold across clients too.
    if not (1 <= nr <= 5 and 1 <= nw <= 5 and nr + nw > 5 and 2 * nw > 5):
        raise ValueError('Require 1<=NR,NW<=5, NR+NW>5 and 2*NW>5')
    return nr, nw


class Node:
    def __init__(self, name, base, paused):
        self.name, self.base = name, base
        self.data = {}
        self.votes = {}
        self.lock = threading.RLock()
        self.enabled = not paused
        self.stop = threading.Event()

    def snapshot(self):
        # Note: exchanges full state snapshot; large stores can use digests/deltas.
        with self.lock:
            return {k: v.copy() for k, v in self.data.items() if k not in self.votes}

    def merge(self, state):
        if not isinstance(state, dict):
            raise ValueError('Gossip state must be an object')
        for key, record in state.items():
            if not key or len(key) > 128:
                raise ValueError('Invalid key')
            validate_record(record)
        with self.lock:
            for key, record in state.items():
                if key not in self.votes and rank(record) > rank(self.data.get(key)):
                    self.data[key] = record.copy()
                    print(f'[{self.name}] GOSSIP APPLY {key}={record}', flush=True)

    def sync(self, peer, manual=False):
        with self.lock:
            if not manual and not self.enabled:
                return
            state = self.snapshot()
        reply = rpc(peer, self.base, {'type': 'GOSSIP', 'state': state, 'manual': manual})
        with self.lock:
            if manual or self.enabled:
                self.merge(reply['state'])
        print(f'[{self.name}] PUSH-PULL with {peer}', flush=True)

    def gossip_loop(self):
        while not self.stop.wait(2):
            with self.lock:
                enabled = self.enabled
            if enabled:
                peer = random.choice([name for name in NAMES if name != self.name])
                try:
                    self.sync(peer)
                except (OSError, ValueError) as error:
                    print(f'[{self.name}] GOSSIP {peer} unavailable: {error}', flush=True)

    def handle(self, message):
        kind = message.get('type')
        with self.lock:
            if kind == 'STATE':
                key = message.get('key')
                record = self.data.get(key)
                return {'ok': True, 'record': record.copy() if record else None,
                        'gossip': self.enabled}
            if kind == 'CONTROL':
                if type(message.get('enabled')) is not bool:
                    raise ValueError('enabled must be boolean')
                self.enabled = message['enabled']
                return {'ok': True, 'gossip': self.enabled}
            if kind == 'GOSSIP':
                manual = message.get('manual') is True
                if not manual and not self.enabled:
                    raise ValueError('Gossip paused')
                self.merge(message.get('state'))
                return {'ok': True, 'state': self.snapshot()}
        if kind == 'SYNC':
            peer = message.get('peer')
            if peer not in NAMES or peer == self.name:
                raise ValueError('Choose a different replica')
            self.sync(peer, manual=True)
            return {'ok': True}
        key, owner = message.get('key'), message.get('owner')
        if not isinstance(key, str) or not 1 <= len(key) <= 128:
            raise ValueError('Key must contain 1..128 characters')
        if not isinstance(owner, str) or not 1 <= len(owner) <= 64:
            raise ValueError('Invalid vote owner')
        with self.lock:
            if kind == 'VOTE':
                # Note: exclusive votes serialize readers as well; shared read locks can improve throughput.
                granted = self.votes.get(key) in (None, owner)
                if granted:
                    self.votes[key] = owner
                record = self.data.get(key)
                return {'ok': True, 'granted': granted,
                        'record': record.copy() if granted and record else None}
            if kind == 'RELEASE':
                if self.votes.get(key) == owner:
                    self.votes.pop(key)
                return {'ok': True}
            if kind == 'STORE':
                if self.votes.get(key) != owner:
                    raise ValueError('No exclusive vote for this owner')
                record = message.get('record')
                validate_record(record)
                if record['writer'] != owner or rank(record) < rank(self.data.get(key)):
                    raise ValueError('Invalid or outdated write')
                if rank(record) == rank(self.data.get(key)) and record != self.data[key]:
                    raise ValueError('Conflicting payload for the same version')
                self.data[key] = record.copy()
                print(f'[{self.name}] STORE ACK {key}={record}', flush=True)
                return {'ok': True}
        raise ValueError('Unknown message type')


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(3)
        try:
            line = self.rfile.readline(LIMIT)
            if not line.endswith(b'\n'):
                raise ValueError('Incomplete or oversized message')
            message = json.loads(line)
            if not isinstance(message, dict):
                raise ValueError('Message must be an object')
            result = self.server.node.handle(message)
        except (ValueError, KeyError, TypeError) as error:
            result = {'ok': False, 'error': str(error)}
        except OSError:
            return
        try:
            self.wfile.write((json.dumps(result) + '\n').encode())
        except OSError:
            pass


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class Client:
    def __init__(self, base, nr, nw):
        self.base = base
        self.nr, self.nw = validate_quorum(nr, nw)
        self.order = list(NAMES)

    def operation(self, kind, key, value=None):
        needed = self.nr if kind == 'get' else self.nw
        owner = uuid.uuid4().hex
        attempted, votes = [], []
        try:
            for name in self.order:
                attempted.append(name)
                try:
                    reply = rpc(name, self.base, {'type': 'VOTE', 'key': key, 'owner': owner})
                    if reply['granted']:
                        votes.append((name, reply['record']))
                        print(f'[VOTE] {name}: version={rank(reply["record"])[0]}')
                    else:
                        print(f'[VOTE] {name}: BUSY')
                except (OSError, ValueError) as error:
                    print(f'[VOTE] {name}: unavailable: {error}')
                if len(votes) == needed:
                    break
            if len(votes) < needed:
                raise RuntimeError(f'QUORUM FAILED: got {len(votes)}, need {needed}; no STORE sent')
            latest = max((record for _, record in votes), key=rank)
            if kind == 'get':
                result = ('MISSING' if latest is None else
                          'DELETED' if latest['is_tombstone'] else repr(latest['value']))
                print(f'[READ] {key}: {result} | version={rank(latest)[0]}')
                return latest
            record = {'value': None if kind == 'delete' else value,
                      'version_number': rank(latest)[0] + 1,
                      'is_tombstone': kind == 'delete', 'writer': owner}
            acked = []
            for name, _ in votes:
                try:
                    rpc(name, self.base, {'type': 'STORE', 'key': key,
                                         'owner': owner, 'record': record})
                    acked.append(name)
                    print(f'[WRITE ACK] {name}: version={record["version_number"]}')
                except (OSError, ValueError) as error:
                    print(f'[WRITE] {name}: {error}')
            if len(acked) < needed:
                raise RuntimeError('WRITE OUTCOME UNKNOWN: some STORE requests may have applied')
            print(f'[WRITE COMMITTED] {key}={record} | ACKs={acked}')
            return record
        finally:
            for name in attempted:
                try:
                    rpc(name, self.base, {'type': 'RELEASE', 'key': key, 'owner': owner})
                except (OSError, ValueError):
                    pass


HELP = '''Commands:
  put KEY VALUE
  get KEY
  delete KEY
  status KEY
  quorum NR NW
  order S1 S2 S3 S4 S5
  gossip on|off
  sync SOURCE PEER
  help
  quit
Quote values containing spaces. Manual sync also works while gossip is paused.'''


def console(client):
    print(HELP)
    while True:
        try:
            parts = shlex.split(input('quorum> '))
            if not parts:
                continue
            command = parts[0]
            if parts == ['quit']:
                return
            if command == 'put' and len(parts) == 3:
                client.operation('put', parts[1], parts[2])
            elif command in ('get', 'delete') and len(parts) == 2:
                client.operation(command, parts[1])
            elif command == 'quorum' and len(parts) == 3:
                client.nr, client.nw = validate_quorum(int(parts[1]), int(parts[2]))
                print(f'[CONFIG] NR={client.nr}, NW={client.nw}')
            elif command == 'order' and len(parts) == 6 and set(parts[1:]) == set(NAMES):
                client.order = parts[1:]
                print('[ORDER]', client.order)
            elif command == 'status' and len(parts) == 2:
                for name in NAMES:
                    try:
                        print(name, rpc(name, client.base, {'type': 'STATE', 'key': parts[1]}))
                    except (OSError, ValueError) as error:
                        print(name, 'UNAVAILABLE:', error)
            elif command == 'gossip' and len(parts) == 2 and parts[1] in ('on', 'off'):
                for name in NAMES:
                    try:
                        reply = rpc(name, client.base, {'type': 'CONTROL', 'enabled': parts[1] == 'on'})
                        print(f'{name}: gossip={reply["gossip"]}')
                    except (OSError, ValueError) as error:
                        print(name, 'UNAVAILABLE:', error)
            elif command == 'sync' and len(parts) == 3:
                print(rpc(parts[1], client.base, {'type': 'SYNC', 'peer': parts[2]}, timeout=3))
            elif parts == ['help']:
                print(HELP)
            else:
                print('Invalid command. Type help.')
        except (ValueError, KeyError, RuntimeError, OSError) as error:
            print('ERROR:', error)
        except (EOFError, KeyboardInterrupt):
            return


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=NAMES + ('client',))
    parser.add_argument('--base', type=int, default=6000)
    parser.add_argument('--nr', type=int, default=3)
    parser.add_argument('--nw', type=int, default=3)
    parser.add_argument('--paused', action='store_true')
    args = parser.parse_args()
    if not 1 <= args.base <= 65530:
        parser.error('--base must be between 1 and 65530')
    if args.mode == 'client':
        console(Client(args.base, args.nr, args.nw))
        return
    port = args.base + NAMES.index(args.mode) + 1
    with Server((HOST, port), Handler) as server:
        node = Node(args.mode, args.base, args.paused)
        server.node = node
        thread = threading.Thread(target=node.gossip_loop, daemon=True)
        thread.start()
        print(f'[{args.mode}] LISTENING {HOST}:{port} | gossip={node.enabled}', flush=True)
        try:
            server.serve_forever()
        finally:
            node.stop.set()
            thread.join(timeout=2)


if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        pass
    except (OSError, ValueError) as error:
        print('ERROR:', error)
        raise SystemExit(1)
