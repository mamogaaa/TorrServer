"""Check cancellation over real HTTP and BitTorrent connections on isolated QA.

python3 -B tools/stream_cancel.py --qa 192.168.3.236
Creates a fresh 16 MiB private fixture. Requires disabled discovery, a paused
background queue, ResponsiveMode and the deadline scheduler. No cache purge.
"""
import argparse
import hashlib
import http.client
import json
import os
import socket
import struct
import threading
import time
from contextlib import ExitStack

from stream_stall import encode, message, read

UNIT = 1 << 20
COUNT = 16
PREFIX = 128 << 10


def require(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def data(i):
    # A different pattern for each piece catches a seek to the wrong offset.
    return (bytes([i]) + bytes(range(255))) * (UNIT // 256)


class GatedSeed:
    """Hold only a selected block per piece. Continue servicing other requests."""

    def __init__(self, sock, digest):
        self.sock = sock
        self.lock = threading.Lock()
        self.gates = {1: 0, 3: PREFIX, 5: 0, 9: 0, 11: 0}
        self.blocked = {}
        self.cancels = {}
        self.error = None
        self.pieces = [data(i) for i in range(COUNT)]
        sock.sendall(b'\x13BitTorrent protocol' + bytes(8) + digest + os.urandom(20))
        require(read(sock, 68)[28:48] == digest, 'wrong swarm')
        sock.sendall(message(b'\x05' + b'\xff'*(COUNT//8)) + message(b'\x01'))
        threading.Thread(target=self.serve, daemon=True).start()

    def send(self, packet):
        i, off, size = struct.unpack('!III', packet[1:])
        block = self.pieces[i][off:off+size]
        self.sock.sendall(message(b'\x07' + packet[1:9] + block))

    def serve(self):
        try:
            while True:
                n, = struct.unpack('!I', read(self.sock, 4))
                require(n < UNIT, 'invalid message size')
                packet = read(self.sock, n)
                if packet[:1] not in (b'\x06', b'\x08'):
                    continue
                i, off, size = struct.unpack('!III', packet[1:])
                require(i < COUNT and 0 < size <= 16384 and off+size <= UNIT, 'invalid block')
                with self.lock:
                    if packet[0] == 8:
                        if i in self.blocked and self.blocked[i][1:] == packet[1:]:
                            self.cancels[i] = time.monotonic()
                            del self.blocked[i]
                    elif self.gates.get(i) == off:
                        self.blocked[i] = packet
                    else:
                        self.send(packet)
        except Exception as exc:
            self.error = exc

    def snapshot(self):
        with self.lock:
            if self.error is not None:
                raise RuntimeError('peer failed') from self.error
            return set(self.blocked), dict(self.cancels)

    def release(self, i):
        with self.lock:
            del self.gates[i]
            if i in self.blocked:
                self.send(self.blocked.pop(i))


def pending(state, index):
    return (state.get('Pending') or {}).get(str(index), 0)


def demand(state, index):
    return (state.get('Plan') or {}).get(str(index), {})


def readers(state):
    return {r['ID']: r['Reader'] for r in state.get('Readers') or []}


def live(state, index):
    plan = demand(state, index)
    return (plan.get('Priority') == 5 and pending(state, index) > 0
            and readers(state).get(plan.get('Owner')) == index)


def until(peek, ready, seconds, reason):
    end = time.monotonic() + seconds
    while True:
        state = peek()
        if ready(state):
            return state
        if time.monotonic() >= end:
            raise RuntimeError(f'{reason}: readers={readers(state)} plan={state.get("Plan")} '
                               f'pending={state.get("Pending")}')
        time.sleep(.01)


def exercise(connect, path, peek, seed, a, b, limit_ms, check_http):
    shared = a == b
    prefix = PREFIX if a == 3 else 0
    mode = 'shared' if shared else 'mid_body' if prefix else 'before_data'

    def open_range(stack, i, sid, generation):
        c = connect()
        stack.callback(c.close)
        headers = {'Range': f'bytes={i*UNIT}-{(i+1)*UNIT-1}', 'Connection': 'close'}
        c.request('GET', f'{path}&sid={mode}-{sid}&generation={generation}', headers=headers)
        return c

    def verify(c, i, size=UNIT):
        with c.getresponse() as r:
            require(r.status == 206, f'status {r.status}')
            want = f'bytes {i*UNIT}-{(i+1)*UNIT-1}/{COUNT*UNIT}'
            require(r.getheader('Content-Range') == want, 'incorrect Content-Range')
            require(r.read(size) == data(i)[:size], 'wrong bytes')

    with ExitStack() as stack:
        before = peek()
        first = open_range(stack, a, 'viewer-a', 1)
        snap = until(peek, lambda s: live(s, a) and a in seed.snapshot()[0],
                     5, 'first request did not stall')
        old_id = demand(snap, a)['Owner']
        second = open_range(stack, b, 'viewer-b', 1)
        snap = until(peek, lambda s: len(readers(s)) == 2 and live(s, a) and live(s, b)
                     and {a, b} <= seed.snapshot()[0], 5, 'missing concurrent demand')
        other_id, = set(readers(snap)) - {old_id}
        require(readers(snap)[other_id] == b, 'wrong parallel head')
        require(not ({a, b} & seed.snapshot()[1].keys()), 'unexpected early cancel')
        if prefix:
            # Close the response itself, not just HTTPConnection. The response owns
            # the socket after Python receives the Connection: close header.
            response = stack.enter_context(first.getresponse())
            want = f'bytes {a*UNIT}-{(a+1)*UNIT-1}/{COUNT*UNIT}'
            require(response.status == 206 and response.getheader('Content-Range') == want
                    and response.read(prefix) == data(a)[:prefix],
                    'missing first prefix')
        start = time.monotonic()
        if prefix:
            response.close()
        first.close()

        def stopped(state):
            blocked, cancels = seed.snapshot()
            require(readers(state).get(other_id) == b and live(state, b)
                    and b in blocked and b not in cancels, 'second viewer lost demand')
            if old_id in readers(state) or demand(state, b)['Owner'] != other_id:
                return False
            return shared or (not demand(state, a) and not pending(state, a)
                              and a not in blocked and a in cancels)

        until(peek, stopped, 2, 'disconnect retained demand')
        elapsed = (time.monotonic()-start)*1000
        cancel = seed.snapshot()[1].get(a)
        require(elapsed <= limit_ms, f'{mode} cancellation took {elapsed:.1f} ms')
        # Allow a queued CANCEL to cross the wire before releasing the held block.
        # This observation window is deliberately excluded from cleanup_ms.
        time.sleep(.075)
        require(stopped(peek()), 'demand reappeared')
        seed.release(b)
        verify(second, b)
        until(peek, lambda s: not readers(s) and not s.get('Plan'), 2, 'second reader leaked')
        if not shared:
            seed.release(a)
        verify(open_range(stack, a, 'viewer-a', 2), a)
        after = until(peek, lambda s: not readers(s) and not s.get('Plan')
                      and not s.get('Pending'), 2, 'return leaked demand')
        stats = {k: after[k]-before[k] for k in before if k.startswith('HTTP')}
        if check_http:
            require(stats.get('HTTPCancelled') == 1 and stats.get('HTTPCompleted') == 2
                    and stats.get('HTTPSentBytes') == 2*UNIT+prefix
                    and all(stats.get(k) == 0 for k in
                            ['HTTPTimeouts', 'HTTPReadErrors', 'HTTPWriteErrors']),
                    f'bad HTTP accounting: {stats}')
        print(json.dumps(dict(mode=mode, prefix=prefix, cleanup_ms=round(elapsed, 2),
                              wire_cancel_ms=round((cancel-start)*1000, 2) if cancel else None,
                              survivor_bytes=UNIT, return_bytes=UNIT, http=stats)), flush=True)


def run(host, port, http_port=80, limit_ms=250, check_http=False):
    def connect():
        return http.client.HTTPConnection(host, http_port, timeout=6)

    def request(path, data, mime='application/json'):
        with ExitStack() as stack:
            conn = connect()
            stack.callback(conn.close)
            conn.request('POST', path, body=data, headers={'Content-Type': mime})
            with conn.getresponse() as r:
                require(r.status == 200, f'{path}: status {r.status}')
                return json.load(r)

    cfg = request('/settings', b'{"action":"get"}')
    require(cfg['DisableDHT'] and cfg['DisablePEX'] and not cfg['RetrackersMode']
            and cfg['ResponsiveMode'] and cfg['PeersListenPort'] == port, 'not isolated QA')
    with ExitStack() as stack:
        conn = connect()
        stack.callback(conn.close)
        conn.request('GET', '/hybrid')
        with conn.getresponse() as r:
            state = json.load(r)
        require(state['HostPaused'] and state['Online'], 'pause background on online QA')
        require(not any(x['Readers'] or x['Probes'] for x in (state.get('Items') or {}).values()),
                'QA is in use')
    pieces = b''.join(hashlib.sha1(data(i)).digest() for i in range(COUNT))
    info = encode({b'length': UNIT*COUNT, b'name': b'cancel-'+os.urandom(6).hex().encode()+b'.mkv',
                   b'piece length': UNIT, b'pieces': pieces, b'private': 1})
    digest = hashlib.sha1(info).digest()
    form = (b'--qaBoundary\r\nContent-Disposition: form-data; name="file"; filename="qa.torrent"'
            b'\r\nContent-Type: application/x-bittorrent\r\n\r\nd4:info' + info + b'e\r\n--qaBoundary--\r\n')
    result = request('/torrent/upload', form, 'multipart/form-data; boundary=qaBoundary')
    require(result['hash'] == digest.hex(), 'wrong fixture')

    def peek():
        snap = request('/cache', json.dumps({'action': 'peek', 'hash': digest.hex()}).encode())
        require(snap.get('Strategy') == 'deadline', 'deadline planner inactive')
        return snap

    path = '/stream?index=1&play&intent=playback&link=' + digest.hex()
    with socket.create_connection((host, port), timeout=12) as sock:
        seed = GatedSeed(sock, digest)
        for a, b in [(1, 9), (3, 11), (5, 5)]:
            exercise(connect, path, peek, seed, a, b, limit_ms, check_http)
    print('PASS disconnect, wire cancellation, independent and shared demand, return')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--qa', required=True)
    parser.add_argument('--port', type=int, default=18871)
    parser.add_argument('--http-port', type=int, default=80)
    parser.add_argument('--limit-ms', type=int, default=250)
    parser.add_argument('--check-http', action='store_true',
                        help='also validate HTTP cancellation and byte counters')
    args = parser.parse_args()
    run(args.qa, args.port, args.http_port, args.limit_ms, args.check_http)
