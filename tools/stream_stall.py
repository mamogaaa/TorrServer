"""Integration check for an isolated hybrid test instance with a fixed TCP port.

Start QA with DHT, retrackers and PEX disabled and ResponsiveMode enabled.
Creates one small private test torrent. The two peers have no listening sockets.
Use --baseline on older builds to record their original retry time.
"""
import argparse
import collections
import hashlib
import json
import os
import socket
import struct
import threading
import time
import urllib.request as http
from contextlib import ExitStack


def encode(value):
    if isinstance(value, int):
        return b'i%de' % value
    if isinstance(value, bytes):
        return b'%d:' % len(value) + value
    return b'd' + b''.join(encode(k) + encode(value[k]) for k in sorted(value)) + b'e'


def read(sock, n):
    data = bytearray()
    while len(data) < n:
        part = sock.recv(n - len(data))
        if not part:
            raise EOFError
        data.extend(part)
    return bytes(data)


def message(payload):
    return struct.pack('!I', len(payload)) + payload


UNIT = 1 << 20
DATA = bytes(range(251)) * (UNIT // 251 + 1)
DATA = DATA[:UNIT]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('server', help='QA hostname or IPv4 address')
    parser.add_argument('port', type=int, help='BitTorrent TCP port')
    parser.add_argument('--baseline', action='store_true')
    parser.add_argument('--adjacent', action='store_true',
                        help='stall all four consecutive blocks in each read')
    args = parser.parse_args()
    offsets = range(256 << 10, (256 << 10) + (65536 if args.adjacent else 1), 16384)
    base = 'http://' + args.server
    settings = json.load(http.urlopen(base + '/settings', b'{"action":"get"}', timeout=5))
    assert settings['DisableDHT'] and settings['DisablePEX'] and settings['RetrackersMode'] == 0
    assert settings['ResponsiveMode'] and settings['PeersListenPort'] == args.port
    info = encode({b'length': 8*UNIT, b'name': b'test-' + os.urandom(6).hex().encode() + b'.mp4',
                   b'piece length': UNIT, b'pieces': hashlib.sha1(DATA).digest()*8, b'private': 1})
    digest = hashlib.sha1(info).digest()
    body = (b'--qaBoundary\r\nContent-Disposition: form-data; name="file"; filename="qa.torrent"'
            b'\r\nContent-Type: application/x-bittorrent\r\n\r\nd4:info' + info + b'e\r\n--qaBoundary--\r\n')
    req = http.Request(base + '/torrent/upload', body,
                       {'Content-Type': 'multipart/form-data; boundary=qaBoundary'})
    assert json.load(http.urlopen(req, timeout=6))['hash'] == digest.hex()
    url = base + '/stream?index=1&play&intent=seek&sid=test&link=' + digest.hex()
    pending = collections.defaultdict(list)
    lock = threading.Lock()
    offset = 256 << 10

    def serve(sock, peer):
        try:
            while True:
                n, = struct.unpack('!I', read(sock, 4))
                assert n < UNIT
                packet = read(sock, n)
                if packet[:1] != b'\x06':
                    continue
                i, start, size = struct.unpack('!III', packet[1:])
                assert i < 8 and 0 < size <= 16384 and start + size <= UNIT
                if i and start in offsets:
                    with lock:
                        pending[i, start].append((peer, time.monotonic()))
                        if len(pending[i, start]) == 1:
                            continue  # Simulate one stalled request, keep serving subsequent blocks.
                sock.sendall(message(b'\x07' + packet[1:9] + DATA[start:start+size]))
        except (OSError, EOFError):
            return

    with ExitStack() as stack:
        for i in range(4 if args.adjacent else 2):
            s = stack.enter_context(socket.create_connection((args.server, args.port), timeout=5))
            s.sendall(b'\x13BitTorrent protocol' + bytes(8) + digest + os.urandom(20))
            assert read(s, 68)[28:48] == digest
            s.sendall(message(b'\x05\xff') + message(b'\x01'))
            threading.Thread(target=serve, args=(s, i), daemon=True).start()
        times = []
        for i in range(5 if args.baseline else 6):
            pos = i * UNIT + offset
            target = url if i < 5 else url.replace("intent=seek", "intent=probe")
            request = http.Request(target + '&generation=' + str(i),
                                   headers={'Range': 'bytes=%d-%d' % (pos, pos + 65535)})
            with http.urlopen(request, timeout=8) as response:
                assert response.status == 206 and response.read() == DATA[offset:offset+65536]
            if i:
                for start in offsets:
                    with lock:
                        (a, t1), (b, t2) = pending[i, start]
                    assert a != b
                    times.append(round((t2 - t1)*1000))
        if args.baseline:
            print('Time to second peer for blocked bytes (ms)', times)
            return
        probe = min(times[-len(offsets):])
        del times[-len(offsets):]
        print('Time to second peer for blocked bytes (ms)', times, 'probe', probe)
        assert probe >= 900
        state = json.load(http.urlopen(base + '/cache', json.dumps(
            {'action':'peek', 'hash':digest.hex()}).encode(), timeout=5))
        assert max(times) < 800, times
        assert state['BlockRetries'] == len(times), state['BlockRetries']


if __name__ == '__main__':
    main()
