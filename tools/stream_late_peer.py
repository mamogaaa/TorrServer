"""Measure blocked-head retry when the second source appears late.

Run stream_large.py to generate the private fixture. Use a disposable QA
instance with an empty fixture cache. No public peer discovery is required.
"""
import argparse
import csv
import hashlib
import json
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.request as http
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

from stream_large import PIECE, Movie
from stream_stall import message, read


def run(args):
    base = 'http://' + args.qa

    def state(path, **body):
        with http.urlopen(base + path, json.dumps(body).encode() if body else None, timeout=6) as r:
            return json.load(r)

    cfg = state('/settings', action='get')
    assert cfg['DisableDHT'] and cfg['DisablePEX'] and not cfg['RetrackersMode']
    assert cfg['ResponsiveMode'] and cfg['PeersListenPort'] == args.port
    assert state('/hybrid')['HostPaused']
    movie = Movie(args.directory / 'gop.mkv')
    torrent = args.directory / 'generated.torrent'
    raw = torrent.read_bytes()
    assert b'7:privatei1e' in raw
    digest = hashlib.sha1(raw[7:-1]).digest()
    d = json.loads(subprocess.check_output(['curl', '-fsS', '-F', 'file=@'+str(torrent),
                                            base+'/torrent/upload']))
    assert d['hash'] == digest.hex()
    assert not state('/hybrid')['Items'][d['hash']]['Cached']
    with http.urlopen(base+'/echo', timeout=5) as r:
        version = r.read().decode()
    w = csv.writer(sys.stdout)
    w.writerow(['version', 'intent', 'piece', 'first_delay_ms', 'first_request_ms',
                'alternate_advertised_ms', 'alternate_request_ms', 'response_ms', 'retries'])
    # Each source advertises the next piece only when it is ready. The
    # first serves all but the single 16 KiB block at the requested offset.
    offset = 256 << 10
    size = 65536
    pieces = [256, 512, 768, 1024, 1280]
    started = {i: threading.Event() for i in pieces}
    requests = {i: [] for i in pieces}

    def serve(sock, peer):
        try:
            while True:
                n, = struct.unpack('!I', read(sock, 4))
                assert n < PIECE
                packet = read(sock, n)
                if packet[:1] != b'\x06':
                    continue
                i, start, length = struct.unpack('!III', packet[1:])
                assert i in started and 0 < length <= 16384 and start+length <= PIECE
                if start == offset:
                    requests[i].append((peer, time.monotonic()))
                    started[i].set()
                    if peer == 0:
                        continue
                payload = b''.join(movie.spans(i*PIECE+start, length))
                sock.sendall(message(b'\x07'+packet[1:9]+payload))
        except (OSError, EOFError):
            return

    def get(i, intent):
        pos = i*PIECE+offset
        url = (base+'/stream?index=1&play&sid=latepeer&link='+digest.hex()
               +'&intent='+intent+'&generation='+str(i))
        req = http.Request(url, headers={'Range': f'bytes={pos}-{pos+size-1}'})
        with http.urlopen(req, timeout=10) as r:
            assert r.status == 206 and r.read() == b''.join(movie.spans(pos, size))
        return time.monotonic()

    def retries():
        return state('/cache', action='peek', hash=d['hash']).get('BlockRetries', 0)

    with ExitStack() as stack:
        peers = []
        for peer in range(2):
            sock = stack.enter_context(socket.create_connection((args.qa, args.port), timeout=20))
            sock.sendall(b'\x13BitTorrent protocol'+bytes(8)+digest+b'-LP0001-12345678901'+bytes([peer]))
            assert read(sock, 68)[28:48] == digest
            sock.sendall(message(b'\x01'))
            threading.Thread(target=serve, args=(sock, peer), daemon=True).start()
            peers.append(sock)
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
        previous = retries()
        for i, delay, late in zip(pieces, [0, .45, 0, .45, 0], [.45, .05, .70, .45, .45]):
            intent = 'probe' if i == pieces[-1] else 'seek'
            have = message(b'\x04' + struct.pack('!I', i))
            t = time.monotonic()
            future = pool.submit(get, i, intent)
            time.sleep(delay)
            peers[0].sendall(have)
            assert started[i].wait(4), i
            time.sleep(late)
            ready = time.monotonic()
            peers[1].sendall(have)
            done = future.result(timeout=10)
            (a, first), (b, second) = requests[i]
            assert a == 0 and b == 1
            count = retries()
            w.writerow([version, intent, i, round(delay*1000),
                        *(round((x-t)*1000) for x in (first, ready, second, done)), count-previous])
            sys.stdout.flush()
            if intent == 'probe':
                assert count == previous and second-first >= .9
            elif not args.baseline:
                assert count == previous+1 and .23 <= second-first < .95
                assert second-max(ready, first+.25) < .20
            previous = count


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--qa', required=True)
    parser.add_argument('--port', type=int, default=18871)
    parser.add_argument('--baseline', action='store_true')
    run(parser.parse_args())
