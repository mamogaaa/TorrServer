"""Verify playback confirmation and probe reuse on an isolated QA server.

Requires an empty history for this private fixture and a paused background
queue. Disable discovery, PEX and retrackers. The only seed connects inbound.
"""
import argparse
import hashlib
import json
import socket
import time
import urllib.error
import urllib.request as http

from stream_large import PIECE
from stream_pipeline import Seed
from stream_stall import encode, read


class Fixture:
    count = 2
    data = bytes(range(256)) * (PIECE // 256)
    length = PIECE + 1031

    def spans(self, start, n):
        assert 0 <= start < start+n <= self.length
        yield self.data[start % PIECE:start % PIECE+n]


def run(host, port):
    base = 'http://' + host

    def state(path, **body):
        with http.urlopen(base+path, json.dumps(body).encode() if body else None, timeout=6) as r:
            return json.load(r)

    cfg = state('/settings', action='get')
    assert cfg['DisableDHT'] and cfg['DisablePEX'] and not cfg['RetrackersMode']
    assert cfg['PeersListenPort'] == port and state('/hybrid')['HostPaused']
    movie = Fixture()
    pieces = hashlib.sha1(movie.data).digest() + hashlib.sha1(movie.data[:1031]).digest()
    info = encode({b'length': movie.length, b'name': b'delivery-check.mkv', b'private': 1,
                   b'piece length': PIECE, b'pieces': pieces})
    digest = hashlib.sha1(info).digest()
    h = digest.hex()
    assert not state('/viewed', action='list', hash=h)
    form = (b'--qaBoundary\r\nContent-Disposition: form-data; name="file"; filename="qa.torrent"'
            b'\r\nContent-Type: application/x-bittorrent\r\n\r\nd4:info' + info + b'e\r\n--qaBoundary--\r\n')
    req = http.Request(base+'/torrent/upload', form,
                       {'Content-Type': 'multipart/form-data; boundary=qaBoundary'})
    with http.urlopen(req, timeout=6) as r:
        assert json.load(r)['hash'] == h
    url = base+'/stream?index=1&play&link='+h
    print('fixture', h)
    with socket.create_connection((host, port), timeout=10) as sock:
        sock.sendall(b'\x13BitTorrent protocol'+bytes(8)+digest+b'-QC0001-123456789012')
        assert read(sock, 68)[28:48] == digest
        seed = Seed(sock, movie, .005, 16 << 20)
        seed.start()

        def request(intent, start, size, status=206, played=False, method='GET'):
            link = url+('&intent='+intent if intent else '')
            headers = {'Range': f'bytes={start}-{start+size-1}', 'X-Torr-Sid': 'qa'}
            try:
                resp = http.urlopen(http.Request(link, headers=headers, method=method), timeout=20)
            except urllib.error.HTTPError as e:
                resp = e
            with resp:
                assert resp.status == status
                data = resp.read()
                if status == 206 and method == 'GET':
                    assert data == (movie.data+movie.data[:1031])[start:start+size]
            for _ in range(100):
                row = state('/hybrid')['Items'][h]
                if not row['Readers'] and not row['Probes']:
                    break
                time.sleep(.02)
            assert not row['Readers'] and not row['Probes']
            viewed = state('/viewed', action='list', hash=h)
            print(method, intent or 'untagged', start, size, resp.status, row['Cached'],
                  row['Started'], bool(viewed), seed.sent, flush=True)
            assert bool(viewed) == row['Started'] == bool(row['Last']) == played

        request('playback', 0, 1, method='HEAD')
        request('playback', movie.length, 32, status=416)
        request('probe', 0, PIECE)
        request('lookup', PIECE-256, 1287)
        for _ in range(100):
            if state('/hybrid')['Items'][h]['Cached'] == movie.length:
                break
            time.sleep(.05)
        assert state('/hybrid')['Items'][h]['Cached'] == movie.length
        assert seed.sent == movie.length
        seed.closed.set()
        sock.shutdown(socket.SHUT_RDWR)
        for intent in ('audio', 'subtitle', 'background', 'preview'):
            request(intent, 0, 600 << 10)
        request('', 0, 2)
        request('playback', 0, 128 << 10)
        for i in range(4):
            request('playback', i*(128 << 10), 128 << 10, played=i == 3)
        assert seed.sent == movie.length
        print('PASS offline reuse and playback confirmation')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--qa', required=True)
    parser.add_argument('--port', type=int, default=18871)
    args = parser.parse_args()
    run(args.qa, args.port)
