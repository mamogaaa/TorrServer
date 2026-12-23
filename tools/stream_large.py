"""Generate a private, fully indexed 100 GiB+ Matroska test source on demand.

Every second contains a real 4K GOP and PCM audio. The GOP repeats with
different timestamps. No holes and no 100 GiB temporary file. Use only on
a QA instance with DHT, retrackers and PEX disabled and fixed peer port.
Requires Python 3.9+, ffmpeg with libx264, and curl.
"""
import argparse
import concurrent.futures
import hashlib
import json
import math
import os
from pathlib import Path
import socket
import struct
import subprocess
import time
import urllib.request as http

from stream_stall import encode, message, read

PIECE = 4 << 20


def element(tag, payload):
    return bytes.fromhex(tag) + (0x10000000 + len(payload)).to_bytes(4, 'big') + payload


def num(tag, value):
    return element(tag, value.to_bytes(8, 'big'))


def generate(path):
    subprocess.run([
        'ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'testsrc2=size=3840x2160:rate=25:duration=1',
        '-f', 'lavfi', '-i', 'sine=frequency=440:sample_rate=48000:duration=1',
        '-af', 'asetnsamples=n=1920:p=1', '-c:a', 'pcm_s16le', '-c:v', 'libx264', '-preset',
        'ultrafast', '-tune', 'zerolatency', '-x264-params', 'threads=4:keyint=25:scenecut=0',
        '-crf', '11', '-cluster_size_limit', '30000000', '-cluster_time_limit', '1100',
        '-write_crc32', '0', '-live', '1', '-f', 'matroska', str(path)
    ], check=True)


class Movie:
    def __init__(self, path):
        b = path.read_bytes()
        seg = b.index(bytes.fromhex('18538067'))
        info = b.rindex(bytes.fromhex('1549a966'))
        tracks = b.rindex(bytes.fromhex('1654ae6b'))
        cluster = b.index(bytes.fromhex('1f43b675'))
        assert b.count(bytes.fromhex('1f43b675')) == 1 and info < tracks < cluster
        assert b[info+4] == 128 + tracks-info-5
        assert b[cluster+8:cluster+11] == b'\xe7\x81\0'
        self.blocks = memoryview(b)[cluster+11:]
        self.unit = 8 + len(num('e7', 0)) + len(self.blocks)
        self.seconds = math.ceil((100 << 30)/self.unit)
        meta = element('1549a966', b[info+5:tracks] +
                       element('4489', struct.pack('>d', self.seconds*1000))) + b[tracks:cluster]
        # Fixed width offsets give the cue table the same size on both passes.
        def cues(start):
            return element('1c53bb6b', b''.join(
                element('bb', num('b3', i*1000) + element('b7', num('f7', 1) +
                        num('f1', start + self.unit*i))) for i in range(self.seconds)))
        header = meta + cues(len(meta) + len(cues(0)))
        self.prefix = b[:seg+4] + ((1 << 56)+len(header)+self.seconds*self.unit).to_bytes(8, 'big') + header
        self.length = len(self.prefix) + self.unit * self.seconds
        self.count = math.ceil(self.length/PIECE)

    def spans(self, offset, n):
        assert offset >= 0 and offset + n <= self.length
        if offset < len(self.prefix):
            head = self.prefix[offset:offset+n]
            yield head
            offset += len(head)
            n -= len(head)
        while n:
            i, j = divmod(offset-len(self.prefix), self.unit)
            clock = num('e7', i*1000)
            h = bytes.fromhex('1f43b675') + (0x10000000+self.unit-8).to_bytes(4, 'big') + clock
            if j < len(h):
                data = h[j:j+n]
            else:
                data = self.blocks[j-len(h):j-len(h)+n]
            yield data
            n -= len(data)
            offset += len(data)

    def digest(self, i):
        sha = hashlib.sha1()
        for span in self.spans(i*PIECE, min(PIECE, self.length-i*PIECE)):
            sha.update(span)
        return sha.digest()

    def build(self, output):
        start = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            hashes = b''.join(pool.map(self.digest, range(self.count)))
        info = encode({b'length': self.length, b'name': b'generated-4k.mkv',
                       b'piece length': PIECE, b'pieces': hashes, b'private': 1})
        output.write_bytes(b'd4:info' + info + b'e')
        print('Hashed all pieces in', round(time.monotonic()-start, 2), 'seconds')


def seed(sock, movie):
    bits = (1 << movie.count)-1
    field = (bits << (-movie.count % 8)).to_bytes((movie.count+7)//8, 'big')
    sock.sendall(message(b'\x05'+field) + message(b'\x01'))
    try:
        while True:
            length, = struct.unpack('!I', read(sock, 4))
            assert length < PIECE
            packet = read(sock, length)
            if packet[:1] == b'\x06':
                i, start, size = struct.unpack('!III', packet[1:])
                assert i < movie.count and size <= 16384 and start + size <= PIECE
                buf = b''.join(movie.spans(i*PIECE+start, size))
                sock.sendall(message(b'\x07'+packet[1:9]+buf))
    except (OSError, EOFError):
        return


class LimitedSeed:
    """Pace a single seed shared by both readers at 3 MiB/s."""
    def __init__(self, sock):
        self.target = 0
        self.sock = sock

    def sendall(self, buf):
        self.target = max(self.target, time.monotonic() - .01) + len(buf) / (3 << 20)
        time.sleep(max(0, self.target - time.monotonic()))
        self.sock.sendall(buf)

    def recv(self, n):
        return self.sock.recv(n)


def check_share(base, digest, movie):
    offsets = [21 << 30, 78 << 30]
    counts = [0, 0]

    def consume(i):
        url = (base + '/stream?index=1&play&intent=playback&bitrate_bps=20000000'
               + '&sid=viewer%d&link=' % i + digest.hex())
        requested = 'bytes=%d-%d' % (offsets[i], offsets[i] + (128 << 20) - 1)
        with http.urlopen(http.Request(url, headers={'Range': requested}), timeout=45) as r:
            assert r.status == 206
            while time.monotonic() < start + 30.2:
                buf = r.read(65536)
                assert buf and buf == b''.join(movie.spans(offsets[i] + counts[i], len(buf)))
                counts[i] += len(buf)

    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        start = time.monotonic()
        readers = [pool.submit(consume, i) for i in [0, 1]]
        print('seconds,a_bytes,b_bytes,share_a')
        for n in range(1, 31):
            time.sleep(max(0, start + n - time.monotonic()))
            a, b = counts
            print(n, a, b, round(a / max(a + b, 1), 4), sep=',', flush=True)
        for reader in readers:
            reader.result()
        assert a + b > (60 << 20) and .40 <= a / (a + b) <= .60, (a, b)


def exercise(server, port, movie, source, torrent, seconds, fair, latency=0, rate=18):
    import threading
    base = 'http://' + server
    settings = json.load(http.urlopen(base + '/settings', b'{"action":"get"}', timeout=5))
    assert settings['DisableDHT'] and settings['DisablePEX'] and settings['RetrackersMode'] == 0
    assert settings['PeersListenPort'] == port and 1 <= seconds <= 120
    digest = hashlib.sha1(torrent.read_bytes()[7:-1]).digest()
    d = json.loads(subprocess.check_output(['curl', '-fsS', '-F', 'file=@'+str(torrent),
                                            base+'/torrent/upload']))
    assert d['hash'] == digest.hex()
    url = base+'/stream?index=1&play&intent=seek&sid=large&bitrate_bps=' + str(movie.unit*8)
    url += '&link='+digest.hex()
    def state():
        return json.load(http.urlopen(base+'/hybrid', timeout=5))['Items'][digest.hex()]
    before = state()
    assert before['Total'] == movie.length and before['Cached'] == 0, before
    print('Cold', before, flush=True)
    # Decode both tracks, check a downscaled frame digest for every second.
    output = ['-map', '0:v:0', '-map', '0:a:0', '-vf', 'scale=320:180',
              '-c:v', 'rawvideo', '-threads:v', '1', '-f', 'hash', '-']
    if not fair:
        reference = subprocess.check_output(['ffmpeg', '-v', 'error', '-stream_loop', str(seconds-1),
                                             '-i', str(source), '-t', str(seconds)] + output)
    with socket.create_connection((server, port), timeout=30) as sock:
        sock.sendall(b'\x13BitTorrent protocol' + bytes(8) + digest + os.urandom(20))
        assert read(sock, 68)[28:48] == digest
        if latency:
            from stream_pipeline import Seed
            sock.settimeout(180)
            Seed(sock, movie, latency / 1000, rate * (1 << 20)).start()
        else:
            source_sock = LimitedSeed(sock) if fair else sock
            threading.Thread(target=seed, args=(source_sock, movie), daemon=True).start()
        if fair:
            check_share(base, digest, movie)
            return
        for generation, pos in enumerate([0, movie.seconds-seconds-2, movie.seconds//2, 0],1):
            t = time.monotonic()
            args = ['ffmpeg', '-nostdin', '-v', 'error', '-stats_period', '0.2', '-progress', 'pipe:2',
                    '-rw_timeout', '30000000', '-readrate', '1']
            if pos:
                args.extend(['-ss', str(pos)])
            args.extend(['-i', url+'&generation='+str(generation), '-t', str(seconds)])
            p = subprocess.Popen(args+output, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            timer = threading.Timer(seconds+75, p.kill)
            timer.start()
            previous = 0
            frames = []
            try:
                for line in p.stderr:
                    if line.startswith(b'frame='):
                        n = int(line.split(b'=')[1])
                        if n > previous:
                            frames.append(time.monotonic()-t)
                            previous = n
                result = p.stdout.read()
                code = p.wait()
            finally:
                timer.cancel()
            assert code == 0 and previous == seconds*25, (code,previous)
            print('position', pos, 'first', round(frames[0],3), 'frames', previous,
                  'largest progress gap', round(max(b-a for a,b in zip(frames,frames[1:])),3),
                  'wall', round(time.monotonic()-t,3), 'digest', result.strip().decode(),
                  'cached', state()['Cached'], flush=True)
            assert result == reference, reference


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--qa')
    parser.add_argument('--port', type=int, default=18871)
    parser.add_argument('--seconds', type=int, default=12)
    parser.add_argument('--fair', action='store_true',
                        help='test two simultaneous readers sharing one throttled seed instead of decoding')
    parser.add_argument('--latency', type=int, default=0,
                        help='add request latency in milliseconds on the private seed')
    parser.add_argument('--rate', type=float, default=18,
                        help='seed MiB/s when --latency is enabled')
    args = parser.parse_args()
    if args.latency < 0 or not 0 < args.rate <= 1024 or (args.latency and args.fair):
        parser.error('choose either the fair-share test or a paced seed with positive rate')
    if args.fair and not args.qa:
        parser.error('--fair requires --qa')
    args.directory.mkdir(exist_ok=True)
    source = args.directory/'gop.mkv'
    torrent = args.directory/'generated.torrent'
    if not source.exists():
        if torrent.exists():
            parser.error("Use a new empty directory if the GOP was removed")
        generate(source)
    movie = Movie(source)
    print(movie.length, 'bytes', movie.count, 'pieces', movie.seconds, 'seconds',
          round(movie.unit*8/1e6, 2), 'Mbps', flush=True)
    if not torrent.exists() or source.stat().st_mtime_ns > torrent.stat().st_mtime_ns:
        movie.build(torrent)
    if args.qa:
        exercise(args.qa, args.port, movie, source, torrent, args.seconds, args.fair, args.latency, args.rate)
