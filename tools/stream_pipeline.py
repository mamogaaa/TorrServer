"""Measure cold and post-idle Range service against a private, paced seed.

Use only on isolated QA with DHT/PEX/retrackers off. Run stream_large.py
first to generate the fixture, and evict its cached pieces before each run.
"""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import queue
import socket
import struct
import subprocess
import sys
import threading
import time
import urllib.request as http

from stream_large import Movie, PIECE
from stream_stall import message, read


class Seed:
    """Add latency once per request, independently of link serialization."""

    def __init__(self, sock, movie, latency, rate):
        self.sock, self.movie = sock, movie
        self.latency, self.rate = latency, rate
        self.work = queue.Queue(maxsize=1024)
        self.sent = 0
        self.peak = 0
        self.closed = threading.Event()

    def start(self):
        field = ((1 << self.movie.count) - 1) << (-self.movie.count % 8)
        self.sock.sendall(message(b'\x05' + field.to_bytes((self.movie.count+7)//8, 'big'))
                          + message(b'\x01'))
        for target in [self.receive, self.send]:
            threading.Thread(target=target, daemon=True).start()

    def receive(self):
        try:
            while not self.closed.is_set():
                size, = struct.unpack('!I', read(self.sock, 4))
                assert size < PIECE
                packet = read(self.sock, size)
                if packet[:1] == b'\x06':
                    self.work.put((time.monotonic()+self.latency, packet), timeout=1)
                    self.peak = max(self.peak, self.work.qsize())
        except (OSError, EOFError):
            return
        finally:
            self.closed.set()

    def send(self):
        target = 0
        try:
            while not self.closed.is_set():
                try:
                    deadline, packet = self.work.get(timeout=.5)
                except queue.Empty:
                    continue
                i, start, n = struct.unpack('!III', packet[1:])
                assert i < self.movie.count and n <= 16384 and start+n <= PIECE
                payload = b''.join(self.movie.spans(i*PIECE+start, n))
                target = max(deadline, time.monotonic()-.002, target) + n/self.rate
                time.sleep(max(0, target-time.monotonic()))
                self.sock.sendall(message(b'\x07'+packet[1:9]+payload))
                self.sent += n
        except OSError:
            return


def run(args):
    base = 'http://' + args.qa
    def state(path, data=None):
        with http.urlopen(base + path, data, timeout=8) as r:
            return json.load(r)
    settings = state('/settings', b'{"action":"get"}')
    assert settings['DisableDHT'] and settings['DisablePEX'] and settings['RetrackersMode']==0
    assert settings['PeersListenPort']==args.port and settings['ResponsiveMode']
    movie = Movie(args.directory/'gop.mkv')
    torrent = args.directory/'generated.torrent'
    raw = torrent.read_bytes()
    assert b'7:privatei1e' in raw
    digest = hashlib.sha1(raw[7:-1]).digest()
    d = json.loads(subprocess.check_output(['curl','-fsS','-F','file=@'+str(torrent),
                                            base+'/torrent/upload']))
    assert d['hash']==digest.hex()
    before = state('/hybrid')['Items'][d['hash']]
    assert before['Cached']==0 and before['Total']==movie.length
    version = http.urlopen(base+'/echo',timeout=6).read().decode()
    w = csv.writer(sys.stdout)
    if not args.adjacent:
        w.writerow(['version','latency_ms','rate_mib_s','idle_s','generation','position_gib',
                'first_64k_ms','first_4m_ms','first_16m_ms','range_ms','largest_gap_ms',
                'peak_queued','wire_bytes','retries'])
    with socket.create_connection((args.qa, args.port),timeout=10) as sock:
        sock.sendall(b'\x13BitTorrent protocol'+bytes(8)+digest+b'-PL0001-123456789012')
        assert read(sock,68)[28:48]==digest
        sock.settimeout(90)
        seed = Seed(sock,movie,args.latency/1000,args.rate*(1<<20))
        seed.start()
        if args.adjacent:
            # Model a player issuing many short GETs. This seed deliberately
            # sends queued replies even if a peer CANCEL crosses them.
            url = (base + '/stream?index=1&play&intent=playback&contiguous=1'
                   '&sid=adjacent&bitrate_bps=58280707&link=' + digest.hex())
            started = time.monotonic()
            size = 2 << 20
            for i in range(32):
                start = i * size
                headers = {'Range': f'bytes={start}-{start+size-1}'}
                with http.urlopen(http.Request(url, headers=headers), timeout=12) as res:
                    assert res.status == 206
                    assert res.read() == b''.join(movie.spans(start, size))
                time.sleep(.015)
            elapsed = time.monotonic() - started
            time.sleep(.6)
            stats = state('/cache', json.dumps(dict(action='peek', hash=d['hash'])).encode())
            assert not stats['Readers'] and stats['HTTPCompleted'] == 32
            assert not stats.get('Plan') and not stats.get('Pending')
            print(json.dumps(dict(version=version, seconds=round(elapsed, 3),
                                  wire=seed.sent, cancels=stats['PeerCancels'])))
            seed.closed.set()
            return
        previous = 0
        for seq,gib in enumerate([0,72,17,93],1):
            idle = args.idle if seq in [2,4] else .4 if seq==3 else 0
            time.sleep(idle)
            seed.peak = 0
            offset = gib<<30
            size = 24<<20
            url = (base+'/stream?index=1&play&intent=seek&sid=pipeline&generation='+str(seq)
                   +'&bitrate_bps='+str(movie.unit*8)+'&link='+digest.hex())
            req = http.Request(url,headers={'Range':f'bytes={offset}-{offset+size-1}'})
            count = 0
            marks = []
            gap = 0
            wire = seed.sent
            start = last = time.monotonic()
            with http.urlopen(req,timeout=45) as r:
                assert r.status==206
                while count<size:
                    buf = r.read(65536)
                    now = time.monotonic()
                    assert buf and buf==b''.join(movie.spans(offset+count,len(buf)))
                    if count:
                        gap = max(gap,now-last)
                    last = now
                    count += len(buf)
                    if count in [65536,4<<20,16<<20,size]:
                        marks.append(round((now-start)*1000))
            retries = state('/cache', json.dumps(dict(action='peek',hash=d['hash'])).encode()).get('BlockRetries',0)
            w.writerow([version,args.latency,args.rate,idle,seq,gib,*marks,round(gap*1000),
                        seed.peak,seed.sent-wire,retries-previous])
            sys.stdout.flush()
            previous = retries
        seed.closed.set()
        sock.shutdown(socket.SHUT_RDWR)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory',type=Path)
    parser.add_argument('--qa',required=True)
    parser.add_argument('--port',type=int,default=18871)
    parser.add_argument('--latency',type=int,default=120)
    parser.add_argument('--rate',type=float,default=18)
    parser.add_argument('--idle',type=float,default=6)
    parser.add_argument('--adjacent', action='store_true',
                        help='Verify 32 adjacent 2 MiB responses and report peer cancellations')
    run(parser.parse_args())
