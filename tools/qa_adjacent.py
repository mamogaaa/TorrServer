"""Private two-lane 4 MiB playback fixture. Only the isolated QA jail."""
import concurrent.futures as cf
import hashlib, json, os, socket, time
import urllib.request as http
from stream_pipeline import Seed, PIECE
from stream_stall import message, read, encode

host='192.168.3.236'
base='http://'+host
U=1<<20
def get(path='/hybrid',**kwargs):
    with http.urlopen(base+path,json.dumps(kwargs).encode() if kwargs else None,timeout=6) as r:
        return json.load(r)

class Movie:
    count=64
    data=bytes(range(256))*(PIECE//256)
    def spans(self,start,n):
        yield (self.data*2)[start%PIECE:start%PIECE+n] if start%PIECE+n>PIECE else self.data[start%PIECE:start%PIECE+n]

if __name__=='__main__':
    version=http.urlopen(base+'/echo',timeout=4).read().decode()
    cfg=get('/settings',action='get')
    assert cfg['DisableDHT'] and cfg['DisablePEX'] and not cfg['RetrackersMode'] and cfg['PeersListenPort']==18871
    assert not get()['Foreground'] and not get()['HDDPermit']
    m=Movie()
    info=encode({b'length':m.count*PIECE,b'name':f'window-{os.urandom(5).hex()}.mkv'.encode(),b'piece length':PIECE,b'private':1,b'pieces':hashlib.sha1(m.data).digest()*m.count})
    digest=hashlib.sha1(info).digest()
    h=digest.hex()
    body=b'--QA\r\nContent-Disposition: form-data; name="file"; filename="qa.torrent"\r\nContent-Type: application/x-bittorrent\r\n\r\nd4:info'+info+b'e\r\n--QA--\r\n'
    req=http.Request(base+'/torrent/upload',body,{'Content-Type':'multipart/form-data; boundary=QA'})
    with http.urlopen(req,timeout=8) as resp:assert json.load(resp)['hash']==h
    def load(i):
        link=base+'/stream?play&index=1&intent=playback&sid=window&bitrate_bps=91448760&link='+h
        req=http.Request(link,headers={'Range':f'bytes={i*PIECE}-{(i+1)*PIECE-1}'})
        with http.urlopen(req,timeout=45) as r:
            assert r.status==206 and r.read()==m.data
    with socket.create_connection((host,18871),timeout=10) as sock:
        sock.settimeout(60)
        sock.sendall(b'\x13BitTorrent protocol'+bytes(8)+digest+os.urandom(20))
        assert read(sock,68)[28:48]==digest
        seed=Seed(sock,m,.1,20*U)
        seed.start()
        peak=flight=0
        start=time.monotonic()
        with cf.ThreadPoolExecutor(2) as pool:
            jobs=[pool.submit(load,i) for i in range(20)]
            while not all(job.done() for job in jobs):
                st=get('/cache',action='peek',hash=h)
                peak=max(peak,len(st.get('Plan') or {}))
                flight=max(flight,len(st.get('Pending') or {}))
                assert not any(v['BackgroundActive'] for v in get()['Items'].values())
                time.sleep(.045)
            for job in jobs:job.result()
        elapsed=time.monotonic()-start
        time.sleep(.65)
        st=get('/cache',action='peek',hash=h)
        assert not st['Readers'] and not st.get('Plan')
        print(version,'plan',peak,'concurrent',flight,'80 MiB in',round(elapsed,2),'s',round(80/elapsed,2),'MiB/s','wire',round(seed.sent/U,2),'MiB','cancels',(st.get('PeerCancels') or {}).get('Requests',0))
        if version.endswith('.37'):assert peak<=2
        else:assert peak>=12
        seed.closed.set()
