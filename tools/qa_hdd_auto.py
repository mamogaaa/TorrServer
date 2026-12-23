"""Private, synthetic Auto + Pin admission/cancellation test for the separate QA jail."""
import hashlib, json, os, socket, struct, threading, time, urllib.request as http
from stream_stall import encode, read, message

host='192.168.3.236'
base='http://'+host
U=1<<20
def get(path='/hybrid',**kwargs):
    with http.urlopen(base+path,json.dumps(kwargs).encode() if kwargs else None,timeout=6) as r:
        return json.load(r)

def wait(cond,seconds=12):
    until=time.monotonic()+seconds
    while True:
        z=get()
        if cond(z):return z
        if time.monotonic()>until:
            print('waiting failed',z['Online'],z['HostPaused'],z['HDDPermit'],z['Foreground'],[(s['BackgroundPriority'],s['Started'],s['BackgroundActive'],s['Hot'],s['Cold'],s['Readers'],s['Probes']) for s in z['Items'].values()])
            raise TimeoutError
        time.sleep(.12)

class Source:
    def __init__(self,n):
        self.data=bytes([n])*U
        info=encode({b'length':U*16,b'name':f'auto-{os.urandom(5).hex()}.mkv'.encode(),b'piece length':U,b'private':1,b'pieces':hashlib.sha1(self.data).digest()*16})
        digest=hashlib.sha1(info).digest()
        self.h=digest.hex()
        body=(b'--QA\r\nContent-Disposition: form-data; name="save"\r\n\r\n1\r\n--QA\r\nContent-Disposition: form-data; name="file"; filename="qa.torrent"\r\nContent-Type: application/x-bittorrent\r\n\r\nd4:info'+info+b'e\r\n--QA--\r\n')
        req=http.Request(base+'/torrent/upload',body,{'Content-Type':'multipart/form-data; boundary=QA'})
        with http.urlopen(req,timeout=8) as resp:assert json.load(resp)['hash']==self.h
        self.sock=s=socket.create_connection((host,18871),timeout=10)
        s.settimeout(60)
        s.sendall(b'\x13BitTorrent protocol'+bytes(8)+digest+os.urandom(20))
        assert read(s,68)[28:48]==digest
        self.requests=self.cancels=0
        self.send=False
        self.pending=set()
        s.sendall(message(b'\x05\xff\xff')+message(b'\x01'))
        threading.Thread(target=self.recv,daemon=True).start()
    def recv(self):
        try:
            while True:
                p=read(self.sock,struct.unpack('!I',read(self.sock,4))[0])
                if p[:1]==b'\x06':
                    self.requests+=1
                    self.pending.add(p[1:])
                    if self.send:self.flush()
                if p[:1]==b'\x08':
                    self.cancels+=1
                    self.pending.discard(p[1:])
        except (OSError, EOFError):return
    def flush(self):
        while self.pending:
            p=self.pending.pop()
            i,j,n=struct.unpack('!III',p)
            self.sock.sendall(message(b'\x07'+p[:8]+self.data[j:j+n]))
    def hold(self,kind):
        s=socket.create_connection((host,80),timeout=4)
        s.sendall(f'GET /stream?link={self.h}&play&index=1&intent={kind} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=0-524287\r\nConnection: close\r\n\r\n'.encode())
        return s

if __name__=='__main__':
    assert http.urlopen(base+'/echo',timeout=4).read()==b'MatriX.152-hybrid.36'
    cfg=get('/settings',action='get')
    assert cfg['DisableDHT'] and cfg['DisablePEX'] and not cfg['RetrackersMode'] and cfg['PeersListenPort']==18871
    assert not get()['Foreground']
    jobs=[Source(i) for i in range(4)]
    r,p=Source(11),Source(12)
    time.sleep(.5)
    for j in jobs:get(Action='set',Hash=j.h,Background=True,Pin=True,Prefetch=True)
    def active(z):return sum(z['Items'][j.h]['BackgroundActive'] for j in jobs)
    print('waiting for QA lease')
    z=wait(lambda z:z['HDDPermit'] and active(z)>=3,45)
    print('initial slots',active(z))
    z=wait(lambda z:active(z)==4 and all(j.requests for j in jobs))
    print('after slow window',active(z),'requests',[j.requests for j in jobs])
    before=[j.requests for j in jobs]
    player=r.hold('playback')
    probe=p.hold('probe')
    wait(lambda z:z['Items'][r.h]['Readers']==1 and z['Items'][p.h]['Probes']==1 and not active(z))
    time.sleep(1)
    assert all(j.cancels for j in jobs)
    assert before==[j.requests for j in jobs]
    print('cancelled',[j.cancels for j in jobs])
    player.close()
    wait(lambda z:not z['Items'][r.h]['Readers'] and z['Items'][p.h]['Probes']==1 and not active(z))
    time.sleep(1)
    assert before==[j.requests for j in jobs] and not active(get())
    probe.close()
    wait(lambda z:not z['Foreground'] and active(z)>=3)
    for j in jobs:
        j.send=True
        j.flush()
    z=wait(lambda z:sum(z['Items'][j.h]['Cold']>0 for j in jobs)>=3)
    assert all(not z['Items'][j.h]['Hot'] for j in jobs)
    print('PASS cold-only resumed', [z['Items'][j.h]['Cold'] for j in jobs])
