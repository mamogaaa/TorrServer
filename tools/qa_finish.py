"""Cancel a real HTTP playback in the middle of a distant piece on the QA jail."""
from qa_adjacent import host,base,get,U,Movie,PIECE,Seed
from stream_stall import message, read, encode
import os,json,socket,hashlib,time,urllib.request as http

assert http.urlopen(base+'/echo',timeout=4).read().endswith(b'hybrid.38')
cfg=get('/settings',action='get')
assert cfg['DisableDHT'] and cfg['DisablePEX'] and not cfg['RetrackersMode'] and cfg['PeersListenPort']==18871
assert not get()['Foreground']
m=Movie()
info=encode({b'length':m.count*PIECE,b'name':f'partial-{os.urandom(5).hex()}.mkv'.encode(),b'piece length':PIECE,b'private':1,b'pieces':hashlib.sha1(m.data).digest()*m.count})
digest=hashlib.sha1(info).digest()
h=digest.hex()
body=b'--QA\r\nContent-Disposition: form-data; name="save"\r\n\r\n1\r\n--QA\r\nContent-Disposition: form-data; name="file"; filename="qa.torrent"\r\n\r\nd4:info'+info+b'e\r\n--QA--\r\n'
req=http.Request(base+'/torrent/upload',body,{'Content-Type':'multipart/form-data; boundary=QA'})
with http.urlopen(req,timeout=8) as resp:assert json.load(resp)['hash']==h
print('waiting QA lease',flush=True)
for _ in range(240):
    if get()['HDDPermit']:break
    time.sleep(.2)
else:raise TimeoutError()
with socket.create_connection((host,18871),timeout=10) as sock:
    sock.sendall(b'\x13BitTorrent protocol'+bytes(8)+digest+os.urandom(20))
    assert read(sock,68)[28:48]==digest
    seed=Seed(sock,m,.05,4*U)
    seed.start()
    idx=43
    req=http.Request(base+'/stream?play&index=1&intent=playback&sid=partial&link='+h,headers={'Range':f'bytes={idx*PIECE}-{(idx+1)*PIECE-1}'})
    with http.urlopen(req,timeout=15) as r:
        assert r.read(U)==m.data[:U]
        st=get('/cache',action='peek',hash=h)
        partial=st['Pieces'][str(idx)]['Size']
        assert 0<partial<PIECE and not get()['Items'][h]['BackgroundActive']
    print('client cancelled',idx,partial,'bytes')
    picked=False
    for _ in range(180):
        d=get()
        v=d['Items'][h]
        if v['BackgroundActive']:
            assert not d['Foreground']
            if idx in v['BackgroundPieces']:picked=True
        if v['Cold']>=PIECE:
            p=get('/cache',action='peek',hash=h)['Pieces'].get(str(idx),{})
            if p.get('Completed') and p.get('Location') in ('C','B'):break
        time.sleep(.075)
    else: raise AssertionError((picked,v['Cold'],v['Started'],v['BackgroundPieces']))
    print('PASS saved to HDD after abort',idx,p['Size'],'observed handoff',picked)
    seed.closed.set()
    get(Action='set',Hash=h,Background=False,Pin=False,Prefetch=True)
