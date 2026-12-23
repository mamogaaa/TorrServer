package torrent

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/google/btree"
)

func TestSelectStreamBeforeQueuedDials(t *testing.T) {
	now := time.Now()
	a, b, c := new(Torrent), new(Torrent), new(Torrent)
	d := streamDialer{}
	for range 290 {
		d.queue = append(d.queue, dialJob{t: a})
	}
	d.queue = append(d.queue, dialJob{t: b}, dialJob{t: c})
	b.stream.dialUntil = now.Add(time.Second)
	c.stream.dialUntil = now.Add(time.Second)
	for n, want := range []*Torrent{b, c, b, c, a, b, c, b, c, a} {
		got := d.queue[d.next(now)].t
		if got != want {
			t.Fatalf("turn %d", n)
		}
		d.seq++
		got.stream.lastDial = d.seq
	}
	if d.next(now.Add(2*time.Second)) == 0 {
		t.Fatal("expired streams must rejoin ordinary rotation")
	}
}

func TestStreamDialRotation(t *testing.T) {
	cl := &Client{config: &ClientConfig{HalfOpenConnsPerTorrent: 2, StreamDials: true}}
	tr := &Torrent{cl: cl, maxEstablishedConns: 25, halfOpen: map[string]Peer{"a": {}, "b": {}}}
	tr.peers.om = btree.New(2)
	tr.stream.lanes = []StreamLane{{ID: 1}}
	if tr.rotateStreamDial() {
		t.Fatal("no other peer available")
	}
	tr.peers.om.ReplaceOrInsert(prioritizedPeersItem{prio: 1})
	if !tr.rotateStreamDial() {
		t.Fatal("all slots occupied, alternate peer waiting")
	}
	delete(tr.halfOpen, "b")
	if tr.rotateStreamDial() {
		t.Fatal("a slot is free")
	}
	tr.halfOpen["b"] = Peer{}
	tr.stream.lanes = nil
	if tr.rotateStreamDial() {
		t.Fatal("no active playback")
	}
	tr.stream.lanes = []StreamLane{{ID: 1}}
	tr.conns = make(map[*connection]struct{})
	for range 4 {
		tr.conns[new(connection)] = struct{}{}
	}
	if tr.rotateStreamDial() {
		t.Fatal("enough peers connected")
	}
	if tr.stream.rotations != 1 {
		t.Fatal(tr.stream.rotations)
	}
}

type stalledStreamSocket struct {
	net.Listener
	done chan struct{}
}

func (s stalledStreamSocket) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 6881}
}
func (s stalledStreamSocket) dial(ctx context.Context, addr string) (net.Conn, error) {
	<-ctx.Done()
	close(s.done)
	return nil, ctx.Err()
}

func TestRotateStalledTransportBeforeHandshake(t *testing.T) {
	sock := stalledStreamSocket{done: make(chan struct{})}
	cfg := NewDefaultClientConfig()
	cfg.StreamDials = true
	cfg.HalfOpenConnsPerTorrent = 1
	cfg.MinDialTimeout = 50 * time.Millisecond
	cl := &Client{config: cfg, conns: []socket{sock}}
	tr := &Torrent{cl: cl, maxEstablishedConns: 25, halfOpen: map[string]Peer{"a": {}}}
	tr.peers.om = btree.New(2)
	tr.peers.om.ReplaceOrInsert(prioritizedPeersItem{prio: 1})
	tr.stream.lanes = []StreamLane{{ID: 1}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	start := time.Now()
	result, rotated := cl.dialFirst(ctx, "127.0.0.1:6882", tr)
	if !rotated || result.Conn != nil || time.Since(start) < cfg.MinDialTimeout || ctx.Err() != nil {
		t.Fatalf("unexpected rotation=%v after %v", rotated, time.Since(start))
	}
	select {
	case <-sock.done:
	case <-ctx.Done():
		t.Fatal("pending dial was not cancelled")
	}
}

func TestIdleDialReserve(t *testing.T) {
	now := time.Now()
	d := new(streamDialer)
	d.recharge(now)
	tr := new(Torrent)
	tr.stream.dialUntil = now.Add(10 * time.Second)
	tr.stream.lanes = []StreamLane{{ID: 1, Starved: true}}
	if d.spend(tr, now) {
		t.Fatal("ordinary use of cold credit")
	}
	tr.stream.lanes[0].ColdHead = true
	for n := 0; n < 12; n++ {
		if !d.spend(tr, now) {
			t.Fatal(n)
		}
	}
	for n := 0; n < 50; n++ {
		now = now.Add(100 * time.Millisecond)
		d.recharge(now)
		if d.spend(tr, now) {
			t.Fatal("sustained traffic refilled credit")
		}
	}
	now = now.Add(1500 * time.Millisecond)
	d.recharge(now)
	if d.saved != 5 || tr.stream.idleDials != 12 {
		t.Fatal(d.saved, tr.stream.idleDials)
	}
	if d.spend(tr, now.Add(time.Hour)) {
		t.Fatal("expired")
	}
	tr.conns = map[*connection]struct{}{}
	for range 4 {
		tr.conns[new(connection)] = struct{}{}
	}
	if d.spend(tr, now) {
		t.Fatal("enough peers")
	}
	tr.conns = nil
	if !d.spend(tr, now) || d.saved != 4 {
		t.Fatal("missing idle grant")
	}
}
