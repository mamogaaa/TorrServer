package torrent

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/google/btree"
)

func testStreamCandidate(port uint16, now time.Time) *connection {
	c := &connection{outgoing: true, remoteAddr: IpPort{IP: net.IPv4(192, 0, 2, 1), Port: port}, lastUsefulChunkReceived: now}
	c.stats.PiecesDirtiedGood.Add(2)
	c.stats.BytesReadUsefulData.Add(1 << 20)
	return c
}

func TestStreamHintsOnlyRankFreshlyDiscoveredPeers(t *testing.T) {
	now := time.Now()
	cl := &Client{config: &ClientConfig{StreamDials: true}}
	d := &cl.streamDials
	slow, fast := testStreamCandidate(1, now), testStreamCandidate(2, now)
	fast.stats.BytesReadUsefulData.Add(2 << 20)
	tr := &Torrent{cl: cl, info: &metainfo.Info{}, conns: map[*connection]struct{}{fast: {}, slow: {}}}
	tr.stream.dialUntil = now.Add(time.Second)
	tr.rememberStreamPeers(now)
	if len(d.queue) != 0 {
		t.Fatal("remembering must not dial")
	}
	other := &Torrent{cl: cl, info: &metainfo.Info{}}
	other.infoHash[0] = 1
	other.stream.dialUntil = tr.stream.dialUntil
	unknown := testStreamCandidate(3, now)
	d.queue = []dialJob{{t: other, addr: unknown.remoteAddr}, {t: tr, addr: unknown.remoteAddr}, {t: other, addr: fast.remoteAddr}}
	if d.preferRediscovered(0, now) != 0 || d.preferRediscovered(1, now) != 1 {
		t.Fatal("cross-swarm preference")
	}
	tr.peers.om = btree.New(2)
	tr.peers.getPrio = func(p Peer) peerPriority { return peerPriority(p.Port) }
	for _, c := range []*connection{fast, slow, unknown} {
		tr.peers.Add(Peer{IP: c.remoteAddr.IP, Port: int(c.remoteAddr.Port)})
	}
	if p := tr.nextStreamPeer(now); p.Port != 2 || tr.peers.Len() != 2 {
		t.Fatal(p)
	}
	d.queue = append(d.queue, dialJob{t: tr, addr: slow.remoteAddr}, dialJob{t: tr, addr: fast.remoteAddr})
	for _, want := range []int{4, 3, 1} {
		if got := d.preferRediscovered(1, now); got != want {
			t.Fatalf("got %d want %d", got, want)
		}
	}
	if tr.stream.preferred != 2 {
		t.Fatal(tr.stream.preferred)
	}
	if p := tr.nextStreamPeer(now); p.Port != 3 {
		t.Fatal("normal priority not restored")
	}
}

func TestStreamHintsEligibilityAndBounds(t *testing.T) {
	now := time.Now()
	cl := &Client{config: &ClientConfig{StreamDials: true}}
	tr := &Torrent{cl: cl, conns: map[*connection]struct{}{}}
	tr.stream.dialUntil = now.Add(time.Hour)
	for i := range 5 {
		c := testStreamCandidate(uint16(100+i), now)
		switch i {
		case 0:
			c.outgoing = false
		case 1:
			c.stats.PiecesDirtiedGood.Add(-2)
		case 2:
			c.stats.PiecesDirtiedBad.Add(1)
		case 3:
			c.stats.BytesReadUsefulData.Add(-(1 << 20))
		case 4:
			c.lastUsefulChunkReceived = now.Add(-3 * time.Minute)
		}
		tr.conns[c] = struct{}{}
	}
	tr.info = &metainfo.Info{}
	tr.rememberStreamPeers(now)
	if len(tr.streamHints(now).ranks) != 0 {
		t.Fatal("unqualified hint")
	}
	for i := range 10 {
		tr.conns[testStreamCandidate(uint16(1+i), now)] = struct{}{}
	}
	private := true
	tr.info.Private = &private
	tr.rememberStreamPeers(now)
	tr.info = nil
	tr.rememberStreamPeers(now)
	if len(cl.streamDials.history.recent) != 0 {
		t.Fatal("private or unknown swarm retained")
	}
	tr.info = &metainfo.Info{}
	for i := range streamHistoryLimit + 4 {
		tr.infoHash[0] = byte(i)
		tr.rememberStreamPeers(now.Add(time.Duration(i) * time.Millisecond))
	}
	if len(cl.streamDials.history.recent) != streamHistoryLimit || len(tr.streamHints(now).ranks) != streamHintLimit {
		t.Fatal("history limit")
	}
	if len(tr.streamHints(now.Add(16*time.Minute)).ranks) != 0 {
		t.Fatal("expired")
	}
	tr.info.Private = &private
	if len(tr.streamHints(now).ranks) != 0 {
		t.Fatal("private")
	}
	tr.info.Private = nil
	tr.stream.attempts = 64
	if len(tr.streamHints(now).ranks) != 0 {
		t.Fatal("late dial")
	}
	tr.stream.attempts = 0
	tr.stream.dialUntil = time.Time{}
	if len(tr.streamHints(now).ranks) != 0 {
		t.Fatal("background")
	}
}

func TestStarvedStreamRotatesEvenWithChokedConnections(t *testing.T) {
	sock := stalledStreamSocket{done: make(chan struct{})}
	cfg := NewDefaultClientConfig()
	cfg.StreamDials = true
	cfg.HalfOpenConnsPerTorrent = 1
	cfg.MinDialTimeout = 40 * time.Millisecond
	cl := &Client{config: cfg, conns: []socket{sock}}
	tr := &Torrent{cl: cl, maxEstablishedConns: 25, halfOpen: map[string]Peer{"a": {}}, conns: map[*connection]struct{}{}}
	for range 6 {
		tr.conns[&connection{PeerChoked: true}] = struct{}{}
	}
	tr.peers.om = btree.New(2)
	tr.peers.om.ReplaceOrInsert(prioritizedPeersItem{prio: 1})
	tr.stream.lanes = []StreamLane{{ID: 1}, {ID: 2}}
	if tr.rotateStreamDial() {
		t.Fatal("healthy reader")
	}
	tr.stream.lanes[1].Starved = true
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	_, rotated := cl.dialFirst(ctx, "127.0.0.1:6882", tr)
	if !rotated || time.Since(start) < cfg.MinDialTimeout || tr.stream.starvedRotations != 1 || ctx.Err() != nil {
		t.Fatal("blocked reader still waiting for nominal timeout")
	}
	select {
	case <-sock.done:
	case <-ctx.Done():
		t.Fatal("transport leak")
	}
	tr.peers.om.Clear(false)
	if tr.rotateStreamDial() {
		t.Fatal("sparse swarm")
	}
}
