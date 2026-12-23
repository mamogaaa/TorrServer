package torrent

import (
	"errors"
	"testing"
	"time"

	"github.com/anacrolix/dht/v2"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/google/btree"
)

func discoveryTorrent() *Torrent {
	cfg := NewDefaultClientConfig()
	cfg.StreamDials = true
	cl := &Client{config: cfg}
	tr := &Torrent{cl: cl, info: &metainfo.Info{}, networkingEnabled: true, maxEstablishedConns: 25, conns: map[*connection]struct{}{new(connection): {}}}
	tr.peers.om = btree.New(2)
	tr.stream.lanes = []StreamLane{{Starved: true}}
	tr.stream.dialUntil = time.Now().Add(time.Minute)
	return tr
}

func TestStreamDiscoveryGuards(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name   string
		change func(*Torrent)
	}{
		{"disabled", func(tr *Torrent) { tr.cl.config.NoDHT = true }},
		{"legacy", func(tr *Torrent) { tr.cl.config.StreamDials = false }},
		{"no periodic discovery", func(tr *Torrent) { tr.cl.config.PeriodicallyAnnounceTorrentsToDht = false }},
		{"unknown", func(tr *Torrent) { tr.info = nil }},
		{"private", func(tr *Torrent) { v := true; tr.info.Private = &v }},
		{"offline", func(tr *Torrent) { tr.networkingEnabled = false }},
		{"healthy", func(tr *Torrent) { tr.stream.lanes[0].Starved = false }},
		{"background", func(tr *Torrent) { tr.stream.lanes = nil }},
		{"full", func(tr *Torrent) { tr.maxEstablishedConns = 1 }},
		{"reserve", func(tr *Torrent) { tr.peers.om.ReplaceOrInsert(prioritizedPeersItem{prio: 1}) }},
		{"no connections", func(tr *Torrent) { tr.conns = nil }},
		{"client cooldown", func(tr *Torrent) { tr.cl.streamDials.nextLookup = now.Add(time.Second) }},
		{"swarm cooldown", func(tr *Torrent) { tr.stream.discovery.next = now.Add(time.Second) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := discoveryTorrent()
			if !tr.needsStreamPeers(now) {
				t.Fatal("baseline disabled")
			}
			tc.change(tr)
			if tr.needsStreamPeers(now) {
				t.Fatal("unexpected lookup")
			}
		})
	}
}

type discoveryFinder struct {
	DhtServer
	replies chan dht.PeersValues
	lookup  chan struct{}
	stopped chan struct{}
	fail    bool
}

func (s *discoveryFinder) LookupPeers([20]byte) (DhtAnnounce, error) {
	if s.fail {
		return nil, errors.New("no nodes")
	}
	close(s.lookup)
	return s, nil
}
func (s *discoveryFinder) Peers() <-chan dht.PeersValues { return s.replies }
func (s *discoveryFinder) Close()                        { close(s.stopped) }

func TestStreamDiscoveryBackoff(t *testing.T) {
	tr := discoveryTorrent()
	tr.stream.lanes = []StreamLane{{Underfed: true}}
	s := &discoveryFinder{fail: true}
	start := time.Now()
	tr.refreshStreamPeers(s)
	tr.refreshStreamPeers(s)
	if n, _, e := tr.StreamDiscovery(); n != 1 || e != 1 {
		t.Fatalf("calls=%d errors=%d", n, e)
	}
	if tr.stream.discovery.next.Before(start.Add(30*time.Second)) || tr.cl.streamDials.nextLookup.Before(start.Add(5*time.Second)) {
		t.Fatal("cooldown missing")
	}
	tr.stream.discovery.next = time.Time{}
	tr.cl.streamDials.nextLookup = time.Time{}
	tr.refreshStreamPeers(s)
	if tr.stream.discovery.next.Before(start.Add(5 * time.Minute)) {
		t.Fatal("repeated retries")
	}
}

func TestStreamDiscoveryCancelDrainsLateResponses(t *testing.T) {
	tr := discoveryTorrent()
	s := &discoveryFinder{replies: make(chan dht.PeersValues), lookup: make(chan struct{}), stopped: make(chan struct{})}
	done := make(chan struct{})
	go func() { tr.refreshStreamPeers(s); close(done) }()
	select {
	case <-s.lookup:
	case <-time.After(time.Second):
		t.Fatal("no lookup")
	}
	tr.cl.lock()
	tr.stream.dialUntil = time.Time{}
	tr.cl.unlock()
	go func() { s.replies <- dht.PeersValues{}; s.replies <- dht.PeersValues{}; close(s.replies) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("traversal stuck")
	}
	select {
	case <-s.stopped:
	default:
		t.Fatal("not stopped")
	}
}

type discoveryAnnouncer struct {
	*discoveryFinder
	ordinary chan struct{}
}

func (s *discoveryAnnouncer) Announce([20]byte, int, bool) (DhtAnnounce, error) {
	close(s.ordinary)
	first := &discoveryFinder{replies: make(chan dht.PeersValues), stopped: make(chan struct{})}
	close(first.replies)
	return first, nil
}

func TestStreamDiscoveryDuringRegularSleep(t *testing.T) {
	tr := discoveryTorrent()
	cl := tr.cl
	cl.config.Seed = true
	cl.streamDials.running = true // capture dispatched jobs without opening sockets
	cl.peerID[0] = 1
	tr.halfOpen = make(map[string]Peer)
	tr.peers.getPrio = func(p Peer) peerPriority { return peerPriority(p.Port) }
	tr.wantPeersEvent.Set()
	s := &discoveryAnnouncer{discoveryFinder: &discoveryFinder{replies: make(chan dht.PeersValues, 1), lookup: make(chan struct{}), stopped: make(chan struct{})}, ordinary: make(chan struct{})}
	s.replies <- dht.PeersValues{Peers: []dht.Peer{{IP: []byte{192, 0, 2, 4}, Port: 6881}, {IP: []byte{192, 0, 2, 4}, Port: 0}}}
	close(s.replies)
	exit := make(chan struct{})
	go func() { tr.dhtAnnouncer(s); close(exit) }()
	defer func() {
		cl.lock()
		tr.closed.Set()
		cl.unlock()
		select {
		case <-exit:
		case <-time.After(time.Second):
			t.Fatal("DHT worker leaked")
		}
	}()
	select {
	case <-s.ordinary:
	case <-time.After(time.Second):
		t.Fatal("no normal announcement")
	}
	cl.lock()
	limited := time.Until(tr.stream.discovery.next) > 10*time.Second
	tr.stream.discovery.next = time.Time{}
	cl.unlock()
	if !limited {
		t.Fatal("missing initial delay")
	}
	timeout := time.After(2 * time.Second)
	for {
		select {
		case <-s.stopped:
			cl.lock()
			defer cl.unlock()
			if tr.numDHTAnnounces != 1 || tr.stream.discovery.calls != 1 || tr.stream.discovery.values != 1 ||
				len(cl.streamDials.queue) != 1 || cl.streamDials.queue[0].source != peerSourceDHTGetPeers {
				t.Fatal("lookup did not use the normal dial queue")
			}
			return
		case <-timeout:
			t.Fatal("no recovery lookup")
		case <-time.After(time.Millisecond):
			cl.lock()
			tr.signalStreamDiscovery(time.Now())
			cl.unlock()
		}
	}
}
