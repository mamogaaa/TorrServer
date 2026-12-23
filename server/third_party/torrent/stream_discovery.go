package torrent

import "time"

// Optional lookup-only interface. Never use Announce as a fallback: external
// DhtServer implementations may register the peer even with a zero port.
type streamPeerFinder interface {
	LookupPeers([20]byte) (DhtAnnounce, error)
}

func (s AnacrolixDhtServerWrapper) LookupPeers(hash [20]byte) (DhtAnnounce, error) {
	a, err := s.Server.AnnounceTraversal(hash)
	if err != nil {
		return nil, err
	}
	return anacrolixDhtAnnounceWrapper{a}, nil
}

type streamDiscovery struct {
	wake                  chan struct{}
	next                  time.Time
	calls, values, failed uint64
}

func (t *Torrent) StreamDiscovery() (lookups, values, failed uint64) {
	t.cl.rLock()
	defer t.cl.rUnlock()
	d := &t.stream.discovery
	return d.calls, d.values, d.failed
}

// Called under the client lock. Only refresh a depleted reserve for a known
// public swarm. The regular announcer already retries if we have no peers.
func (t *Torrent) needsStreamPeers(now time.Time) bool {
	cl := t.cl
	if !cl.config.StreamDials || cl.config.NoDHT || !cl.config.PeriodicallyAnnounceTorrentsToDht ||
		t.closed.IsSet() || cl.closed.IsSet() || !t.networkingEnabled || !t.haveInfo() || t.isPrivate() ||
		now.Before(t.stream.discovery.next) || now.Before(cl.streamDials.nextLookup) ||
		len(t.conns) == 0 || len(t.conns) >= t.maxEstablishedConns || t.peers.Len() != 0 {
		return false
	}
	for _, l := range t.stream.lanes {
		if l.Starved || l.Underfed {
			return true
		}
	}
	return false
}

// Only the DHT worker between normal announces can receive this unbuffered
// signal. No queued work survives a seek, recovery or a closed torrent.
func (t *Torrent) signalStreamDiscovery(now time.Time) {
	if t.stream.discovery.wake == nil || !t.needsStreamPeers(now) {
		return
	}
	select {
	case t.stream.discovery.wake <- struct{}{}:
	default:
	}
}

func (t *Torrent) refreshStreamPeers(s streamPeerFinder) {
	cl := t.cl
	cl.lock()
	now := time.Now()
	if !t.needsStreamPeers(now) {
		cl.unlock()
		return
	}
	d := &t.stream.discovery
	d.calls++
	// Two early opportunities. Further recovery is paced like an ordinary
	// DHT traversal. Multiple reads share both per-torrent and client gates.
	delay := dhtAnnounceInterval
	if d.calls == 1 {
		delay = 30 * time.Second
	}
	d.next = now.Add(delay)
	cl.streamDials.nextLookup = now.Add(5 * time.Second)
	cl.unlock()

	ps, err := s.LookupPeers(t.infoHash)
	if err != nil {
		cl.lock()
		d.failed++
		cl.unlock()
		return
	}
	// Traversal workers can still be sending their last batch when Stop
	// is called. Drain those sends so the traversal can finish and close.
	peers := ps.Peers()
	defer func() {
		ps.Close()
		for range peers {
		}
	}()
	done := t.Closed()
	timer := time.NewTimer(6 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-done:
			return
		case <-timer.C:
			return
		case batch, ok := <-peers:
			if !ok {
				return
			}
			cl.lock()
			if t.closed.IsSet() || !t.networkingEnabled || !t.haveInfo() || t.isPrivate() ||
				!time.Now().Before(t.stream.dialUntil) {
				cl.unlock()
				return
			}
			for _, p := range batch.Peers {
				if p.Port == 0 {
					continue
				}
				d.values++
				t.addPeer(Peer{IP: p.IP[:], Port: p.Port, Source: peerSourceDHTGetPeers})
			}
			cl.unlock()
		}
	}
}
