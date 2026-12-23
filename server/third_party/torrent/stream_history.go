package torrent

import (
	"hash/maphash"
	"net/netip"
	"sort"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/google/btree"
)

// A hint may reorder a candidate already supplied by normal discovery. It
// cannot create a peer, dial an old endpoint or take another swarm's turn.
// All accesses are under the Client lock. Only process-local fingerprints
// survive Drop, never IP addresses, peer IDs or connections.
const streamHistoryTTL = 15 * time.Minute
const streamHistoryLimit = 64
const streamHintLimit = 6

type streamHistory struct {
	seed   maphash.Seed
	recent map[metainfo.Hash]streamHints
}
type streamHints struct {
	until time.Time
	ranks map[uint64]int
}

func (h *streamHistory) key(a IpPort) uint64 {
	ip, ok := netip.AddrFromSlice(a.IP)
	if !ok || a.Port == 0 {
		return 0
	}
	return maphash.Comparable(h.seed, netip.AddrPortFrom(ip.Unmap(), a.Port))
}

func (t *Torrent) rememberStreamPeers(now time.Time) {
	if t.cl == nil || t.cl.config == nil || !t.cl.config.StreamDials || t.cl.closed.IsSet() ||
		!t.haveInfo() || t.isPrivate() || t.stream.dialUntil.IsZero() {
		return
	}
	h := &t.cl.streamDials.history
	type sample struct {
		key   uint64
		bytes int64
	}
	var peers []sample
	for c := range t.conns {
		n := c.stats.BytesReadUsefulData.Int64()
		if !c.outgoing || n < 256<<10 || c.stats.PiecesDirtiedGood.Int64() == 0 ||
			c.stats.PiecesDirtiedBad.Int64() != 0 || now.Sub(c.lastUsefulChunkReceived) > 2*time.Minute {
			continue
		}
		if h.recent == nil {
			h.seed = maphash.MakeSeed()
			h.recent = make(map[metainfo.Hash]streamHints)
		}
		if k := h.key(c.remoteAddr); k != 0 {
			peers = append(peers, sample{k, n})
		}
	}
	if len(peers) == 0 {
		return
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].bytes > peers[j].bytes })
	delete(h.recent, t.infoHash)
	var oldest metainfo.Hash
	var earliest time.Time
	for ih, v := range h.recent {
		if !now.Before(v.until) {
			delete(h.recent, ih)
			continue
		}
		if earliest.IsZero() || v.until.Before(earliest) {
			earliest = v.until
			oldest = ih
		}
	}
	if len(h.recent) >= streamHistoryLimit {
		delete(h.recent, oldest)
	}
	hints := streamHints{until: now.Add(streamHistoryTTL), ranks: make(map[uint64]int)}
	for i, p := range peers[:min(int64(len(peers)), streamHintLimit)] {
		hints.ranks[p.key] = streamHintLimit - i
	}
	h.recent[t.infoHash] = hints
}

// Only the first few attempts of a new playback benefit. Normal BEP 40
// ordering takes over once the viewer is served. Never use private or
// unknown metadata, including a magnet still waiting for its info dict.
func (t *Torrent) streamHints(now time.Time) streamHints {
	if !t.cl.config.StreamDials || !now.Before(t.stream.dialUntil) ||
		t.stream.attempts >= 64 || !t.haveInfo() || t.isPrivate() {
		return streamHints{}
	}
	h := t.cl.streamDials.history.recent[t.infoHash]
	if !now.Before(h.until) || len(h.ranks) == 0 {
		return streamHints{}
	}
	return h
}

func (t *Torrent) nextStreamPeer(now time.Time) Peer {
	h := t.streamHints(now)
	if len(h.ranks) > 0 {
		best := 0
		var pick btree.Item
		t.peers.om.Descend(func(i btree.Item) bool {
			p := i.(prioritizedPeersItem).p
			if rank := h.ranks[t.cl.streamDials.history.key(p.addr())]; rank > best {
				pick = i
				best = rank
			}
			return best < streamHintLimit
		})
		if pick != nil {
			return t.peers.om.Delete(pick).(prioritizedPeersItem).p
		}
	}
	return t.peers.PopMax()
}

// Called after the fair scheduler selects a swarm. Consume each hint once,
// including on failure, so an unavailable endpoint cannot monopolize retries.
func (d *streamDialer) preferRediscovered(pick int, now time.Time) int {
	t := d.queue[pick].t
	h := t.streamHints(now)
	if len(h.ranks) == 0 {
		return pick
	}
	best := 0
	var key uint64
	for i, j := range d.queue {
		if j.t != t {
			continue
		}
		k := d.history.key(j.addr)
		if rank := h.ranks[k]; rank > best {
			best, key, pick = rank, k, i
		}
	}
	if best > 0 {
		delete(h.ranks, key)
		t.stream.preferred++
	}
	return pick
}
