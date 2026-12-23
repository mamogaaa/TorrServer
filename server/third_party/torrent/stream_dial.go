package torrent

import (
	"context"
	"time"
)

// A goroutine per peer waiting in rate.Limiter.Wait reserves future slots in
// FIFO order. Hundreds of background peers can delay a cold stream for tens of
// seconds. Reserve ONE slot at a time and decide who gets it after the wait.
type dialJob struct {
	t      *Torrent
	addr   IpPort
	source peerSource
}
type streamDialer struct {
	lastGrant  time.Time
	saved      int64
	nextLookup time.Time
	history    streamHistory
	queue      []dialJob
	running    bool
	seq        uint64
}

func (cl *Client) enqueueDial(j dialJob) {
	d := &cl.streamDials
	d.queue = append(d.queue, j)
	if !d.running {
		d.running = true
		go cl.dispatchDials()
	}
}

// Re-evaluate the oldest turn in each swarm on every grant. Give 1/5 of
// attempts to background discovery even during continuous playback.
func (d *streamDialer) next(now time.Time) int {
	pick := 0
	best := -1
	for i, j := range d.queue {
		if j.t.closed.IsSet() {
			return i
		}
		score := 0
		if d.seq%5 != 4 && now.Before(j.t.stream.dialUntil) {
			score = 1
		}
		if score > best || score == best && j.t.stream.lastDial < d.queue[pick].t.stream.lastDial {
			pick = i
			best = score
		}
	}
	return pick
}

// Retain up to 12 unused grants beyond the ordinary 10-token bucket.
// The only producer is a gap between grants longer than a full bucket.
// Credit belongs to the client, not to an HTTP range or torrent. A seek
// cannot refill the reserve, and sustained dialing stays at 10 per second.
func (d *streamDialer) recharge(now time.Time) {
	if d.lastGrant.IsZero() {
		d.saved = 12
	} else if gap := now.Sub(d.lastGrant) - time.Second; gap > 0 {
		d.saved = min(12, d.saved+int64(gap/(100*time.Millisecond)))
	}
	d.lastGrant = now
}

// Called with the client lock after fair selection. Never move a video
// ahead of another swarm or consume an ordinary background turn.
func (d *streamDialer) spend(t *Torrent, now time.Time) bool {
	if d.saved == 0 || len(t.conns) >= 4 || !now.Before(t.stream.dialUntil) {
		return false
	}
	for _, l := range t.stream.lanes {
		if l.ColdHead {
			d.saved--
			d.lastGrant = now
			t.stream.idleDials++
			return true
		}
	}
	return false
}

func (cl *Client) dispatchDials() {
	d := &cl.streamDials
	for {
		if cl.dialRateLimiter.Wait(context.Background()) != nil {
			return
		}
		cl.lock()
		if cl.closed.IsSet() {
			d.queue = nil
			d.running = false
			cl.unlock()
			return
		}
		d.recharge(time.Now())
		granted := false
		for len(d.queue) > 0 {
			now := time.Now()
			i := d.next(now)
			if !d.queue[i].t.closed.IsSet() {
				if granted && !d.spend(d.queue[i].t, now) {
					break
				}
				i = d.preferRediscovered(i, now)
			}
			j := d.queue[i]
			copy(d.queue[i:], d.queue[i+1:])
			d.queue[len(d.queue)-1] = dialJob{}
			d.queue = d.queue[:len(d.queue)-1]
			if j.t.closed.IsSet() {
				cl.noLongerHalfOpen(j.t, j.addr.String())
				continue
			}
			d.seq++
			j.t.stream.lastDial = d.seq
			j.t.stream.attempts++
			go cl.outgoingConnection(j.t, j.addr, j.source)
			granted = true
		}
		more := len(d.queue) != 0
		d.running = more
		cl.unlock()
		if !more {
			return
		}
	}
}

// Keep the normal timeout for sparse swarms, background work and streams
// with a healthy established peer pool. The ordinary dial limiter and all connection
// limits still apply to the next peer.
func (t *Torrent) rotateStreamDial() bool {
	t.cl.lock()
	defer t.cl.unlock()
	if t.closed.IsSet() || len(t.stream.lanes) == 0 ||
		len(t.halfOpen) < t.maxHalfOpen() || t.peers.Len() == 0 {
		return false
	}
	if len(t.conns) >= 4 {
		// Connections may all be choked or too slow to serve the head.
		starved := false
		for _, l := range t.stream.lanes {
			if l.Starved {
				starved = true
				break
			}
		}
		if !starved {
			return false
		}
		t.stream.starvedRotations++
	}
	t.stream.rotations++
	return true
}

func (t *Torrent) StreamDials() (queued int, total, rotations uint64) {
	t.cl.rLock()
	defer t.cl.rUnlock()
	for _, j := range t.cl.streamDials.queue {
		if j.t == t {
			queued++
		}
	}
	return queued, t.stream.attempts, t.stream.rotations
}

// StreamDialProgress reports aggregate counters only, with no peer identifiers.
func (t *Torrent) StreamDialProgress() (starved, preferred, idleDials uint64) {
	t.cl.rLock()
	defer t.cl.rUnlock()
	return t.stream.starvedRotations, t.stream.preferred, t.stream.idleDials
}
