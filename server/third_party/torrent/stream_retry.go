package torrent

import (
	"time"

	pp "github.com/anacrolix/torrent/peer_protocol"
)

type requestTimer struct {
	*time.Timer
	sent time.Time
}

// Adjacent chunks can be in flight together. Do not start a fresh 250 ms
// wait when the reader reaches each successive hole in the same response.
// Only the exact blocking request can be retried, even when it is overdue.
func (t *Torrent) streamRetryDelay(req request) time.Duration {
	const after = 250 * time.Millisecond
	t.lastRequestedMu.Lock()
	stamp, ok := t.lastRequested[req]
	t.lastRequestedMu.Unlock()
	if !ok {
		return after
	}
	remain := after - time.Since(stamp.sent)
	if remain < 5*time.Millisecond {
		return 5 * time.Millisecond
	}
	return remain
}

// Called with the client lock held, like the normal connection writer.
// Only the chunk directly blocking a responsive read may bypass the ordinary
// duplicate timer. Let the usual receive path cancel the loser.
func (t *Torrent) retryBlocked(req request) {
	i := int(req.Index)
	if t.closed.IsSet() || !t.networkingEnabled || t.stream.priority[i] != 5 ||
		!t.wantPieceIndex(i) || t.haveChunk(req) || t.pendingRequests[req] != 1 {
		return
	}
	var best *connection
	var bestDelay time.Duration
	for c := range t.conns {
		if _, already := c.requests[req]; already || c.closed.IsSet() || !c.Interested ||
			c.PeerChoked || !c.PeerHasPiece(i) || len(c.requests) >= c.nominalMaxRequests() {
			continue
		}
		// Estimate time at the back of this peer's queue. Include a small
		// prior so a new, empty connection is usable without samples.
		delay := (c.totalExpectingTime() + 150*time.Millisecond) /
			time.Duration(c.chunksReceivedWhileExpecting+1) * time.Duration(len(c.requests)+1)
		if best == nil || delay < bestDelay {
			best, bestDelay = c, delay
		}
	}
	if best == nil {
		return
	}
	best.request(req, func(msg pp.Message) bool { best.Post(msg); return true })
	t.stream.retries++
}

func (t *Torrent) StreamRetries() uint64 {
	t.cl.rLock()
	defer t.cl.rUnlock()
	return t.stream.retries
}
