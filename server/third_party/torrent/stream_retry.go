package torrent

import (
	"time"

	pp "github.com/anacrolix/torrent/peer_protocol"
)

type requestTimer struct {
	*time.Timer
	sent time.Time
}

const streamRetryAge = 250 * time.Millisecond

// Adjacent chunks can be in flight together. Do not start a fresh 250 ms
// wait when the reader reaches each successive hole in the same response.
// Only the exact blocking request can be retried, even when it is overdue.
func (t *Torrent) streamRetryDelay(req request) time.Duration {
	if delay := t.streamRetryRemaining(req); delay > 0 {
		return delay
	}
	return 5 * time.Millisecond
}

func (t *Torrent) streamRetryRemaining(req request) time.Duration {
	t.lastRequestedMu.Lock()
	stamp, ok := t.lastRequested[req]
	t.lastRequestedMu.Unlock()
	if !ok {
		return streamRetryAge
	}
	delay := streamRetryAge - time.Since(stamp.sent)
	if delay > 0 && delay < 5*time.Millisecond {
		return 5 * time.Millisecond
	}
	return delay
}

// Called with the client lock held, like the normal connection writer.
// Only the chunk directly blocking a responsive read may bypass the ordinary
// duplicate timer. Let the usual receive path cancel the loser.
// A positive result rearms the waiting reader's timer under the client
// lock. Stop after one rescue or when the request loses its urgency.
func (t *Torrent) retryBlocked(req request) time.Duration {
	i := int(req.Index)
	if t.closed.IsSet() || !t.networkingEnabled || t.stream.priority[i] != 5 ||
		!t.wantPieceIndex(i) || t.haveChunk(req) || t.pendingRequests[req] > 1 {
		return 0
	}
	// A cold reader can precede both the first request and the first
	// unchoke. Measure the grace period from the actual wire request.
	if t.pendingRequests[req] == 0 {
		return streamRetryAge
	}
	if remaining := t.streamRetryRemaining(req); remaining > 0 {
		return remaining
	}
	var best *connection
	var bestDelay time.Duration
	for c := range t.conns {
		if _, already := c.requests[req]; already || c.closed.IsSet() ||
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
		return 100 * time.Millisecond
	}
	// A late HAVE can arrive when every other chunk has been assigned.
	// The ordinary writer then has no reason to express interest yet.
	post := func(msg pp.Message) bool { best.Post(msg); return true }
	best.SetInterested(true, post)
	best.request(req, post)
	t.stream.retries++
	return 0
}

func (t *Torrent) StreamRetries() uint64 {
	t.cl.rLock()
	defer t.cl.rUnlock()
	return t.stream.retries
}
