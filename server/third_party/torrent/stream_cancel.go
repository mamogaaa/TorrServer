package torrent

import (
	"slices"
	"time"
)

// StreamCancelStats counts per-peer requests, including duplicates. Bytes
// denotes the payload requested by the queued CANCELs, not bytes saved.
// Useful late data was missing and written to storage; piece verification
// may still be pending. All fields are cumulative for this torrent.
type StreamCancelStats struct {
	Requests, Bytes, DuplicateRequests uint64
	LateBlocks, LateBytes              uint64
	UsefulLateBlocks, UsefulLateBytes  uint64
}

func (t *Torrent) StreamCancellations() StreamCancelStats {
	t.cl.rLock()
	defer t.cl.rUnlock()
	return t.stream.cancellations
}

// All demand sources have already updated the piece priorities. A lower
// priority still counts as demand, including a technical reader, another
// stream, an explicit DownloadPieces job or a file priority. Scan the live
// queues once per changed batch rather than once per retired piece.
func (t *Torrent) cancelUnusedRequests() {
	t.cancelExceptRange(nil, 0)
}

func (t *Torrent) cancelExceptRange(owners map[int]uint64, completed uint64, partial ...int) bool {
	kept := false
	for c := range t.conns {
		for r := range c.requests {
			i := int(r.Index)
			if t.piecePriority(i) == PiecePriorityNone && !t.wantPieceIndex(i) {
				if (completed != 0 && owners[i] == completed) || slices.Contains(partial, i) {
					kept = true
					continue
				}
				c.postCancel(r, false)
			}
		}
	}
	return kept
}

// A peer can cross an in-flight reply with our CANCEL. Bound the number
// of outstanding exceptions per peer even if it never acknowledges them.
// The wire carries no request ID: when the same block is reissued to the
// same peer the first response satisfies live demand and only an extra
// response is attributable to a cancellation.
const maxCancelledReplies = 2048
const cancelledReplyGrace = 30 * time.Second

type cancelledReply struct {
	req   request
	until time.Time
}

type cancelledReplies struct {
	entries []cancelledReply
	next    int
}

func (h *cancelledReplies) add(req request, now time.Time) {
	entry := cancelledReply{req, now.Add(cancelledReplyGrace)}
	if len(h.entries) < maxCancelledReplies {
		h.entries = append(h.entries, entry)
		return
	}
	h.entries[h.next] = entry
	h.next = (h.next + 1) % maxCancelledReplies
}

// Only scan on replies outside the regular request set, never on a hit.
func (h *cancelledReplies) take(req request, now time.Time) bool {
	for i := range h.entries {
		e := &h.entries[i]
		if e.req == req && now.Before(e.until) {
			*e = cancelledReply{}
			return true
		}
	}
	return false
}

// Only call for a request being cancelled on the wire, never on a
// disconnect, peer choke, rejection or normal completion.
func (c *connection) cancelRequest(r request, duplicate bool) bool {
	if !c.deleteRequest(r) {
		return false
	}
	delete(c.validReceiveChunks, r)
	c.lateReplies.add(r, time.Now())
	s := &c.t.stream.cancellations
	s.Requests++
	s.Bytes += uint64(r.Length)
	if duplicate {
		s.DuplicateRequests++
	}
	return true
}
