package torrent

import (
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

func TestRetryUsesAgeOfExactRequest(t *testing.T) {
	var torrent Torrent
	var blocked request
	next := blocked
	next.Begin = 16384
	torrent.lastRequested = map[request]requestTimer{
		blocked: {sent: time.Now().Add(-400 * time.Millisecond)},
	}
	if got := torrent.streamRetryDelay(blocked); got != 5*time.Millisecond {
		t.Fatalf("overdue block got %v", got)
	}
	if got := torrent.streamRetryDelay(next); got != 250*time.Millisecond {
		t.Fatalf("unrelated block got %v", got)
	}
}

func TestStreamRetryLatePeer(t *testing.T) {
	var r request
	tr := &Torrent{
		info:              &metainfo.Info{Pieces: make([]byte, 20)},
		networkingEnabled: true,
		chunkSize:         16384,
		pendingRequests:   make(map[request]int),
		lastRequested:     make(map[request]requestTimer),
	}
	tr.pieces = []Piece{{t: tr}}
	tr.pendingPieces.Set(0, PiecePriorityNow.BitmapPriority())
	tr.stream.priority = map[int]int{0: 5}
	if d := tr.retryBlocked(r); d != streamRetryAge {
		t.Fatalf("no first request yet, got %v", d)
	}
	tr.pendingRequests[r] = 1
	tr.lastRequested[r] = requestTimer{sent: time.Now()}
	if d := tr.retryBlocked(r); d <= 100*time.Millisecond || d > streamRetryAge {
		t.Fatalf("first peer should still have its grace period, got %v", d)
	}
	tr.lastRequested[r] = requestTimer{sent: time.Now().Add(-time.Second)}
	if d := tr.retryBlocked(r); d != 100*time.Millisecond {
		t.Fatalf("wait for another peer, got %v", d)
	}
	tr.pendingRequests[r] = 2
	if tr.retryBlocked(r) != 0 {
		t.Fatal("already duplicated")
	}
	tr.pendingRequests[r] = 1
	tr.stream.priority[0] = 1
	if tr.retryBlocked(r) != 0 {
		t.Fatal("demoted")
	}
	tr.stream.priority[0] = 5
	tr.pieces[0].dirtyChunks.Set(0, true)
	if tr.retryBlocked(r) != 0 {
		t.Fatal("already received")
	}
}
