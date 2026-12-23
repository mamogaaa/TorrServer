package torrent

import (
	"testing"
	"time"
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
