package torrent

import (
	"testing"
	"time"
)

func TestStreamPipeColdBounds(t *testing.T) {
	var p streamPipe
	now := time.Unix(100, 0)
	for _, tc := range []struct{ peers, advertised, want int }{{1, 250, 32}, {2, 250, 8}, {1, 3, 3}, {6, 250, 4}, {9, 250, 2}, {40, 1, 1}} {
		if got := p.limit(now, tc.peers, tc.advertised, time.Second); got != tc.want {
			t.Fatal(tc, got)
		}
	}
	p.begin(now)
	p.begin(now.Add(200 * time.Millisecond))
	if got := p.limit(now.Add(300*time.Millisecond), 1, 250, time.Second); got != 2 {
		t.Fatal("stalled peer", got)
	}
}

func TestStreamPipePauseResume(t *testing.T) {
	var p streamPipe
	start := time.Unix(100, 0)
	p.begin(start)
	for i := 1; i <= 128; i++ {
		p.delivered(start.Add(time.Duration(i) * time.Millisecond))
	}
	now := start.Add(128 * time.Millisecond)
	p.stop(now)
	if got := p.limit(now, 1, 250, time.Second); got != 250 {
		t.Fatal("saturated", got)
	}
	now = now.Add(8 * time.Second)
	if p.busy(now) != 128*time.Millisecond {
		t.Fatal("charged player pause")
	}
	p.begin(now)
	if got := p.limit(now, 1, 250, time.Second); got != 32 {
		t.Fatal("idle restart", got)
	}
	p.delivered(now.Add(120 * time.Millisecond))
	if got := p.limit(now.Add(121*time.Millisecond), 1, 250, time.Second); got < 200 {
		t.Fatal("lost prior service", got)
	}
	p.stop(now.Add(122 * time.Millisecond))
	p.begin(now.Add(time.Minute))
	if p.chunks != 0 || p.elapsed != 0 {
		t.Fatal("stale capacity retained")
	}
}

func TestStreamPipeDecayAndAdvertisedLimit(t *testing.T) {
	now := time.Unix(100, 0)
	var p streamPipe
	p.begin(now)
	for i := 0; i < 2000; i++ {
		now = now.Add(time.Millisecond)
		p.delivered(now)
		if p.limit(now, 2, 12, time.Second) > 12 {
			t.Fatal("peer reqq exceeded")
		}
	}
	if p.limit(now, 1, 250, time.Second) < 150 {
		t.Fatal("could not fill fast connection")
	}
	for i := 0; i < 16; i++ {
		now = now.Add(150 * time.Millisecond)
		p.delivered(now)
	}
	if n := p.limit(now, 10, 250, time.Second); n > 6 {
		t.Fatal("slow peer still overcommitted", n)
	}
}

func TestStreamPipeOnlyForPlayback(t *testing.T) {
	c := &connection{t: &Torrent{requestStrategy: 3, duplicateRequestTimeout: time.Second}, PeerMaxRequests: 100}
	if c.nominalMaxRequests() != 2 {
		t.Fatal("changed ordinary connection")
	}
	c.t.stream.lanes = []StreamLane{{ID: 1, Pieces: []int{2}}}
	if c.nominalMaxRequests() != 8 {
		t.Fatal("no startup pipeline")
	}
	c.t.stream.lanes = nil
	if c.nominalMaxRequests() != 2 {
		t.Fatal("did not return to ordinary requests")
	}
}
