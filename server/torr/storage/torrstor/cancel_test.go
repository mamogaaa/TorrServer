package torrstor

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"server/torr/storage/state"
)

func newHTTPReader(t *testing.T, c *Cache, ctx context.Context, sid string) *Reader {
	t.Helper()
	r := c.NewReader(c.torrent.Files()[0])
	r.Hints(httptest.NewRequest("GET", "/stream?sid="+sid, nil), "playback")
	t.Cleanup(r.Classify(false))
	r.TrackHTTP()
	r.SetContext(ctx)
	return r
}

func waitPlan(t *testing.T, c *Cache, n int) *state.CacheState {
	t.Helper()
	for stop := time.Now().Add(250 * time.Millisecond); ; time.Sleep(time.Millisecond) {
		s := c.GetState()
		if len(s.Readers) == n {
			return s
		}
		if time.Now().After(stop) {
			t.Fatalf("want %d readers, got %d: %+v", n, len(s.Readers), s.Plan)
		}
	}
}

// Both clients are blocked on the same missing block. No handler calls
// Close until both cancellations have independently withdrawn demand.
func TestCancelSharedHTTPReaders(t *testing.T) {
	c, _ := newPlanTestCache(t)
	open := func(sid string) (*Reader, func()) {
		ctx, cancel := context.WithCancel(context.Background())
		r := newHTTPReader(t, c, ctx, sid)
		done := make(chan error, 1)
		go func() { _, err := r.Read(make([]byte, 1024)); done <- err }()
		return r, func() {
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Read: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("blocked read after cancel")
			}
		}
	}
	a, cancelA := open("a")
	waitPlan(t, c, 1)
	b, cancelB := open("b")
	s := waitPlan(t, c, 2)
	if s.Plan[0].Owner != b.flow.id {
		t.Fatalf("initial owner %+v", s.Plan)
	}
	cancelB()
	s = waitPlan(t, c, 1)
	if len(s.Plan) != 1 || s.Plan[0].Owner != a.flow.id || s.Pieces[0].Priority != 5 {
		t.Fatalf("surviving reader lost demand: %+v", s.Plan)
	}
	cancelA()
	if s = waitPlan(t, c, 0); len(s.Plan) != 0 || s.Pieces[0].Priority != 0 {
		t.Fatal("cancel retained demand")
	}
	c.CloseReader(a)
	c.CloseReader(b)
	if got := c.GetState().HTTPStats; got != (state.HTTPStats{HTTPCancelled: 2}) {
		t.Fatalf("accounting: %+v", got)
	}
}

// Model a writer that has not returned yet. There is no backend read to
// wake here, and a late Write result must not affect the rate or playback.
func TestCancelHTTPDuringWrite(t *testing.T) {
	c, _ := newPlanTestCache(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := newHTTPReader(t, c, ctx, "slow")
	r.beforeRead()
	r.afterRead(256, nil)
	if s := c.GetState(); s.Readers[0].ReadBytes != 256 || s.Readers[0].Sent != 0 {
		t.Fatal("read was counted as written")
	}
	cancel()
	if s := waitPlan(t, c, 0); len(s.Plan) != 0 {
		t.Fatal("cancel retained plan")
	}
	r.HTTPWrite(128, true)
	if r.flow.confirmed != 0 || r.flow.windowBytes != 0 || r.ConfirmDelivery(128, 128) {
		t.Fatal("cancelled data promoted playback")
	}
	r.HTTPFinish(false)
	c.CloseReader(r)
	s := c.GetState()
	last := s.Events[len(s.Events)-1]
	if last.Reason != "cancelled" || last.ReadBytes != 256 || last.Sent != 128 || last.DiscardedBytes != 128 || s.HTTPStats != (state.HTTPStats{HTTPCancelled: 1, HTTPSentBytes: 128, HTTPDiscardedBytes: 128}) {
		t.Fatalf("event %+v stats %+v", last, s.HTTPStats)
	}
}

func TestHTTPFinishOnce(t *testing.T) {
	c, _ := newPlanTestCache(t)
	for _, tc := range []struct {
		name     string
		readErr  error
		written  int
		complete bool
	}{
		{"complete", io.EOF, 256, true},
		{"read error", io.ErrUnexpectedEOF, 256, false},
		{"write error", nil, 64, false},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		r := newHTTPReader(t, c, ctx, "viewer")
		r.beforeRead()
		r.afterRead(256, tc.readErr)
		r.HTTPWrite(tc.written, tc.name == "write error")
		r.HTTPFinish(tc.complete)
		if tc.complete {
			cancel()
		} // completed response followed by handler cleanup
		c.CloseReader(r)
		cancel()
		s := c.GetState()
		if last := s.Events[len(s.Events)-1]; last.Reason != tc.name {
			t.Fatalf("got %+v, want %s", last, tc.name)
		}
	}
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	r := newHTTPReader(t, c, ctx, "timeout")
	r.beforeRead()
	r.HTTPFinish(false)
	c.CloseReader(r)
	s := c.GetState()
	want := state.HTTPStats{HTTPCompleted: 1, HTTPTimeouts: 1, HTTPWriteErrors: 1, HTTPReadErrors: 1, HTTPSentBytes: 576, HTTPDiscardedBytes: 192}
	if s.HTTPStats != want || s.Events[len(s.Events)-1].Reason != "timeout" {
		t.Fatalf("got %+v, want %+v", s.HTTPStats, want)
	}
}
