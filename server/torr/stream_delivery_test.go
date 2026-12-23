package torr

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestServeContentConfirmsDelivery(t *testing.T) {
	for _, c := range []struct {
		method, rng string
		code        int
		sent        int64
		plays       int
	}{
		{"HEAD", "", 200, 0, 0}, {"GET", "bytes=0-1", 206, 2, 0},
		{"GET", "bytes=2000000-", 416, 0, 0}, {"GET", "bytes=0-15,32-63", 206, 0, 0},
		{"GET", "bytes=50-524337", 206, 512 << 10, 1}, {"GET", "", 200, 512 << 10, 1},
	} {
		r := httptest.NewRequest(c.method, "/", nil)
		if c.rng != "" {
			r.Header.Set("Range", c.rng)
		}
		rec := httptest.NewRecorder()
		var got int64
		played := 0
		w := &playbackWriter{ResponseWriter: rec, threshold: 512 << 10, confirm: func(n, k int64) bool { got += n; return n >= k }, viewed: func() { played++ }}
		http.ServeContent(w, r, "movie.mkv", time.Time{}, bytes.NewReader(make([]byte, 1<<20)))
		w.finish()
		if rec.Code != c.code || got != c.sent || played != c.plays {
			t.Errorf("%+v => %d %d %d", c, rec.Code, got, played)
		}
	}
}

type failedPlayback struct{ http.ResponseWriter }

func (failedPlayback) Write(p []byte) (int, error) { return len(p) - 1, io.ErrClosedPipe }
func TestInterruptedPlayback(t *testing.T) {
	w := &playbackWriter{ResponseWriter: failedPlayback{httptest.NewRecorder()}, threshold: 1, confirm: func(n, k int64) bool { t.Fatal("failed write"); return true }}
	w.WriteHeader(206)
	w.Write([]byte("test"))
	w.finish()
}

// ServeContent stops copying on early EOF without returning an error.
// Short successful responses can be joined, but a truncated one cannot.
func TestHTTPDeliveryAccounting(t *testing.T) {
	for _, tc := range []struct {
		truncate                   bool
		wantConfirmed, wantWritten int
	}{
		{false, 1, 6},
		{true, 0, 2},
	} {
		rec := httptest.NewRecorder()
		rec.Header().Set("Content-Length", "6")
		confirmed, written := 0, 0
		w := &playbackWriter{
			ResponseWriter: rec, threshold: 4,
			record:  func(n int, failed bool) { written += n },
			confirm: func(n, k int64) bool { confirmed++; return false },
			report: func(ok bool) {
				if ok == tc.truncate {
					t.Fatalf("got complete=%t", ok)
				}
			},
		}
		w.WriteHeader(206)
		w.Write([]byte("ab"))
		if !tc.truncate {
			w.Write([]byte("cd"))
			w.Write([]byte("ef"))
		}
		w.finish()
		if confirmed != tc.wantConfirmed || written != tc.wantWritten {
			t.Errorf("got %d confirmations, %d bytes", confirmed, written)
		}
	}
}

type blockedPlaybackWriter struct {
	http.ResponseWriter
	entered, release chan struct{}
}

func (w blockedPlaybackWriter) Write(p []byte) (int, error) {
	close(w.entered)
	<-w.release
	return len(p), nil
}

func TestCancelWhileHTTPWriterBlocked(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rec := blockedPlaybackWriter{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
	confirmed, written := false, 0
	w := &playbackWriter{
		ResponseWriter: rec, threshold: 1, ctx: ctx,
		record:  func(n int, failed bool) { written += n },
		confirm: func(n, k int64) bool { confirmed = true; return false },
	}
	w.WriteHeader(206)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Write([]byte("test"))
		w.finish()
	}()
	<-rec.entered
	cancel()
	close(rec.release)
	<-done
	if confirmed || written != 4 {
		t.Fatalf("confirmed=%t written=%d", confirmed, written)
	}
	if n, err := w.Write([]byte("stale")); n != 0 || err != context.Canceled {
		t.Fatalf("late write: n=%d err=%v", n, err)
	}
}
