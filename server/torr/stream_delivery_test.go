package torr

import (
	"bytes"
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
