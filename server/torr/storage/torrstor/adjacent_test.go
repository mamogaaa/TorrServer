package torrstor

import (
	"fmt"
	"github.com/anacrolix/torrent/metainfo"
	"net/http/httptest"
	"server/hybrid"
	"testing"
	"time"
)

func TestAdjacentTwoPlaybackReaders(t *testing.T) {
	c, tor := newPlanTestStore(t, &metainfo.Info{Name: "large.mkv", PieceLength: 4 * MiB, Length: 64 * 4 * MiB, Pieces: make([]byte, 64*20)}, 256*MiB, 7<<30, 980<<30)
	open := func(i int, query, kind string) *Reader {
		r := c.NewReader(tor.Files()[0])
		req := httptest.NewRequest("GET", "/stream?bitrate_bps=91448760&"+query, nil)
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", i*4*MiB, (i+1)*4*MiB-1))
		r.Hints(req, kind)
		t.Cleanup(r.Classify(kind != "playback"))
		r.TrackHTTP()
		if _, e := r.Seek(int64(i)*4*MiB, 0); e != nil {
			t.Fatal(e)
		}
		r.beforeRead()
		return r
	}
	a := open(0, "sid=user", "playback")
	b := open(1, "sid=user", "playback")
	if n := len(c.GetState().Plan); n != 2 {
		t.Fatal("unconfirmed", n)
	}
	a.afterRead(MiB, nil)
	a.HTTPWrite(MiB, false)
	s := c.GetState()
	if len(s.Plan) < 12 || len(s.Plan) > 18 || s.Plan[0].Priority != 5 || s.Plan[1].Priority != 5 {
		t.Fatal("bad paired demand", len(s.Plan))
	}
	if e := hybrid.Default.Configure(tor.InfoHash().HexString(), hybrid.Policy{}, 64*4*MiB); e != nil {
		t.Fatal(e)
	}
	c.planner.Lock()
	c.replan(time.Now())
	c.planner.Unlock()
	if n := len(c.GetState().Plan); n != 2 {
		t.Fatal("prefetch disabled", n)
	}
	if e := hybrid.Default.Configure(tor.InfoHash().HexString(), hybrid.Policy{Prefetch: true}, 64*4*MiB); e != nil {
		t.Fatal(e)
	}
	c.CloseReader(b)
	if n := len(c.GetState().Plan); n != 1 {
		t.Fatal("cancel left speculative window", n)
	}
	for _, tc := range []struct {
		i           int
		query, kind string
	}{{1, "sid=other", "playback"}, {1, "sid=user&generation=0", "playback"}, {1, "sid=user", "preview"}, {1, "sid=user&contiguous=0", "playback"}, {38, "sid=user", "playback"}, {1, "", "playback"}} {
		other := open(tc.i, tc.query, tc.kind)
		if n := len(c.GetState().Plan); n > 2 {
			t.Fatal(tc, n)
		}
		c.CloseReader(other)
	}
	a.offset = MiB
	a.beforeRead()
	a.afterRead(3*MiB, nil)
	a.HTTPWrite(3*MiB, false)
	a.HTTPFinish(true)
	c.CloseReader(a)
	if len(c.GetState().Plan) != 0 {
		t.Fatal("orphaned")
	}
	b = open(1, "sid=user", "playback")
	if n := len(c.GetState().Plan); n < 12 {
		t.Fatal("serial continuation", n)
	}
	seek := open(40, "sid=user&generation=1", "playback")
	if s := c.GetState(); s.Plan[40].Priority != 5 || len(s.Plan) > 2 {
		t.Fatal("seek", len(s.Plan))
	}
	c.CloseReader(b)
	c.CloseReader(seek)
}
