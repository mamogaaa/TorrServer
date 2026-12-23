package torrstor

import (
	"context"
	"fmt"
	"net/http/httptest"
	"server/hybrid"
	"server/torr/storage/state"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

func newPlanTestCache(t *testing.T) (*Cache, *torrent.Torrent) {
	t.Helper()
	return newPlanTestTorrent(t, testInfo(), MiB)
}

func newPlanTestTorrent(t *testing.T, info *metainfo.Info, capacity int64) (*Cache, *torrent.Torrent) {
	t.Helper()
	return newPlanTestStore(t, info, capacity, 64*MiB, 128*MiB)
}
func newPlanTestStore(t *testing.T, info *metainfo.Info, capacity, hot, cold int64) (*Cache, *torrent.Torrent) {
	t.Helper()
	initTestSettings(t)
	if !planEnabled || shadow {
		t.Skip()
	}
	store, err := hybrid.Open(t.TempDir(), t.TempDir(), hot, cold)
	if err != nil {
		t.Fatal(err)
	}
	hybrid.Default = store
	t.Cleanup(func() { hybrid.Default = nil })
	stor := NewStorage(capacity)

	cfg := torrent.NewDefaultClientConfig()
	cfg.DefaultStorage = stor
	cfg.DataDir = t.TempDir()
	cfg.ListenPort = 0
	cfg.NoDHT = true
	cfg.DisableUTP = true
	cfg.DisableIPv6 = true
	cfg.NoDefaultPortForwarding = true
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })

	infoBytes, err := bencode.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	tor, err := cl.AddTorrent(&metainfo.MetaInfo{InfoBytes: infoBytes})
	if err != nil {
		t.Fatal(err)
	}
	<-tor.GotInfo()

	cache := stor.GetCache(tor.InfoHash())
	if cache == nil {
		t.Fatal("no cache for the torrent")
	}

	cache.SetTorrent(tor)
	return cache, tor
}

// A read waits for data no peer has. When the consumer goes away (the player closed the
// HTTP connection), the read has to end, otherwise the reader keeps its priorities and
// keeps the torrent alive.
func TestGenerationsAndBlockedReaders(t *testing.T) {
	cache, tor := newPlanTestCache(t)
	var cleanup []func()
	defer func() {
		for _, fn := range cleanup {
			fn()
		}
	}()
	start := func(pos int, query string) *Reader {
		r := cache.NewReader(tor.Files()[0])
		r.Hints(httptest.NewRequest("GET", "/stream?"+query, nil), "playback")
		end := r.Classify(false)
		ctx, cancel := context.WithCancel(context.Background())
		r.SetContext(ctx)
		r.Seek(int64(pos)*1024, 0)
		done := make(chan error, 1)
		go func() { _, e := r.Read(make([]byte, 1)); done <- e }()
		for stop := time.Now().Add(time.Second); ; time.Sleep(time.Millisecond) {
			if cache.GetState().Plan[pos].Owner != 0 {
				break
			}
			if time.Now().After(stop) {
				cancel()
				t.Fatal("no demand")
			}
		}
		cleanup = append(cleanup, func() {
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("cancel timeout")
			}
			cache.CloseReader(r)
			end()
		})
		return r
	}
	start(10, "sid=a&generation=1")
	start(20, "sid=b&generation=1")
	start(30, "sid=a&generation=2")
	start(40, "sid=a&generation=1")
	s := cache.GetState()
	for i, want := range map[int]int{10: 1, 20: 5, 30: 5, 40: 1} {
		if s.Plan[i].Priority != want || s.Pieces[i].Priority != want {
			t.Errorf("%d demand=%+v piece=%+v", i, s.Plan[i], s.Pieces[i])
		}
	}
	if len(s.Plan) != 4 {
		t.Fatal("old windows survived", len(s.Plan))
	}
}

func TestStreamStarved(t *testing.T) {
	for _, tc := range []struct {
		mode               string
		wait, buffer, rate int64
		want               bool
	}{
		{"active", 749, 0, 0, false},
		{"active", 750, 0, 50, true},
		{"active", 800, 0, 100, false},
		{"active", 2000, 0, 500, true},
		{"active", 3000, 100, 0, false},
		{"stale", 3000, 0, 0, false},
		{"technical", 3000, 0, 0, false},
		{"idle", 3000, 0, 0, false},
	} {
		got := streamStarved(&state.ReaderState{Mode: tc.mode, WaitMS: tc.wait, BufferMS: tc.buffer, Rate: 100, Useful: tc.rate})
		if got != tc.want {
			t.Errorf("%+v got %v", tc, got)
		}
	}
}

// Exercise the real planner and engine without depending on network speed.
// The read hooks simulate one successful piece followed by a blocked read.
// Each HTTP range stays open until the test finishes, including stale ones.
func TestSevenSupersededStreamWindows(t *testing.T) {
	cache, tor := newPlanTestCache(t)
	open := func(pos int, query string) *Reader {
		r := cache.NewReader(tor.Files()[0])
		r.Hints(httptest.NewRequest("GET", "/stream?"+query, nil), "playback")
		end := r.Classify(false)
		t.Cleanup(func() { cache.CloseReader(r); end() })
		if _, err := r.Seek(int64(pos)*cache.pieceLength, 0); err != nil {
			t.Fatal(err)
		}
		return r
	}
	independent := open(950, "sid=other&generation=1")
	independent.beforeRead()
	var maxDelay time.Duration
	for g := 1; g <= 8; g++ {
		pos := g * 100
		r := open(pos, fmt.Sprintf("sid=player&generation=%d", g))
		started := time.Now()
		r.beforeRead()
		s := cache.GetState()
		elapsed := time.Since(started)
		if elapsed > maxDelay {
			maxDelay = elapsed
		}
		if elapsed > 250*time.Millisecond {
			t.Fatalf("generation %d took %v", g, elapsed)
		}
		if len(s.Plan) != g+1 || s.Plan[pos].Priority != 5 || s.Plan[950].Priority != 5 {
			t.Fatalf("generation %d: unexpected initial demand %+v", g, s.Plan)
		}
		for old := 1; old < g; old++ {
			i := old*100 + 1
			if s.Plan[i].Priority != 1 || s.Pieces[i].Priority != 1 {
				t.Fatalf("generation %d retained priority at %d", g, i)
			}
		}
		r.afterRead(int(cache.pieceLength), nil)
		if _, err := r.Seek(int64(pos+1)*cache.pieceLength, 0); err != nil {
			t.Fatal(err)
		}
		r.beforeRead()
		s = cache.GetState()
		if s.Plan[pos+1].Priority != 5 || s.Plan[pos+2].Priority < 2 {
			t.Fatalf("missing active window for generation %d: %+v", g, s.Plan)
		}
		for i, d := range s.Plan {
			if i != 950 && (i < pos+1 || i >= pos+100) && d.Priority > 1 {
				t.Fatalf("outside current window: %d priority %d", i, d.Priority)
			}
		}
	}
	t.Log("maximum plan update including snapshot", maxDelay)
}

func TestBoundedRange(t *testing.T) {
	for _, tc := range []struct {
		header     string
		start, end int64
	}{
		{"bytes=0-0", 500, 501}, {"bytes=20-30", 520, 531}, {"bytes=998-998", 1498, 1499},
		{"bytes=15-", 0, 0}, {"bytes=-4", 0, 0}, {"bytes=999-1000", 0, 0}, {"bytes=55-54", 0, 0},
		{"bytes=0-999", 0, 0}, {"bytes=0-1,2-3", 0, 0}, {"bytes=1-18446744073709551615", 0, 0},
	} {
		req := httptest.NewRequest("GET", "/stream", nil)
		req.Header.Set("Range", tc.header)
		a, b := boundedRange(req.Header, 500, 1000)
		if a != tc.start || b != tc.end {
			t.Errorf("%v: %d %d", tc, a, b)
		}
		req.Header.Set("If-Range", "old")
		if _, b = boundedRange(req.Header, 500, 1000); b != 0 {
			t.Fatal("conditional range")
		}
		req.Header.Del("If-Range")
		req.Header.Add("Range", "bytes=0-0")
		if _, b = boundedRange(req.Header, 500, 1000); b != 0 {
			t.Fatal("multiple ranges")
		}
	}
}

func TestStreamPlanRespectsRangeEnd(t *testing.T) {
	c, tor := newPlanTestCache(t)
	r := c.NewReader(tor.Files()[0])
	req := httptest.NewRequest("GET", "/stream?sid=bounded", nil)
	u := c.pieceLength
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", 10*u, 12*u-1))
	r.Hints(req, "playback")
	end := r.Classify(false)
	t.Cleanup(func() { c.CloseReader(r); end() })
	if _, e := r.Seek(10*u, 0); e != nil {
		t.Fatal(e)
	}
	r.beforeRead()
	r.afterRead(int(u), nil)
	s := c.GetState()
	if len(s.Plan) != 1 || s.Plan[11].Priority != 5 {
		t.Fatalf("request crossed bounded range %+v", s.Plan)
	}
	if _, e := r.Seek(11*u, 0); e != nil {
		t.Fatal(e)
	}
	r.beforeRead()
	r.afterRead(int(u), nil)
	if s = c.GetState(); len(s.Plan) != 0 {
		t.Fatalf("work past response %+v", s.Plan)
	}
	// ServeContent is allowed to ignore a hint. This must not deadlock.
	if _, e := r.Seek(12*u, 0); e != nil {
		t.Fatal(e)
	}
	r.beforeRead()
	if s = c.GetState(); s.Plan[12].Priority != 5 {
		t.Fatalf("unserved read %+v", s.Plan)
	}
}

func TestAdjacentPlaybackRanges(t *testing.T) {
	var p streamPlanner
	now := time.Now()
	f := flow{kind: "playback", sid: "s", explicit: true, generation: 1}
	add := func(end int64) bool { return p.delivered(&f, 0, end, 128, 512, now) }
	for i := 0; i < 8; i++ {
		if add(128) {
			t.Fatal("repeated sniff")
		}
	}
	if add(256) || add(384) {
		t.Fatal("premature")
	}
	f.generation = 2
	if add(512) {
		t.Fatal("different generation")
	}
	f.generation = 1
	f.sid = "another"
	if add(512) {
		t.Fatal("another viewer")
	}
	f.sid = "s"
	if p.delivered(&f, 32, 512, 128, 512, now) {
		t.Fatal("another file")
	}
	if !add(512) {
		t.Fatal("adjacent ranges")
	}
	for i := int64(1); i <= 3; i++ {
		if add(i * 128) {
			t.Fatal("unexpected")
		}
	}
	now = now.Add(10 * time.Second)
	if add(512) {
		t.Fatal("expired span")
	}
	f.sid = ""
	for i := int64(1); i < 10; i++ {
		if add(i * 128) {
			t.Fatal("anonymous cross-request join")
		}
	}
	f.stale = true
	if p.delivered(&f, 0, 512, 512, 512, now) {
		t.Fatal("stale")
	}
	f.stale = false
	for i := 0; i < 500; i++ {
		f.sid = fmt.Sprint(i)
		add(128)
	}
	if len(p.playback) > 64 {
		t.Fatal("unbounded storage")
	}
}
