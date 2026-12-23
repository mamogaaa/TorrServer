package torrstor

import (
	"context"
	"net/http/httptest"
	"server/hybrid"
	"server/torr/storage/state"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
)

// A read waits for data no peer has. When the consumer goes away (the player closed the
// HTTP connection), the read has to end, otherwise the reader keeps its priorities and
// keeps the torrent alive.
func TestGenerationsAndBlockedReaders(t *testing.T) {
	initTestSettings(t)
	if !planEnabled || shadow {
		t.Skip()
	}
	store, err := hybrid.Open(t.TempDir(), t.TempDir(), 64*MiB, 128*MiB)
	if err != nil {
		t.Fatal(err)
	}
	hybrid.Default = store
	defer func() { hybrid.Default = nil }()
	stor := NewStorage(1 << 20)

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
	defer cl.Close()

	infoBytes, err := bencode.Marshal(testInfo())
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
