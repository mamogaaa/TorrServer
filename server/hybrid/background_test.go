package hybrid

import (
	"bytes"
	"crypto/sha1"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

func TestColdPermitOnly(t *testing.T) {
	t.Setenv("TS_HOST_GUARD", "1")
	s, h, d := fixture(t)
	s.End(s.Begin(h, false))
	lease := filepath.Join(s.cold, ".ts-bg-hdd-ready")
	if err := os.WriteFile(lease, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.drain(); err != nil {
		t.Fatal(err)
	}
	z := s.Snapshot()
	if !z.HostPaused || !z.HDDPermit || len(z.Queue()) != 1 {
		t.Fatal(z)
	}
	for _, i := range []int{0, 7} {
		b := &Block{Store: s, Hash: h, Index: i, Size: MiB, Digest: sha1.Sum(d)}
		if !b.ReserveCold() {
			t.Fatal("not reserved")
		}
		if _, e := b.WriteAt(d[:64], 0); e != nil {
			t.Fatal(e)
		}
		if b.Park(time.Now().Add(time.Second)) {
			t.Fatal("background scratch on SSD")
		}
		if _, e := b.WriteAt(d[64:], 64); e != nil {
			t.Fatal(e)
		}
		if err := b.MarkComplete(); err != nil {
			t.Fatal(err)
		}
		waitPending(t, s, MiB)
		if err := s.drain(); err != nil {
			t.Fatal(err)
		}
		if !s.Has(h, i) {
			t.Fatal("lost piece")
		}
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	other, e := Open(s.hot, s.cold, s.hotMax, s.coldMax)
	if e != nil {
		t.Fatal(e)
	}
	for _, i := range []int{0, 7} {
		data, e := other.Read(h, i, sha1.Sum(d))
		if e != nil || !bytes.Equal(data, d) {
			t.Fatal("cold reload", e)
		}
	}
	stamp := time.Now().Add(-time.Minute)
	if err := os.Chtimes(lease, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	s.checkHostAt = time.Time{}
	if err := s.drain(); err != nil {
		t.Fatal(err)
	}
	if len(s.Snapshot().Queue()) != 0 {
		t.Fatal("stale lease allowed download")
	}
	if s.spillVerified(h, 2, d, sha1.Sum(d), true) == nil {
		t.Fatal("wrote with stale lease")
	}
	if s.Snapshot().Hot != 0 || s.Snapshot().PressureFallback != 0 {
		t.Fatal("SSD fallback")
	}
}

func TestColdFailureOnly(t *testing.T) {
	s, h, d := fixture(t)
	if e := s.drain(); e != nil {
		t.Fatal(e)
	}
	if e := os.Mkdir(filepath.Join(s.cold, h+".data"), 0700); e != nil {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	go func() { done <- s.spillVerified(h, 1, d, sha1.Sum(d), true) }()
	waitPending(t, s, MiB)
	if s.drain() == nil || <-done == nil {
		t.Fatal("write succeeded")
	}
	if s.Has(h, 1) || s.Snapshot().Hot > 0 || s.Snapshot().PressureFallback > 0 {
		t.Fatal("unexpected fallback")
	}
}

func TestReaderStopsAll(t *testing.T) {
	s, _, _ := fixture(t)
	if err := s.drain(); err != nil {
		t.Fatal(err)
	}
	var running atomic.Int32
	begin := func(h string) bool {
		return s.StartBackground(h, 0, s.Snapshot().BackgroundSettings, func() bool { running.Add(1); return true }, func() { running.Add(-1) })
	}
	for i := 1; i <= 4; i++ {
		h := fmt.Sprintf("%040x", i)
		s.Bind(h, &metainfo.Info{PieceLength: MiB, Length: MiB, Pieces: make([]byte, 20)})
		s.End(s.Begin(h, false))
		s.items[h].Last = int64(i)
		if i == 1 {
			if err := s.Configure(h, Policy{Pin: true}, MiB); err != nil {
				t.Fatal(err)
			}
		}
		if begin(h) != (i <= 3) {
			t.Fatal("admission cap")
		}
	}
	z := s.Snapshot()
	if running.Load() != 3 {
		t.Fatal("jobs", running.Load())
	}
	for i, h := range z.Queue() {
		if h != fmt.Sprintf("%040x", 4-i) || z.Items[h].BackgroundPriority != []int{-1, -1, -1, -2}[i] {
			t.Fatal(z)
		}
	}
	if backgroundPriority(70000, 3) != -65535 {
		t.Fatal("rank overflow")
	}
	h := z.Queue()[0]
	release1 := s.HoldBackground()
	release2 := s.HoldBackground()
	if running.Load() != 0 || begin(h) || !s.Snapshot().Foreground {
		t.Fatal("reader failed to preempt")
	}
	release1()
	release1()
	if begin(h) {
		t.Fatal("second reader was ignored")
	}
	release2()
	if !begin(h) {
		t.Fatal("did not resume")
	}
	s.StopBackground(h, 0)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			begin(h)
			s.StopBackground(h, 0)
		}
	}()
	for i := 0; i < 500; i++ {
		closeReader := s.HoldBackground()
		if running.Load() != 0 {
			t.Fatal("concurrent admission")
		}
		closeReader()
	}
	wg.Wait()
}

func TestIdleOrProbeReaderBlocks(t *testing.T) {
	s, h, _ := fixture(t)
	s.End(s.Begin(h, false))
	for _, probe := range []bool{false, true} {
		r := s.OpenReader(h, probe)
		s.StreamBudget(r, false, 60)
		if !s.Snapshot().Foreground || len(s.Snapshot().Queue()) > 0 {
			t.Fatal("reader ignored")
		}
		s.End(r)
		if len(s.Snapshot().Queue()) != 1 {
			t.Fatal("queue did not resume")
		}
	}
}

func TestPieceLimitsAndPersistence(t *testing.T) {
	t.Setenv("TS_BACKGROUND_MIB", "")
	s, h, _ := fixture(t)
	if e := s.drain(); e != nil {
		t.Fatal(e)
	}
	s.End(s.Begin(h, false))
	o := s.Snapshot().BackgroundSettings
	if !o.Enabled || o.Pieces != 4 || o.Torrents != 3 || o.MiBPerSecond != 0 {
		t.Fatal(o)
	}
	n := 0
	start := func(i int) bool { return s.StartBackground(h, i, o, func() bool { n++; return true }, func() { n-- }) }
	for i := 0; i < 5; i++ {
		if start(i) != (i < 4) {
			t.Fatal(i)
		}
	}
	if start(1) || len(s.Snapshot().Items[h].BackgroundPieces) != 4 {
		t.Fatal("duplicate")
	}
	closeReader := s.HoldBackground()
	if n != 0 || start(1) {
		t.Fatal("incomplete preemption")
	}
	closeReader()
	if !start(1) {
		t.Fatal("not resumed")
	}
	old := o
	o.Pieces = 2
	o.Torrents = 1
	o.MiBPerSecond = 15
	o.StallSeconds = 10
	if e := s.ConfigureBackground(o); e != nil || n != 0 {
		t.Fatal(n, e)
	}
	if s.StartBackground(h, 0, old, func() bool { return true }, func() {}) {
		t.Fatal("accepted old settings")
	}
	if !start(0) || !start(2) || start(3) {
		t.Fatal(n)
	}
	for _, change := range []func(*BackgroundOptions){
		func(x *BackgroundOptions) { x.Pieces = 17 }, func(x *BackgroundOptions) { x.Pieces = 0 }, func(x *BackgroundOptions) { x.Torrents = 4 }, func(x *BackgroundOptions) { x.DelaySeconds = 601 }, func(x *BackgroundOptions) { x.MiBPerSecond = -1 }, func(x *BackgroundOptions) { x.StallSeconds = 1 },
	} {
		bad := o
		change(&bad)
		if s.ConfigureBackground(bad) == nil || n != 2 {
			t.Fatal(bad)
		}
	}
	again, e := Open(s.hot, s.cold, 8*MiB, 16*MiB)
	if e != nil || again.Snapshot().BackgroundSettings != o {
		t.Fatal("not saved", e)
	}
	o.Enabled = false
	if e = s.ConfigureBackground(o); e != nil || start(4) || n != 0 {
		t.Fatal("not disabled", e)
	}
	o.Enabled = true
	o.DelaySeconds = 30
	if e = s.ConfigureBackground(o); e != nil || start(4) || s.Snapshot().BackgroundWait < 1 {
		t.Fatal("missing delay", e)
	}
}
