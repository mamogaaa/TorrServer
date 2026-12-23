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
		return s.StartBackground(h, func() bool { running.Add(1); return true }, func() { running.Add(-1) })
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
		if !begin(h) {
			t.Fatal("not admitted")
		}
	}
	z := s.Snapshot()
	if running.Load() != 4 {
		t.Fatal("jobs", running.Load())
	}
	for i, h := range z.Queue() {
		if h != fmt.Sprintf("%040x", 4-i) || z.Items[h].BackgroundPriority != []int{-1, -1, -1, -2}[i] {
			t.Fatal(z)
		}
	}
	if backgroundPriority(70000) != -65535 {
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
	s.StopBackground(h)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			begin(h)
			s.StopBackground(h)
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
