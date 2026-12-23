package hybrid

import (
	"bytes"
	"crypto/sha1"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

func fixture(t *testing.T) (*Store, string, []byte) {
	t.Helper()
	h := strings.Repeat("a", 40)
	s, e := Open(t.TempDir(), t.TempDir(), 8*MiB, 16*MiB)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(s.cold, ".ts-volume"), []byte("ts-hybrid-v1"), 0600); e != nil {
		t.Fatal(e)
	}
	d := bytes.Repeat([]byte{123}, MiB)
	s.Bind(h, &metainfo.Info{PieceLength: MiB, Length: 8 * MiB, Pieces: make([]byte, 8*20)})
	return s, h, d
}
func TestProbeRestartAndRead(t *testing.T) {
	s, h, d := fixture(t)
	if err := s.Configure(h, Policy{Background: true}, 16*MiB); err != nil {
		t.Fatal(err)
	}
	v := s.Begin(h, true)
	if err := s.Put(h, 0, d); err != nil {
		t.Fatal(err)
	}
	if s.Snapshot().Limited || s.Snapshot().Items[h].Started || s.Snapshot().Items[h].Last != 0 {
		t.Fatal("probe registered as play")
	}
	s.End(v)
	if err := s.drain(); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(s.path(h, 0)); err != nil {
		t.Fatal(err)
	}
	s, e := Open(s.hot, s.cold, 8*MiB, 16*MiB)
	if e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b, e := s.Read(h, 0, sha1.Sum(d))
			if e != nil || !bytes.Equal(b, d) {
				t.Error("wrong bytes", e)
			}
		}()
	}
	wg.Wait()
	if s.Snapshot().Reads != 1 {
		t.Fatal("duplicate reads")
	}
}
func TestPolicyAndFailover(t *testing.T) {
	s, h, d := fixture(t)
	for _, p := range []Policy{{}, {Prefetch: true}, {Background: true}, {Background: true, Prefetch: true}} {
		if e := s.Configure(h, p, 16*MiB); e != nil {
			t.Fatal(e)
		}
		v := s.Begin(h, false)
		if s.Snapshot().Items[h].Started != p.Background || !s.Snapshot().Critical {
			t.Fatal(p)
		}
		if s.Evict(h) == nil {
			t.Fatal("evicted active reader")
		}
		s.End(v)
	}
	if s.Configure(h, Policy{Pin: true}, 16*MiB) == nil {
		t.Fatal("oversized pin")
	}
	if e := s.Put(h, 1, d); e != nil {
		t.Fatal(e)
	}
	os.Remove(filepath.Join(s.cold, ".ts-volume"))
	if s.drain() == nil {
		t.Fatal("cold mount not checked")
	}
	b, e := s.Read(h, 1, sha1.Sum(d))
	if e != nil || !bytes.Equal(b, d) {
		t.Fatal(e)
	}
	if !s.Snapshot().Limited || s.Snapshot().Critical {
		t.Fatal("cooldown")
	}
}
func TestLRU(t *testing.T) {
	s, h, d := fixture(t)
	s.coldMax = 5 * MiB
	for n := 0; n < 5; n++ {
		k := strings.Repeat(string(rune('a'+n)), 40)
		s.Bind(k, &metainfo.Info{PieceLength: MiB, Length: MiB, Pieces: make([]byte, 20)})
		s.items[k].Last = int64(n)
		s.items[k].Started = true
		if e := s.Put(k, 0, d); e != nil {
			t.Fatal(e)
		}
		for j := 0; j < 4; j++ {
			if e := s.drain(); e != nil {
				t.Fatal(e)
			}
		}
	}
	if s.items[h].Started || s.Has(h, 0) || s.evictions != 1 {
		t.Fatal(s.Snapshot())
	}
}
func TestTwoViewers(t *testing.T) {
	s, h, _ := fixture(t)
	a := s.Begin(h, false)
	b := s.Begin(h, false)
	a.until = time.Time{}
	b.until = time.Time{}
	s.Buffer(a, 45)
	s.Buffer(b, 4)
	if !s.Snapshot().Critical {
		t.Fatal("second viewer starved")
	}
	s.Buffer(b, 40)
	s.Buffer(a, 20)
	if s.Snapshot().Critical {
		t.Fatal("hysteresis")
	}
	s.End(a)
	s.End(b)
}

func TestRetryAfterPressure(t *testing.T) {
	s, h, d := fixture(t)
	s.reserved = s.hotMax
	b := &Block{Store: s, Hash: h, Index: 0, Size: MiB, Digest: sha1.Sum(d)}
	if _, err := b.WriteAt(d, 0); err != nil {
		t.Fatal(err)
	}
	b.MarkComplete()
	wait := func() {
		t.Helper()
		for i := 0; i < 500; i++ {
			b.RLock()
			saving := b.saving
			b.RUnlock()
			if !saving {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("spill timeout")
	}
	wait()
	if !b.Completion().Complete || s.Has(h, 0) {
		t.Fatal("expected volatile piece")
	}
	s.Lock()
	s.reserved = 0
	s.Unlock()
	b.Spill()
	wait()
	if b.Ram() != 0 || !s.Has(h, 0) {
		t.Fatal("piece did not reach storage")
	}
}

func TestHeartbeatRequiresPlayback(t *testing.T) {
	s, h, _ := fixture(t)
	s.Playing(h)
	if s.Snapshot().Limited {
		t.Fatal("unwatched heartbeat")
	}
	v := s.Begin(h, false)
	s.End(v)
	s.grace = time.Time{}
	s.Playing(h)
	if !s.Snapshot().Limited || s.Evict(h) == nil {
		t.Fatal("buffered playback lost priority")
	}
}

func TestScanCannotStarveBackgroundFlush(t *testing.T) {
	s, a, d := fixture(t)
	b := strings.Repeat("b", 40)
	s.Bind(b, &metainfo.Info{PieceLength: MiB, Length: MiB, Pieces: make([]byte, 20)})
	s.items[b].Last = 100
	for _, h := range []string{a, b} {
		if err := s.Put(h, 0, d); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.drain(); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(a, 2, d); err != nil {
		t.Fatal(err)
	}
	if err := s.drain(); err != nil {
		t.Fatal(err)
	}
	if s.Snapshot().Items[b].Cold != MiB {
		t.Fatal("busy scanner took both turns")
	}
}

func TestLocationsSnapshot(t *testing.T) {
	s, h, data := fixture(t)
	if err := s.Put(h, 3, data); err != nil {
		t.Fatal(err)
	}
	v := s.Locations(h)
	if len(v) != 8 || v[3] != 'H' || v[2] != 0 {
		t.Fatal(v)
	}
	v[3] = 'C'
	if s.Locations(h)[3] != 'H' {
		t.Fatal("snapshot aliased store")
	}
	s.Remove(h)
	if s.Locations(h) != nil {
		t.Fatal("purged locations exposed")
	}
}

func TestAutoDefault(t *testing.T) {
	s, h, _ := fixture(t)
	auto := Policy{Prefetch: true, Background: true}
	if s.Snapshot().DefaultPolicy != auto || s.Policy(h) != auto || s.Policy(strings.Repeat("b", 40)) != auto {
		t.Fatal("default differs before/after bind")
	}
	s.End(s.Begin(h, true))
	if len(s.Snapshot().Queue()) != 0 {
		t.Fatal("probe started auto")
	}
	s.End(s.Begin(h, false))
	if !s.Snapshot().Items[h].Started {
		t.Fatal("play did not start auto")
	}
	if err := s.Configure(h, Policy{}, 8*MiB); err != nil {
		t.Fatal(err)
	}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(s.hot, s.cold, s.hotMax, s.coldMax)
	if err != nil {
		t.Fatal(err)
	}
	restarted.End(restarted.Begin(h, false))
	if restarted.Policy(h) != (Policy{}) || len(restarted.Snapshot().Queue()) != 0 {
		t.Fatal("explicit Stream lost")
	}
}

func TestLegacyPolicies(t *testing.T) {
	s, h, _ := fixture(t)
	s.items[h].Policy = Policy{}
	s.items[h].Last = 123
	k := strings.Repeat("b", 40)
	s.items[k] = &Item{Policy: Policy{Prefetch: true}}
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	r, err := Open(s.hot, s.cold, s.hotMax, s.coldMax)
	if err != nil {
		t.Fatal(err)
	}
	if r.Policy(h) != defaultPolicy() || r.Policy(k) != (Policy{Prefetch: true}) || len(r.Snapshot().Queue()) != 0 {
		t.Fatal("incorrect migration")
	}
}

func TestParkPreservesUnverifiedRanges(t *testing.T) {
	s, h, d := fixture(t)
	b := &Block{Store: s, Hash: h, Size: MiB, Digest: sha1.Sum(d)}
	defer b.Retire()
	copy(d[4096:], []byte("partial"))
	if _, e := b.WriteAt(d[4096:8192], 4096); e != nil {
		t.Fatal(e)
	}
	if b.Park(time.Now().Add(-time.Second)) || !b.Park(time.Now().Add(time.Second)) {
		t.Fatal("idle guard")
	}
	if b.Completion().Complete || b.Ram() != 0 || s.Has(h, 0) {
		t.Fatal("unverified marked complete")
	}
	buf := make([]byte, 4096)
	if n, e := b.ReadAt(buf, 4096); n != 4096 || e != nil || !bytes.Equal(d[4096:8192], buf) {
		t.Fatal(n, e)
	}
	if _, e := b.WriteAt(d[:4096], 0); e != nil {
		t.Fatal(e)
	}
	if _, e := b.ReadAt(buf, 4096); e != nil || !bytes.Equal(d[4096:8192], buf) {
		t.Fatal("lost dirty data on restore")
	}
	if !b.Park(time.Now().Add(time.Second)) {
		t.Fatal("repark")
	}
	b.Retire()
	if s.scratch != 0 || s.reserved != 0 {
		t.Fatal("scratch leak")
	}
}

func TestWarmAndUpload(t *testing.T) {
	s, h, d := fixture(t)
	if err := s.Put(h, 0, d); err != nil {
		t.Fatal(err)
	}
	if err := s.drain(); err != nil {
		t.Fatal(err)
	}
	s.items[h].set(0, 'C')
	if err := os.Remove(s.path(h, 0)); err != nil {
		t.Fatal(err)
	}
	b := &Block{Store: s, Hash: h, Size: MiB, Digest: sha1.Sum(d)}
	buf := make([]byte, 16384)
	b.Warm()
	for i := 0; i < 20; i++ {
		b.Warm()
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		n, err, ready := b.TryUpload(buf, 1024)
		if ready {
			if err != nil || n != len(buf) || !bytes.Equal(buf, d[1024:1024+n]) {
				t.Fatal(n, err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("upload never became ready")
		}
		time.Sleep(time.Millisecond)
	}
	if s.Snapshot().Reads != 1 {
		t.Fatal("duplicate reads")
	}
	s.Invalidate(h, 0)
	if _, err, ready := b.TryUpload(buf, 0); !ready || !os.IsNotExist(err) {
		t.Fatal("stale upload")
	}
}
func TestUploadColdMissIsAsynchronous(t *testing.T) {
	s, h, d := fixture(t)
	if err := s.Put(h, 0, d); err != nil {
		t.Fatal(err)
	}
	b := &Block{Store: s, Hash: h, Size: MiB, Digest: sha1.Sum(d)}
	buf := make([]byte, 16384)
	if _, _, ready := b.TryUpload(buf, 0); ready {
		t.Fatal("synchronous disk access")
	}
	for i := 0; i < 1000; i++ {
		if n, e, ok := b.TryUpload(buf, 0); ok {
			if n != len(buf) || e != nil || !bytes.Equal(buf, d[:n]) {
				t.Fatal(n, e)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("no retry")
}

func TestBackgroundHostGuard(t *testing.T) {
	t.Setenv("TS_HOST_GUARD", "1")
	s, h, b := fixture(t)
	if err := s.Configure(h, Policy{Pin: true}, 8*MiB); err != nil {
		t.Fatal(err)
	}
	lease := filepath.Join(s.cold, ".ts-bg-ready")
	check := func(want bool) {
		t.Helper()
		s.checkHostAt = time.Time{}
		if err := s.drain(); err != nil {
			t.Fatal(err)
		}
		z := s.Snapshot()
		if !z.Online || !z.HostGuard || z.HostPaused != want || (len(z.Queue()) == 0) != want || !z.Items[h].Started {
			t.Fatal(z)
		}
	}
	check(true)
	if err := s.Put(h, 0, b); err != nil {
		t.Fatal(err)
	}
	check(true)
	if !s.Has(h, 0) || s.Snapshot().Cold == 0 {
		t.Fatal("verified data did not drain")
	}
	if err := os.WriteFile(lease, nil, 0600); err != nil {
		t.Fatal(err)
	}
	check(false)
	for _, dt := range []time.Duration{-time.Minute, time.Minute} {
		stamp := time.Now().Add(dt)
		if err := os.Chtimes(lease, stamp, stamp); err != nil {
			t.Fatal(err)
		}
		check(true)
	}
	if err := os.Remove(lease); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(".ts-volume", lease); err != nil {
		t.Fatal(err)
	}
	check(true)
	t.Setenv("TS_HOST_GUARD", "0")
	other, _, _ := fixture(t)
	if err := other.drain(); err != nil || other.Snapshot().HostPaused || other.Snapshot().HostGuard {
		t.Fatal("opt-in required")
	}
}

func TestDeliveryGatesAuto(t *testing.T) {
	s, h, _ := fixture(t)
	v := s.OpenReader(h, false)
	z := s.Snapshot()
	if !z.Critical || z.Items[h].Readers != 1 || z.Items[h].Last != 0 || z.Items[h].Started {
		t.Fatal(z)
	}
	if err := s.Configure(h, s.Policy(h), 8*MiB); err != nil {
		t.Fatal(err)
	}
	if s.Snapshot().Items[h].Started {
		t.Fatal("policy change promoted sniff")
	}
	s.End(v)
	if s.ConfirmPlayback(v) || s.Snapshot().Limited {
		t.Fatal("short range left playback behind")
	}
	probe := s.OpenReader(h, true)
	if s.ConfirmPlayback(probe) {
		t.Fatal("probe promoted")
	}
	s.End(probe)
	real := s.OpenReader(h, false)
	if !s.ConfirmPlayback(real) || s.ConfirmPlayback(real) {
		t.Fatal("confirmation must be once per reader")
	}
	s.End(real)
	z = s.Snapshot()
	if !z.Items[h].Started || z.Items[h].Last == 0 || !z.Limited || z.Critical || z.Items[h].Readers != 0 {
		t.Fatal(z)
	}
}
