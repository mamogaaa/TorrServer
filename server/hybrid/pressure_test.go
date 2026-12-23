package hybrid

import (
	"bytes"
	"crypto/sha1"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

func pressureFixture(t *testing.T) (*Store, string, []byte, *Session) {
	t.Helper()
	s, _, d := fixture(t)
	h := strings.Repeat("b", 40)
	s.Bind(h, &metainfo.Info{PieceLength: MiB, Length: 64 * MiB, Pieces: make([]byte, 64*20)})
	s.coldMax = 128 * MiB
	s.hostGuard = true
	if e := s.drain(); e != nil {
		t.Fatal(e)
	}
	return s, h, d, s.Begin(h, false)
}
func waitPending(t *testing.T, s *Store, n int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for s.Snapshot().PressurePending != n {
		if time.Now().After(deadline) {
			t.Fatal(s.Snapshot().PressureStats)
		}
		time.Sleep(time.Millisecond)
	}
}
func TestPressurePlaybackRestart(t *testing.T) {
	s, h, _, _ := pressureFixture(t)
	for _, i := range []int{20, 22, 19, 21, 30} {
		d := bytes.Repeat([]byte{byte(i)}, MiB)
		p := &Block{Store: s, Hash: h, Index: i, Size: MiB, Digest: sha1.Sum(d)}
		if _, e := p.WriteAt(d, 0); e != nil {
			t.Fatal(e)
		}
		if e := p.MarkComplete(); e != nil {
			t.Fatal(e)
		}
		b := make([]byte, 64)
		if _, e := p.ReadAt(b, 0); e != nil || !bytes.Equal(b, d[:64]) || !p.Completion().Complete || s.Has(h, i) || p.Forget() {
			t.Fatal("pending bytes unavailable or prematurely committed")
		}
	}
	waitPending(t, s, 5*MiB)
	if e := s.drain(); e != nil {
		t.Fatal(e)
	}
	z := s.Snapshot()
	if z.PressureBatches != 1 || z.PressurePending != 0 || z.PressureBytes != 5*MiB || z.Hot != 0 || z.Cold != 5*MiB || z.Writes != 5 {
		t.Fatal(z)
	}
	if _, e := os.Stat(filepath.Join(s.hot, h)); !os.IsNotExist(e) {
		t.Fatal("SSD payload created")
	}
	if e := s.Flush(); e != nil {
		t.Fatal(e)
	}
	again, e := Open(s.hot, s.cold, s.hotMax, s.coldMax)
	if e != nil {
		t.Fatal(e)
	}
	for _, i := range []int{19, 20, 21, 22, 30} {
		d := bytes.Repeat([]byte{byte(i)}, MiB)
		for _, store := range []*Store{s, again} {
			got, e := store.Read(h, i, sha1.Sum(d))
			if e != nil || !bytes.Equal(got, d) {
				t.Fatal(i, e)
			}
		}
	}
	if s.Snapshot().Hits != 5 || again.Snapshot().Reads != 5 {
		t.Fatal("wrong read path")
	}
}
func TestPressureFallback(t *testing.T) {
	for _, mode := range []string{"head", "tail", "disabled", "healthy", "offline", "full", "expired", "failed", "timeout", "purge"} {
		t.Run(mode, func(t *testing.T) {
			s, h, d, v := pressureFixture(t)
			i := 20
			switch mode {
			case "head":
				i = 15
			case "tail":
				i = 63
			case "disabled":
				s.hostGuard = false
			case "healthy":
				s.hostPaused = false
			case "offline":
				s.online = false
			case "expired":
				s.heartbeat = time.Now().Add(-time.Minute)
			case "full":
				s.pressure.PressurePending = pressureLimit
			}
			done := make(chan error, 1)
			go func() { done <- s.putVerified(h, i, d, sha1.Sum(d)) }()
			switch mode {
			case "failed":
				waitPending(t, s, MiB)
				if e := os.Mkdir(filepath.Join(s.cold, h+".data"), 0700); e != nil {
					t.Fatal(e)
				}
				if e := s.drain(); e == nil {
					t.Fatal("expected write error")
				}
			case "purge":
				waitPending(t, s, MiB)
				s.End(v)
				s.Remove(h)
				for n := 0; n < 2; n++ {
					if e := s.drain(); e != nil {
						t.Fatal(e)
					}
				}
				if <-done == nil || s.Has(h, i) || s.Snapshot().PressurePending != 0 {
					t.Fatal("purged piece resurrected")
				}
				return
			}
			if e := <-done; e != nil {
				t.Fatal(e)
			}
			if s.Locations(h)[i] != 'H' || s.Snapshot().PressureBytes != 0 {
				t.Fatal(s.Snapshot())
			}
			if mode != "full" && s.Snapshot().PressurePending != 0 {
				t.Fatal("leaked pending write")
			}
		})
	}
}
func TestPressureBusyRead(t *testing.T) {
	s, h, d, _ := pressureFixture(t)
	if e := s.putVerified(h, 20, d, metainfo.Hash{}); e == nil {
		t.Fatal("invalid digest")
	}
	done := make(chan error, 1)
	go func() { done <- s.putVerified(h, 20, d, sha1.Sum(d)) }()
	waitPending(t, s, MiB)
	if e := s.drain(); e != nil {
		t.Fatal(e)
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if e := s.Flush(); e != nil {
		t.Fatal(e)
	}
	again, e := Open(s.hot, s.cold, s.hotMax, s.coldMax)
	if e != nil {
		t.Fatal(e)
	}
	for i := 0; i < cap(again.lanes); i++ {
		again.lanes <- struct{}{}
	}
	go func() { time.Sleep(25 * time.Millisecond); <-again.lanes }()
	p := &Block{Store: again, Hash: h, Index: 20, Size: MiB, Digest: sha1.Sum(d)}
	b := make([]byte, 1)
	if _, e := p.ReadAt(b, 0); e != nil || b[0] != d[0] || !again.Has(h, 20) {
		t.Fatal("busy read invalidated valid piece", e)
	}
}
