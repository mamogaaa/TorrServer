package torrent

import (
	"bytes"
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

// Exercise the actual timer and read wait, including the no-source interval.
// Simulated time makes timeouts deterministic under the race detector.
func TestStreamRetryReaderLifetime(t *testing.T) {
	for _, mode := range []string{"ready", "late", "cancel", "supersede", "received", "concurrent"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var cl Client
				cl.event.L = cl.locker()
				size := int64(16384)
				tr := &Torrent{cl: &cl, length: &size, chunkSize: 16384, networkingEnabled: true,
					info:            &metainfo.Info{Pieces: make([]byte, 20), PieceLength: size, Length: size},
					pendingRequests: make(map[request]int), lastRequested: make(map[request]requestTimer),
					duplicateRequestTimeout: time.Second, requestStrategy: 3}
				tr.pieces = []Piece{{t: tr}}
				tr.pendingPieces.Set(0, PiecePriorityNow.BitmapPriority())
				tr.stream.priority = map[int]int{0: 5}
				req, ok := tr.offsetRequest(0)
				if !ok {
					t.Fatal("missing test block")
				}
				peer := &connection{t: tr, peerSentHaveAll: true, PeerChoked: mode != "ready", PeerMaxRequests: 8, writeBuffer: new(bytes.Buffer)}
				tr.conns = map[*connection]struct{}{peer: {}}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				n := 1
				if mode == "concurrent" {
					n = 2
				}
				results := make(chan error, n)
				for range n {
					r := &reader{managed: true, t: tr, responsive: true, length: size, mu: cl.locker()}
					go func() { _, err := r.ReadContext(ctx, make([]byte, 1)); results <- err }()
				}
				synctest.Wait()
				tick := func(ms int) { time.Sleep(time.Duration(ms) * time.Millisecond); synctest.Wait() }
				tick(450)
				cl.lock()
				tr.pendingRequests[req] = 1
				tr.lastRequested[req] = requestTimer{sent: time.Now(), Timer: time.AfterFunc(time.Second, func() {})}
				cl.unlock()
				tick(249)
				if tr.StreamRetries() != 0 {
					t.Fatal("retried before grace period")
				}
				tick(51)
				if mode == "cancel" {
					cancel()
					synctest.Wait()
				}
				cl.lock()
				switch mode {
				case "supersede":
					tr.stream.priority[0] = 1
				case "received":
					tr.pieces[0].dirtyChunks.Set(0, true)
				}
				peer.PeerChoked = false
				cl.unlock()
				tick(350)
				cl.lock()
				want := mode == "late" || mode == "concurrent" || mode == "ready"
				var wantRetries uint64
				if want {
					wantRetries = 1
				}
				if (peer.writeBuffer.Len() > 0) != want || peer.Interested != want || tr.stream.retries != wantRetries {
					t.Errorf("mode %s: retries=%d, interested=%v, bytes=%d", mode, tr.stream.retries, peer.Interested, peer.writeBuffer.Len())
				}
				tr.pieces[0].dirtyChunks.Set(0, false)
				cl.unlock()
				cancel()
				for range n {
					if err := <-results; err != context.Canceled {
						t.Fatalf("cancellation: %v", err)
					}
				}
				cl.lock()
				tr.lastRequested[req].Stop()
				before := peer.writeBuffer.Len()
				cl.unlock()
				tick(1000)
				cl.lock()
				defer cl.unlock()
				if before != peer.writeBuffer.Len() {
					t.Fatal("retry after closing the read")
				}
			})
		})
	}
}
