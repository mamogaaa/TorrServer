package torrent

import (
	"bytes"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	pp "github.com/anacrolix/torrent/peer_protocol"
	"github.com/anacrolix/torrent/storage"
)

type cancelStore struct {
	storage.TorrentImpl
	p cancelPiece
}

type cancelPiece struct {
	storage.PieceImpl
	writes int
}

func (s *cancelStore) Piece(metainfo.Piece) storage.PieceImpl { return &s.p }
func (p *cancelPiece) WriteAt(b []byte, off int64) (int, error) {
	p.writes++
	return len(b), nil
}

func cancelFixture(t *testing.T) (*Torrent, *connection, *connection, request) {
	t.Helper()
	cl := &Client{config: NewDefaultClientConfig()}
	cl.event.L = cl.locker()
	tr := cl.newTorrent(metainfo.Hash{}, nil)
	size := int64(4 * tr.chunkSize)
	tr.info = &metainfo.Info{Pieces: make([]byte, 20), Length: size, PieceLength: size}
	tr.length = &size
	tr.pieces = []Piece{{t: tr}}
	tr.storage = &storage.Torrent{TorrentImpl: &cancelStore{}}
	tr.duplicateRequestTimeout = time.Minute
	peer := func() *connection {
		c := &connection{t: tr, peerSentHaveAll: true, PeerMaxRequests: 8, writeBuffer: new(bytes.Buffer)}
		tr.conns[c] = struct{}{}
		return c
	}
	a, b := peer(), peer()
	t.Cleanup(func() {
		cl.lock()
		defer cl.unlock()
		for c := range tr.conns {
			c.deleteAllRequests()
		}
		tr.pieceStateChanges.Close()
	})
	tr.SetStreamPlan(map[int]int{0: 5}, nil, map[int]uint64{0: 7}, nil)
	return tr, a, b, newRequest(0, 0, tr.chunkSize)
}

func sendTestRequest(c *connection, r request) {
	c.t.cl.lock()
	defer c.t.cl.unlock()
	c.request(r, func(pp.Message) bool { return true })
}

func testDelivery(c *connection, r request) error {
	c.t.cl.lock()
	defer c.t.cl.unlock()
	return c.receiveChunk(&pp.Message{Type: pp.Piece, Index: r.Index, Begin: r.Begin, Piece: make([]byte, r.Length)})
}

func TestStreamCancelSharedBlock(t *testing.T) {
	tr, a, b, r := cancelFixture(t)
	sendTestRequest(a, r)
	sendTestRequest(b, r)
	tr.SetStreamPlan(map[int]int{0: 5}, nil, map[int]uint64{0: 9}, nil)
	tr.SetStreamPlan(map[int]int{0: 1}, nil, map[int]uint64{0: 9}, nil)
	tr.DownloadPieces(0, 1)
	tr.SetStreamPlan(nil, nil, nil, nil)
	if tr.StreamPending()[0] != 2 || tr.StreamCancellations().Requests != 0 {
		t.Fatal("shared background demand lost")
	}
	tr.CancelPieces(0, 1)
	if len(tr.StreamPending()) != 0 || len(tr.pendingRequests) != 0 || len(tr.lastRequested) != 0 {
		t.Fatal("orphaned pending request")
	}
	for _, c := range []*connection{a, b} {
		if !bytes.Equal(c.writeBuffer.Bytes(), makeCancelMessage(r).MustMarshalBinary()) || len(c.validReceiveChunks) != 0 {
			t.Fatal("expected exactly one peer CANCEL")
		}
	}
	if err := testDelivery(a, r); err != nil {
		t.Fatal(err)
	}
	if err := testDelivery(b, r); err != nil {
		t.Fatal(err)
	}
	n := uint64(r.Length)
	if got, want := tr.StreamCancellations(), (StreamCancelStats{Requests: 2, Bytes: 2 * n, LateBlocks: 2, LateBytes: 2 * n, UsefulLateBlocks: 1, UsefulLateBytes: n}); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	if !tr.haveChunk(r) || tr.storage.TorrentImpl.(*cancelStore).p.writes != 1 {
		t.Fatal("missing or duplicate partial write")
	}
	if err := testDelivery(a, r); err == nil {
		t.Fatal("accepted unsolicited extra reply")
	}
}

func TestStreamCancelDuplicateLoser(t *testing.T) {
	tr, a, b, r := cancelFixture(t)
	sendTestRequest(a, r)
	sendTestRequest(b, r)
	if err := testDelivery(a, r); err != nil {
		t.Fatal(err)
	}
	if err := testDelivery(b, r); err != nil {
		t.Fatal(err)
	}
	if s := tr.StreamCancellations(); s.Requests != 1 || s.DuplicateRequests != 1 || s.LateBlocks != 1 || s.UsefulLateBlocks != 0 {
		t.Fatal(s)
	}
}

func TestStreamCancelReissue(t *testing.T) {
	tr, a, _, r := cancelFixture(t)
	for range 2 {
		sendTestRequest(a, r)
		tr.SetStreamPlan(nil, nil, nil, nil)
		tr.SetStreamPlan(map[int]int{0: 5}, nil, map[int]uint64{0: 9}, nil)
	}
	sendTestRequest(a, r)
	for range 3 {
		if err := testDelivery(a, r); err != nil {
			t.Fatal(err)
		}
	}
	if s := tr.StreamCancellations(); s.Requests != 2 || s.LateBlocks != 2 || s.UsefulLateBlocks != 0 {
		t.Fatal(s)
	}
	if tr.storage.TorrentImpl.(*cancelStore).p.writes != 1 {
		t.Fatal("rewrote already received chunk")
	}
}

func TestStreamCancelBounded(t *testing.T) {
	var h cancelledReplies
	now := time.Now()
	for i := range maxCancelledReplies + 1 {
		h.add(newRequest(pp.Integer(i), 0, 1), now)
	}
	if len(h.entries) != maxCancelledReplies || h.take(newRequest(0, 0, 1), now) || !h.take(newRequest(1, 0, 1), now) || h.take(newRequest(1, 0, 1), now) || h.take(newRequest(2, 0, 1), now.Add(cancelledReplyGrace)) {
		t.Fatal("incorrect history window")
	}
}

// Hashing has already cleared dirtyChunks. A late reply must not race
// verification by writing into a full piece again.
func TestStreamCancelDuringVerification(t *testing.T) {
	for _, state := range []string{"queued", "hashing", "complete"} {
		t.Run(state, func(t *testing.T) {
			tr, a, _, r := cancelFixture(t)
			sendTestRequest(a, r)
			tr.SetStreamPlan(nil, nil, nil, nil)
			switch state {
			case "queued":
				tr.piecesQueuedForHash.Add(0)
			case "hashing":
				tr.pieces[0].hashing = true
			case "complete":
				tr.completedPieces.Add(0)
			}
			if err := testDelivery(a, r); err != nil {
				t.Fatal(err)
			}
			s := tr.StreamCancellations()
			if s.LateBlocks != 1 || s.UsefulLateBlocks != 0 || tr.storage.TorrentImpl.(*cancelStore).p.writes != 0 {
				t.Fatal(s)
			}
		})
	}
}

func TestStreamCancelConcurrentSnapshot(t *testing.T) {
	tr, a, b, r := cancelFixture(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			tr.SetStreamPlan(map[int]int{0: 5}, nil, map[int]uint64{0: 9}, nil)
			sendTestRequest(a, r)
			sendTestRequest(b, r)
			tr.SetStreamPlan(nil, nil, nil, nil)
		}
	}()
	for {
		select {
		case <-done:
			if s := tr.StreamCancellations(); s.Requests != 200 || s.Bytes != 200*uint64(r.Length) {
				t.Fatal(s)
			}
			return
		default:
			if s := tr.StreamCancellations(); s.Requests%2 != 0 || s.Bytes != s.Requests*uint64(r.Length) {
				<-done
				t.Fatal("torn snapshot", s)
			}
		}
	}
}

func TestStreamCancelRangeHandoff(t *testing.T) {
	for _, mode := range []string{"resume", "idle", "other", "abort"} {
		t.Run(mode, func(t *testing.T) {
			tr, a, _, r := cancelFixture(t)
			sendTestRequest(a, r)
			id := uint64(7)
			if mode == "other" {
				id++
			}
			if mode == "abort" {
				id = 0
			}
			tr.SetStreamPlanAfterRange(nil, nil, nil, nil, id)
			if mode == "other" || mode == "abort" {
				if tr.StreamCancellations().Requests != 1 {
					t.Fatal("delayed unrelated cancellation")
				}
				return
			}
			tr.cl.lock()
			wanted := tr.wantPieceIndex(0)
			tr.cl.unlock()
			if wanted || tr.StreamPending()[0] != 1 {
				t.Fatal("new demand or premature CANCEL")
			}
			if mode == "resume" {
				tr.SetStreamPlan(map[int]int{0: 5}, nil, map[int]uint64{0: 9}, nil)
			}
			time.Sleep(180 * time.Millisecond)
			if mode == "resume" {
				if tr.StreamCancellations().Requests != 0 || tr.StreamPending()[0] != 1 {
					t.Fatal("continued block lost")
				}
				tr.SetStreamPlan(nil, nil, nil, nil)
			}
			if tr.StreamCancellations().Requests != 1 || len(tr.StreamPending()) != 0 {
				t.Fatal("CANCEL missing")
			}
		})
	}
}

func TestStreamCancelPartialPickup(t *testing.T) {
	for _, take := range []bool{false, true} {
		tr, a, _, r := cancelFixture(t)
		sendTestRequest(a, r)
		tr.SetStreamPlanAfterRange(nil, nil, nil, nil, 0, 0)
		if tr.StreamPending()[0] != 1 {
			t.Fatal("lost partial in flight")
		}
		if take && !tr.StartBackgroundPiece(0) {
			t.Fatal("cannot finish")
		}
		time.Sleep(500 * time.Millisecond)
		if (tr.StreamPending()[0] == 1) != take {
			t.Fatal(take, tr.StreamPending())
		}
		if take {
			tr.StopBackgroundPiece(0)
		}
	}
}
