package torrstor

import (
	"bytes"
	"context"
	"crypto/sha1"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"server/hybrid"
)

func TestContiguousRangeHint(t *testing.T) {
	c, tor := newPlanTestCache(t)
	for _, tc := range []struct {
		query, kind, ranges string
		want                bool
	}{
		{"sid=a&contiguous=1", "playback", "bytes=0-2047", true},
		{"sid=a", "playback", "bytes=0-2047", false},
		{"sid=a&contiguous=0", "playback", "bytes=0-2047", false},
		{"sid=a&contiguous=1&contiguous=0", "playback", "bytes=0-2047", false},
		{"contiguous=1", "playback", "bytes=0-2047", false},
		{"sid=a&contiguous=1", "preview", "bytes=0-2047", false},
		{"sid=a&contiguous=1", "auto", "bytes=0-2047", false},
		{"sid=a&contiguous=1", "seek", "bytes=0-2047", false},
		{"sid=a&contiguous=1", "playback", "bytes=0-2,4-7", false},
		{"sid=a&contiguous=1", "playback", "bytes=0-", false},
		{"sid=a&contiguous=1", "playback", "bytes=-4", false},
		{"sid=a&contiguous=1", "playback", "bytes=2-1", false},
	} {
		r := c.NewReader(tor.Files()[0])
		req := httptest.NewRequest("GET", "/stream?"+tc.query, nil)
		req.Header.Set("Range", tc.ranges)
		r.Hints(req, tc.kind)
		if (r.flow.continuationEnd != 0) != tc.want {
			t.Errorf("unexpected continuation for %+v", tc)
		}
		c.CloseReader(r)
	}
	for _, value := range []string{"", "old"} {
		r := c.NewReader(tor.Files()[0])
		req := httptest.NewRequest("GET", "/stream?sid=a&contiguous=1", nil)
		req.Header.Set("Range", "bytes=0-2047")
		req.Header.Set("If-Range", value)
		r.Hints(req, "playback")
		if r.flow.continuationEnd != 0 {
			t.Error("conditional range")
		}
		c.CloseReader(r)
	}
}

// A 2 MiB response already present on SSD must be able to schedule the
// next 4 MiB piece without sending any of it to this HTTP request.
func TestContiguousCachedRange(t *testing.T) {
	data := bytes.Repeat([]byte{0x51}, 4*MiB)
	data[2*MiB] = 0x7f
	digest := sha1.Sum(data)
	info := &metainfo.Info{Name: "collection", PieceLength: 4 * MiB, Pieces: bytes.Repeat(digest[:], 5),
		Files: []metainfo.FileInfo{
			{Length: 4 * MiB, Path: []string{"before"}},
			{Length: 9 * MiB, Path: []string{"video"}},
			{Length: 7 * MiB, Path: []string{"after"}},
		}}
	c, tor := newPlanTestTorrent(t, info, 64*MiB)
	hash := tor.InfoHash().HexString()
	if err := hybrid.Default.Put(hash, 1, data); err != nil {
		t.Fatal(err)
	}
	tor.Piece(1).UpdateCompletion()
	file := tor.Files()[1]
	for _, tc := range []struct {
		query    string
		prefetch bool
		end      int
	}{
		{"&contiguous=1&bitrate_bps=8388608", true, 3},  // Three seconds from the current byte.
		{"&contiguous=1&bitrate_bps=58280707", true, 4}, // Stop at the last piece of this file.
		{"", true, 2},
		{"&contiguous=1", false, 2},
	} {
		if err := hybrid.Default.Configure(hash, hybrid.Policy{Prefetch: tc.prefetch}, info.TotalLength()); err != nil {
			t.Fatal(err)
		}
		r := c.NewReader(file)
		req := httptest.NewRequest("GET", "/stream?sid=a&intent=playback"+tc.query, nil)
		req.Header.Set("Range", "bytes=2097152-4194303")
		r.Hints(req, "playback")
		end := r.Classify(false)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		r.SetContext(ctx)
		if _, err := r.Seek(2*MiB, 0); err != nil {
			t.Fatal(err)
		}
		r.beforeRead()
		s := c.GetState()
		if len(s.Readers) != 1 || s.Readers[0].End != tc.end || len(s.Plan) != tc.end-2 {
			t.Fatalf("%+v: readers=%+v plan=%+v", tc, s.Readers, s.Plan)
		}
		for i := 2; i < tc.end; i++ {
			if s.Plan[i].Priority <= 1 {
				t.Fatalf("missing near piece %d: %+v", i, s.Plan)
			}
		}
		rec := httptest.NewRecorder()
		rec.Header().Set("Content-Type", "video/x-matroska")
		http.ServeContent(rec, req, "video.mkv", time.Time{}, r)
		if rec.Code != 206 || rec.Header().Get("Content-Range") != "bytes 2097152-4194303/9437184" || !bytes.Equal(rec.Body.Bytes(), data[2*MiB:]) {
			t.Fatalf("unexpected response %d: %+v (%d bytes)", rec.Code, rec.Header(), rec.Body.Len())
		}
		if s := c.GetState(); len(s.Plan) != 0 {
			t.Fatalf("speculation survived end of range: %+v", s.Plan)
		}
		cancel()
		c.CloseReader(r)
		end()
	}
}

func TestContiguousRangeSuperseded(t *testing.T) {
	c, tor := newPlanTestCache(t)
	open := func(generation, interval string, offset int64) *Reader {
		r := c.NewReader(tor.Files()[0])
		req := httptest.NewRequest("GET", "/stream?sid=viewer&contiguous=1&generation="+generation, nil)
		req.Header.Set("Range", interval)
		r.Hints(req, "playback")
		t.Cleanup(r.Classify(false))
		if _, err := r.Seek(offset, 0); err != nil {
			t.Fatal(err)
		}
		r.beforeRead()
		return r
	}
	old := open("1", "bytes=0-2047", 0)
	if s := c.GetState(); s.Plan[2].Priority <= 1 {
		t.Fatal("expected near demand beyond the first range")
	}
	next := open("2", "bytes=524288-526335", 524288)
	s := c.GetState()
	if s.Plan[0].Priority != 1 || s.Plan[512].Priority != 5 || s.Plan[514].Priority <= 1 {
		t.Fatalf("unexpected priorities: old %d, new %d, next %d", s.Plan[0].Priority, s.Plan[512].Priority, s.Plan[514].Priority)
	}
	for i := range s.Plan {
		if i > 0 && i < 512 {
			t.Fatalf("piece %d survived the seek", i)
		}
	}
	c.CloseReader(next)
	if s = c.GetState(); len(s.Plan) != 1 || s.Plan[0].Priority != 1 {
		t.Fatal("old range resumed its speculative window")
	}
	c.CloseReader(old)
	if s = c.GetState(); len(s.Plan) != 0 {
		t.Fatal("demand survived close")
	}
}
