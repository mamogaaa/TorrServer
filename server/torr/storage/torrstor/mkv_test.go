package torrstor

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"server/hybrid"
)

// Segment data starts at offset 10. Offsets in SeekPosition are relative
// to this, unrelated to the start of the torrent or the EBML header.
func mkvFixture(cues, tags uint64) []byte {
	seek := func(id uint32, pos uint64) []byte {
		b := binary.BigEndian.AppendUint32([]byte{0x4d, 0xbb, 0x92, 0x53, 0xab, 0x84}, id)
		return binary.BigEndian.AppendUint64(append(b, 0x53, 0xac, 0x88), pos)
	}
	b := []byte{0x1a, 0x45, 0xdf, 0xa3, 0x80, 0x18, 0x53, 0x80, 0x67, 0xff,
		0x11, 0x4d, 0x9b, 0x74, 0xaa}
	b = append(b, seek(0x1254c367, tags)...)
	return append(b, seek(0x1c53bb6b, cues)...)
}

func TestMKVSeekHead(t *testing.T) {
	b := mkvFixture(600, 800)
	if got := mkvTargets(b, 1000); got != [2]int64{610, 810} {
		t.Fatal(got)
	}
	for i := range b {
		if got := mkvTargets(b[:i], 1000); got != [2]int64{} {
			t.Fatal(i, got)
		}
	}
	for _, bad := range [][]byte{
		mkvFixture(^uint64(0), 986), mkvFixture(10, 12),
		append([]byte{0}, b...), append(append(bytes.Clone(b[:10]), 0x1f, 0x43, 0xb6, 0x75, 0x80), b[10:]...),
		append(append(bytes.Clone(b[:9]), 0xaa), b[10:]...),
		append(append(bytes.Clone(b[:14]), 0xff), b[15:]...),
	} {
		if got := mkvTargets(bad, 1000); got != [2]int64{} {
			t.Fatal(got)
		}
	}
}

func TestMKVTechnicalReader(t *testing.T) {
	data := make([]byte, MiB)
	copy(data, mkvFixture(8*MiB, 10*MiB))
	digest := sha1.Sum(data)
	info := &metainfo.Info{Name: "collection", PieceLength: MiB, Pieces: bytes.Repeat(digest[:], 14),
		Files: []metainfo.FileInfo{{Length: MiB, Path: []string{"before"}}, {Length: 12 * MiB, Path: []string{"movie.MKV"}}, {Length: MiB, Path: []string{"after"}}}}
	c, tor := newPlanTestTorrent(t, info, 64*MiB)
	file := tor.Files()[1]
	store := func(i int) {
		if err := hybrid.Default.Put(tor.InfoHash().HexString(), i, data); err != nil {
			t.Fatal(err)
		}
		tor.Piece(i).UpdateCompletion()
	}
	store(1)
	for _, tc := range []struct{ kind, rg, query string }{
		{"probe", "", ""}, {"auto", "", ""}, {"preview", "", ""}, {"playback", "bytes=1-", ""},
		{"playback", "bytes=0-9,11-12", ""}, {"playback", "bytes=0-", "&focus=lookup"},
	} {
		r := c.NewReader(file)
		req := httptest.NewRequest("GET", "/stream?sid=x"+tc.query, nil)
		req.Header.Set("Range", tc.rg)
		r.Hints(req, tc.kind)
		if r.mkvPrefix != nil {
			t.Fatal(tc)
		}
		c.CloseReader(r)
	}
	play := func() *Reader {
		r := c.NewReader(file)
		req := httptest.NewRequest("GET", "/stream?sid=x", nil)
		req.Header.Set("Range", "bytes=0-524287")
		r.Hints(req, "playback")
		end := r.Classify(false)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		r.TrackHTTP()
		r.SetContext(ctx)
		t.Cleanup(func() { c.CloseReader(r); end(); cancel() })
		buf := make([]byte, 512<<10)
		for _, part := range [][]byte{buf[:13], buf[13:]} {
			if _, err := io.ReadFull(r, part); err != nil {
				t.Fatal(err)
			}
			r.HTTPWrite(len(part), false)
		}
		if !bytes.Equal(buf, data[:len(buf)]) || len(r.mkvPrefix) != mkvPrefixLimit {
			t.Fatal("missing or corrupted prefix")
		}
		if !r.ConfirmDelivery(512<<10, 512<<10) {
			t.Fatal("playback not confirmed")
		}
		return r
	}
	check := func(now time.Time, piece int) {
		p := &c.planner
		p.Lock()
		defer p.Unlock()
		c.replan(now)
		if piece < 0 {
			if len(p.plan) != 0 || p.mkv.origin != nil {
				t.Fatalf("leftover demand: %+v", p.plan)
			}
		} else if len(p.plan) != 1 || p.plan[piece].Priority != 1 || p.mkv.reader == nil || p.mkv.reader.id != p.plan[piece].Owner {
			t.Fatalf("want one P1 demand for %d got %+v", piece, p.plan)
		}
	}
	first := play()
	check(time.Now(), 9)
	play()
	check(time.Now(), 9)
	p := &c.planner
	p.Lock()
	owner := p.mkv.origin
	p.Unlock()
	if owner != first.flow {
		t.Fatal("duplicate job")
	}
	store(9)
	check(time.Now(), 11)
	check(time.Now().Add(mkvTimeout+time.Second), -1)
	// Give another playback a fresh retry budget. Skip cached Cues.
	p.Lock()
	p.mkv.retry = time.Time{}
	p.Unlock()
	another := play()
	check(time.Now(), 11)
	another.HTTPWrite(0, true)
	check(time.Now(), -1)
	p.Lock()
	p.mkv.retry = time.Time{}
	p.Unlock()
	if err := hybrid.Default.Configure(tor.InfoHash().HexString(), hybrid.Policy{}, info.TotalLength()); err != nil {
		t.Fatal(err)
	}
	play()
	check(time.Now(), -1)
}
