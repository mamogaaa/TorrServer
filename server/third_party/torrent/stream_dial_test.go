package torrent

import (
	"testing"
	"time"
)

func TestSelectStreamBeforeQueuedDials(t *testing.T) {
	now := time.Now()
	a, b, c := new(Torrent), new(Torrent), new(Torrent)
	d := streamDialer{}
	for range 290 {
		d.queue = append(d.queue, dialJob{t: a})
	}
	d.queue = append(d.queue, dialJob{t: b}, dialJob{t: c})
	b.stream.dialUntil = now.Add(time.Second)
	c.stream.dialUntil = now.Add(time.Second)
	for n, want := range []*Torrent{b, c, b, c, a, b, c, b, c, a} {
		got := d.queue[d.next(now)].t
		if got != want {
			t.Fatalf("turn %d", n)
		}
		d.seq++
		got.stream.lastDial = d.seq
	}
	if d.next(now.Add(2*time.Second)) == 0 {
		t.Fatal("expired streams must rejoin ordinary rotation")
	}
}
