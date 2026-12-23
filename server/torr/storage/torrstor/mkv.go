package torrstor

import (
	"encoding/binary"
	"math/bits"
	"net/http"
	"strings"
	"time"
)

const (
	mkvPrefixLimit = 64 << 10
	mkvTimeout     = 8 * time.Second
)

// EBML IDs retain their marker bit. Sizes do not, and all value bits
// set means unknown length (permitted only on the Segment below).
func ebmlHeader(b []byte) (id uint64, size int64, payload []byte) {
	if len(b) < 2 {
		return
	}
	n := bits.LeadingZeros8(b[0]) + 1
	if n > 4 || n >= len(b) {
		return
	}
	m := bits.LeadingZeros8(b[n]) + 1
	if m > 8 || n+m > len(b) {
		return
	}
	for _, v := range b[:n] {
		id = id<<8 | uint64(v)
	}
	size = int64(b[n] & (0xff >> m))
	for _, v := range b[n+1 : n+m] {
		size = size<<8 | int64(v)
	}
	if size == 1<<(7*m)-1 {
		size = -1
	}
	return id, size, b[n+m:]
}

func ebmlChild(b []byte) (uint64, []byte, []byte) {
	id, size, data := ebmlHeader(b)
	if id == 0 || size < 0 || size > int64(len(data)) {
		return 0, nil, nil
	}
	return id, data[:size], data[size:]
}

func mkvSeek(b []byte) (uint32, uint64) {
	var target uint32
	var pos uint64
	found := false
	for len(b) > 0 {
		id, field, rest := ebmlChild(b)
		switch id {
		case 0:
			return 0, 0
		case 0x53ab: // SeekID
			if len(field) != 4 || target != 0 {
				return 0, 0
			}
			target = binary.BigEndian.Uint32(field)
		case 0x53ac: // SeekPosition
			if found || len(field) == 0 || len(field) > 8 {
				return 0, 0
			}
			found = true
			for _, v := range field {
				pos = pos<<8 | uint64(v)
			}
		}
		b = rest
	}
	if !found {
		return 0, 0
	}
	return target, pos
}

// Only parse declared direct children of the initial Segment. No byte
// search through the media, no recursive SeekHeads, no reads to fill gaps.
// Return file-relative Cues and Tags offsets, in that priority order.
func mkvTargets(prefix []byte, length int64) (targets [2]int64) {
	prefix = prefix[:min(len(prefix), mkvPrefixLimit)]
	id, _, b := ebmlChild(prefix)
	if id != 0x1a45dfa3 || int64(len(prefix)) > length {
		return
	}
	for len(b) > 0 && b[0] == 0xec {
		_, _, b = ebmlChild(b)
	}
	id, size, data := ebmlHeader(b)
	if id != 0x18538067 {
		return
	}
	base := int64(len(prefix) - len(data))
	if size < 0 {
		size = length - base
	}
	if size > length-base || size < 5 {
		return
	}
	data = data[:min(int64(len(data)), size)]
	for len(data) > 0 {
		tag, head, rest := ebmlChild(data)
		if tag == 0 || tag == 0x1f43b675 {
			return
		}
		data = rest
		if tag != 0x114d9b74 {
			continue
		}
		for len(head) > 0 {
			entry, seek, tail := ebmlChild(head)
			if entry == 0 {
				return [2]int64{}
			}
			head = tail
			if entry != 0x4dbb {
				continue
			}
			target, pos := mkvSeek(seek)
			if pos > uint64(size-5) {
				continue
			}
			offset := base + int64(pos)
			if offset < int64(len(prefix)) {
				continue
			}
			switch target {
			case 0x1c53bb6b:
				if targets[0] == 0 {
					targets[0] = offset
				}
			case 0x1254c367:
				if targets[1] == 0 {
					targets[1] = offset
				}
			}
		}
		return
	}
	return
}

func (r *Reader) captureMKV(req *http.Request) {
	if shadow || r.file == nil || r.flow.kind != "playback" || req.Method != http.MethodGet ||
		!strings.HasSuffix(strings.ToLower(r.file.Path()), ".mkv") || len(req.Header.Values("If-Range")) != 0 {
		return
	}
	ranges := req.Header.Values("Range")
	if len(ranges) == 0 || len(ranges) == 1 && (ranges[0] == "bytes=0-" || r.flow.rangeEnd != 0 && r.flow.rangeStart == r.file.Offset()) {
		r.mkvPrefix = []byte{}
	}
}

// A technical reader needs no copy of the metadata. Asking the existing
// planner for its piece makes the engine verify and store it normally.
// Keeping just one waiting P1 flow also avoids an extra goroutine, a
// blocking disk read and a second session that might trigger Auto.
type mkvWarm struct {
	origin, reader *flow
	pending        []int64
	until, retry   time.Time
}

// Called with planner locked, only on confirmed HTTP delivery.
func (r *Reader) queueMKV(targets [2]int64, now time.Time) {
	c, f := r.cache, r.flow
	p := &c.planner
	if targets == [2]int64{} || !p.flows[f] || !f.http || f.sent < 512<<10 ||
		f.pos-r.file.Offset() != f.sent || now.Before(p.mkv.retry) || c.isClosed.Load() {
		return
	}
	var pending []int64
	for _, off := range targets {
		if off < f.sent {
			continue
		}
		pos := r.file.Offset() + off
		if len(pending) > 0 && pending[0]/c.pieceLength == pos/c.pieceLength {
			continue
		}
		pending = append(pending, pos)
	}
	if len(pending) == 0 {
		return
	}
	p.mkv = mkvWarm{origin: f, pending: pending, until: now.Add(mkvTimeout), retry: now.Add(30 * time.Second)}
}

// Called under planner.Lock by the existing 200ms timer and on reader
// transitions. A completed bounded GET may end between adjacent requests;
// an aborted GET, superseded playback or disabled prefetch stops the job.
func (c *Cache) advanceMKV(now time.Time, pref bool) {
	p := &c.planner
	m := &p.mkv
	if m.origin == nil {
		return
	}
	stop := !pref || m.origin.stale || (m.origin.closed && m.origin.outcome != "complete")
	if stop || !now.Before(m.until) {
		if m.reader != nil {
			reason := "mkv timeout"
			if stop {
				reason = "mkv cancelled"
			}
			p.event(m.reader, c.pieceLength, reason)
			delete(p.flows, m.reader)
		}
		*m = mkvWarm{retry: m.retry}
		return
	}
	for len(m.pending) > 0 {
		pos := m.pending[0]
		b := c.blocks[pos/c.pieceLength]
		if !b.Completion().Complete {
			if m.reader == nil {
				id := nextID.Add(1)
				m.reader = &flow{id: id, group: id, kind: "mkv-index", pos: pos, fileEnd: pos + 1, rate: 128 << 10,
					waiting: true, last: now, since: now, startWait: now}
				p.flows[m.reader] = true
				p.event(m.reader, c.pieceLength, "mkv-index")
			}
			return
		}
		b.Warm()
		if m.reader != nil {
			p.event(m.reader, c.pieceLength, "mkv ready")
			delete(p.flows, m.reader)
			m.reader = nil
		}
		m.pending = m.pending[1:]
	}
	m.origin = nil
}
