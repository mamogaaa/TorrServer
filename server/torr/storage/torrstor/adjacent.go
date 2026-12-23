package torrstor

import (
	"github.com/anacrolix/torrent"
	"time"
)

// Single-range HTTP clients may alternate two requests without marking the
// next one contiguous. Learn only within one session, generation and file.
// A matching span is evidence, never a request in the absence of a reader.
type deliveredRange struct {
	sid        string
	generation uint64
	explicit   bool
	limit, end int64
	until      time.Time
}

func (f *flow) matchRange(prev deliveredRange) bool {
	return f.rangeLimit != 0 && f.sid == prev.sid && f.generation == prev.generation && f.explicit == prev.explicit && f.rangeLimit == prev.limit && f.rangeStart == prev.end
}
func (f *flow) span(now time.Time) deliveredRange {
	return deliveredRange{f.sid, f.generation, f.explicit, f.rangeLimit, f.rangeEnd, now.Add(8 * time.Second)}
}
func (p *streamPlanner) learn(f *flow, now time.Time) {
	if !f.http || f.rangeLimit == 0 || f.stale || f.outcome != "complete" || f.pos != f.rangeEnd || f.sent != f.rangeEnd-f.rangeStart {
		return
	}
	if len(p.ends) == 32 {
		p.ends = p.ends[1:]
	}
	p.ends = append(p.ends, f.span(now))
}
func (p *streamPlanner) adjacent(f *flow, now time.Time) bool {
	if !f.http || f.rangeLimit == 0 || f.stale || f.fileEnd != f.rangeEnd || f.pos < f.rangeStart || f.pos >= f.rangeEnd || !f.active(now) {
		return false
	}
	for _, prev := range p.ends {
		if now.Before(prev.until) && f.matchRange(prev) {
			return true
		}
	}
	// Avoid extrapolating from header probes or two untouched ranges.
	for old := range p.flows {
		if old == f || !old.http || old.rangeLimit == 0 || old.fileEnd != old.rangeEnd || old.pos < old.rangeStart || old.pos > old.rangeEnd || !old.active(now) {
			continue
		}
		if old.confirmed < 512*1024 && f.confirmed < 512*1024 {
			continue
		}
		if f.matchRange(old.span(now)) || old.matchRange(f.span(now)) {
			return true
		}
	}
	return false
}

// Only pieces containing received blocks are worth finishing after a
// disconnect. Keep a bounded list of indices, not a second request queue.
// Once the normal HDD scheduler is allowed to run, complete these first.
func (p *streamPlanner) rememberPartial(i int) {
	for _, j := range p.partial {
		if i == j {
			return
		}
	}
	if len(p.partial) == 32 {
		p.partial = p.partial[1:]
	}
	p.partial = append(p.partial, i)
}
func (c *Cache) ResumePieces(t *torrent.Torrent) []int {
	if c == nil || c.bound.Load() != t || c.isClosed.Load() {
		return nil
	}
	p := &c.planner
	p.Lock()
	defer p.Unlock()
	live := p.partial[:0]
	for _, i := range p.partial {
		if t.PieceState(i).Partial {
			live = append(live, i)
		}
	}
	p.partial = live
	return append([]int(nil), live...)
}
