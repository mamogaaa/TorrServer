package torrstor

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent"
	"server/hybrid"
	"server/torr/storage/state"
)

var nextID atomic.Uint64
var planEnabled = os.Getenv("TS_STREAM_PLAN") != "legacy"
var shadow = os.Getenv("TS_STREAM_PLAN") == "shadow"

const MiB = hybrid.MiB

type flow struct {
	rangeLimit                                               int64 // file end, for eligible session-scoped adjacent ranges only
	focused                                                  bool  // inferred image read, eligible for promotion after sustained delivery
	http, finished                                           bool
	outcome                                                  string
	readBytes                                                int64
	rangeStart, rangeEnd                                     int64 // optional bounded HTTP interval, in torrent coordinates
	continuationEnd                                          int64 // optional file boundary for an adjacent playback range
	id, group, generation                                    uint64
	sid, kind                                                string
	pos, fileEnd, sent, high, rate, hint, first, windowBytes int64
	since, last, sample, startWait                           time.Time
	fast, slow                                               float64
	waiting, stale, closed, explicit                         bool
	session                                                  *hybrid.Session
	confirmed, repeated, useful, lastBytes                   int64
	lastSample                                               time.Time
	fromCache, explicitRate                                  bool
	cancel                                                   func()
}
type playbackSpan struct {
	sid                  string
	generation           uint64
	explicit             bool
	fileStart, end, size int64
	until                time.Time
}
type streamPlanner struct {
	ends        []deliveredRange
	partial     []int
	videoOwners map[uint64]bool
	mkv         mkvWarm
	httpStats   state.HTTPStats
	playback    []playbackSpan
	sync.Mutex
	flows        map[*flow]bool
	generations  map[string]uint64
	rows         []*state.ReaderState
	plan         map[int]state.Demand
	history      []state.Event
	last         time.Time
	net          float64
	useful       int64
	measured     time.Time
	jitter       float64
	recent       [32]int64
	observations int
}

// Only bound speculative demand. ServeContent remains authoritative for
// validation, If-Range, multipart responses and the actual bytes returned.
func boundedRange(h http.Header, offset, length int64) (int64, int64) {
	if len(h.Values("Range")) != 1 || h.Get("If-Range") != "" {
		return 0, 0
	}
	spec, ok := strings.CutPrefix(h.Get("Range"), "bytes=")
	if !ok {
		return 0, 0
	}
	a, b, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0
	}
	lo, e1 := strconv.ParseUint(a, 10, 63)
	hi, e2 := strconv.ParseUint(b, 10, 63)
	if e1 != nil || e2 != nil || hi < lo || int64(hi) >= length-1 {
		return 0, 0
	}
	return offset + int64(lo), offset + int64(hi) + 1
}

func (r *Reader) Hints(req *http.Request, kind string) {
	f := r.flow
	if f == nil {
		return
	}
	if r.file != nil {
		f.rangeStart, f.rangeEnd = boundedRange(req.Header, r.file.Offset(), r.file.Length())
	}
	q := req.URL.Query()
	for name, key := range map[string]string{"sid": "X-Torr-Sid", "generation": "X-Torr-Generation", "bitrate_bps": "X-Torr-Bitrate-Bps"} {
		if q.Get(name) == "" {
			q.Set(name, req.Header.Get(key))
		}
	}
	f.kind = kind
	if len(q["focus"]) == 0 {
		r.captureMKV(req)
	}
	if sid := q.Get("sid"); len(sid) > 0 && len(sid) <= 80 {
		f.sid = sid
		if g, e := strconv.ParseUint(q.Get("generation"), 10, 53); e == nil {
			f.generation = g
			f.explicit = true
		}
	}
	// This hint is advisory. Explicit probe, preview and seek requests
	// retain their own lifecycle. Never time out an inferred video seek
	// just because a client also opens the source for keyframes.
	if req.Method == http.MethodGet && kind == "playback" && f.sid != "" &&
		len(q["focus"]) == 1 && len(req.Header.Values("If-Range")) == 0 &&
		len(req.Header.Values("Range")) == 1 && !strings.Contains(req.Header.Get("Range"), ",") {
		if initial := q.Get("focus"); initial == "lookup" || initial == "preview" {
			f.kind = initial
			f.focused = true
		}
	}
	// A single request without an explicit hint remains bounded. Only
	// consider inferring continuity for matching, ordinary playback GETs.
	span := f.rangeEnd - f.rangeStart
	if req.Method == http.MethodGet && kind == "playback" && f.sid != "" && len(q["sid"]) == 1 &&
		len(q["generation"]) <= 1 && len(q["focus"]) == 0 && len(q["contiguous"]) == 0 && len(req.Header.Values("If-Range")) == 0 &&
		span >= 512*1024 && span <= 16*MiB && (q.Get("generation") == "" || f.explicit) {
		f.rangeLimit = r.file.Offset() + r.file.Length()
	}
	if req.Method == http.MethodGet && kind == "playback" && f.sid != "" &&
		!f.focused && f.rangeEnd != 0 && len(req.Header.Values("If-Range")) == 0 &&
		len(q["contiguous"]) == 1 && q.Get("contiguous") == "1" {
		f.continuationEnd = r.file.Offset() + r.file.Length()
	}
	if n, e := strconv.ParseInt(q.Get("bitrate_bps"), 10, 64); e == nil && n >= 64000 && n <= 1000000000 {
		f.hint = n / 8
		f.explicitRate = true
	}
}
func (p *streamPlanner) event(f *flow, unit int64, reason string) {
	if len(p.history) >= 64 {
		p.history = p.history[1:]
	}
	p.history = append(p.history, state.Event{At: time.Now().UnixMilli(), ID: f.id, Piece: int(f.pos / unit), Reason: reason, Offset: f.pos, Sent: f.sent, Repeated: f.repeated, ReadBytes: f.readBytes})
}
func (f *flow) video() bool { return f.kind == "auto" || f.kind == "playback" || f.kind == "seek" }
func (f *flow) active(now time.Time) bool {
	return !f.stale && (f.video() || f.kind == "audio") && (f.waiting || now.Sub(f.last) < 2*time.Second)
}
func (r *Reader) beforeRead() {
	c, f := r.cache, r.flow
	p := &c.planner
	p.Lock()
	defer p.Unlock()
	if f.closed || r.cancelled() {
		return
	}
	now := time.Now()
	pos := r.file.Offset() + r.offset
	// MIME sniffing or an ignored range can read outside the supplied
	// interval. Never turn the hint into a hard EOF or block a real read.
	if f.rangeEnd != 0 {
		limit := r.file.Offset() + r.file.Length()
		if pos >= f.rangeStart && pos < f.rangeEnd {
			limit = f.rangeEnd
		}
		if limit != f.fileEnd {
			f.fileEnd = limit
			p.last = time.Time{}
		}
	}
	fresh := !p.flows[f]
	seek := !fresh && pos != f.pos
	changed := fresh || seek || now.Sub(f.last) > 2*time.Second || now.Sub(p.last) >= 180*time.Millisecond
	if p.flows == nil {
		p.flows = map[*flow]bool{}
		p.generations = map[string]uint64{}
	}
	if fresh || seek {
		if pos < 0 || pos >= f.fileEnd {
			return
		}
		f.pos = pos
		if fresh {
			f.high = pos
		}
		f.confirmed = 0
		f.fromCache = pos < f.fileEnd && c.blocks[pos/c.pieceLength].Completion().Complete
		f.session = r.Session
		f.group = f.id
		f.sample = now
		f.windowBytes = 0
		f.fast = f.slow
		if f.hint == 0 {
			f.hint = 4 * MiB
			if f.kind == "audio" {
				f.hint = 128 * 1024
			}
		}
		f.rate = f.hint
		if f.sid != "" && (f.video() || f.kind == "preview") && f.explicit {
			key := "video:" + f.sid
			if f.kind == "preview" {
				key = "preview:" + f.sid
			}
			f.stale = f.generation < p.generations[key]
			if !f.stale {
				p.generations[key] = f.generation
			}
		}
		for old := range p.flows {
			if old == f {
				continue
			}
			same := f.sid != "" && old.sid == f.sid
			if same && f.kind == "preview" && old.kind == "preview" && f.generation > old.generation {
				old.stale = true
				if old.cancel != nil {
					old.cancel()
				}
			}
			if same {
				f.group = old.group
			}
			if same && f.video() && old.video() && !f.stale && old.slow > 0 && old.slow > f.slow {
				f.slow = old.slow
				f.fast = old.slow
			}
			if !f.video() || !old.video() || f.stale {
				continue
			}
			if same && f.explicit && f.generation > old.generation && !old.stale {
				old.stale = true
				p.event(old, c.pieceLength, "superseded")
			}
			if !old.waiting && (same || f.sid == "" && old.sid == "") && abs64(old.pos-pos) > c.pieceLength*2 {
				old.last = time.Time{}
			}
		}
		p.flows[f] = true
		p.event(f, c.pieceLength, f.kind)
	}
	f.startWait = now
	f.waiting = true
	f.last = now
	if changed || f.pos%c.pieceLength == 0 || f.pos < f.fileEnd && p.plan[int(f.pos/c.pieceLength)].Priority == 0 && !c.blocks[f.pos/c.pieceLength].Completion().Complete {
		c.replan(now)
	}
}
func abs64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}
func (r *Reader) cancelled() bool {
	return r.ctx != nil && r.ctx.Err() != nil
}

func (r *Reader) afterRead(n int, err error) {
	c, f := r.cache, r.flow
	p := &c.planner
	p.Lock()
	defer p.Unlock()
	f.readBytes += int64(n)
	if f.closed || r.cancelled() {
		return
	}
	now := time.Now()
	old := f.pos
	f.pos += int64(n)
	f.waiting = false
	f.last = now
	if f.readBytes == int64(n) && n > 0 {
		f.first = now.Sub(f.since).Milliseconds()
		src := "swarm"
		if f.fromCache {
			src = "cache"
		}
		p.event(f, c.pieceLength, fmt.Sprintf("first byte %dms %s", f.first, src))
	}
	if f.http && err != nil && err != io.EOF {
		f.outcome = "read error"
	}
	wait := now.Sub(f.startWait)
	if wait > 20*time.Millisecond {
		p.recent[p.observations%len(p.recent)] = wait.Milliseconds()
		p.observations++
	}
	if wait > 100*time.Millisecond {
		f.sample = f.sample.Add(wait)
		p.event(f, c.pieceLength, fmt.Sprintf("wait %dms", wait.Milliseconds()))
	}
	// The HTTP writer accounts for delivery once Write returns. Other
	// consumers (including ReadFile) consume bytes directly on Read.
	if !f.http {
		f.sent += int64(n)
		f.consume(int64(n), now)
	}
	// For a short contiguous response the final HTTP Write decides
	// whether this is a successful handoff or a cancellation. A blocked
	// writer is still covered by the normal tick and disconnect callback.
	if f.http && (f.continuationEnd != 0 || f.rangeLimit != 0) && f.pos == f.rangeEnd && (err == nil || err == io.EOF) {
		return
	}
	if f.pos >= f.fileEnd || old/c.pieceLength != f.pos/c.pieceLength || err != nil || f.readBytes == int64(n) || !f.http && f.confirmed >= 512*1024 && f.confirmed-int64(n) < 512*1024 {
		c.replan(now)
	}
}

func (f *flow) consume(n int64, now time.Time) {
	unique := min(n, max(0, f.pos-f.high))
	f.windowBytes += unique
	f.repeated += n - unique
	f.high = max(f.high, f.pos)
	f.confirmed += n
	if dt := now.Sub(f.sample).Seconds(); dt >= .5 {
		// Removing blocked time can turn an HTTP burst into an impossible
		// rate sample. Bound it before both EWMAs, otherwise a single
		// burst can keep all viewers in deficit for tens of seconds.
		instant := min(float64(f.windowBytes)/dt, float64(4*f.hint))
		if f.slow == 0 {
			f.slow = float64(f.hint)
			f.fast = f.slow
		}
		f.fast += (instant - f.fast) * (1 - math.Exp(-dt/2.5))
		f.slow += (instant - f.slow) * (1 - math.Exp(-dt/18))
		f.rate = max(65536, min(f.hint*4, int64(.75*f.slow+.25*f.fast)))
		if f.explicitRate {
			f.rate = max(f.rate, f.hint)
		}
		f.windowBytes = 0
		f.sample = now
	}
}

// TrackHTTP must be called before SetContext and the first read.
func (r *Reader) TrackHTTP() {
	if r.flow != nil {
		r.flow.http = true
	}
}

const FocusThreshold = 4 * MiB

// Called before the HTTP handler starts reading.
func (r *Reader) Focused() bool { return r.flow != nil && r.flow.focused }

// HTTPWrite counts even a partial write in the wire totals. Interrupted
// writes never feed the demand estimator or confirm a viewing session.
func (r *Reader) HTTPWrite(n int, failed bool) {
	f := r.flow
	if f == nil {
		return
	}
	p := &r.cache.planner
	p.Lock()
	defer p.Unlock()
	f.sent += int64(n)
	p.httpStats.HTTPSentBytes += int64(n)
	if failed {
		f.outcome = "write error"
		r.detach()
		return
	}
	if f.closed || f.stale || r.cancelled() || f.outcome != "" || n == 0 {
		return
	}
	now := time.Now()
	f.consume(int64(n), now)
	if f.focused && f.confirmed >= FocusThreshold {
		f.kind, f.focused = "playback", false
		p.event(f, r.cache.pieceLength, "promoted")
		r.cache.replan(now)
		return
	}
	threshold := min(512*1024, r.cache.pieceLength)
	if f.confirmed >= threshold && f.confirmed-int64(n) < threshold {
		r.cache.replan(now)
	}
}

// HTTPFinish runs on the handler goroutine after ServeContent returns.
func (r *Reader) HTTPFinish(complete bool) {
	if f := r.flow; f != nil {
		p := &r.cache.planner
		p.Lock()
		defer p.Unlock()
		if f.outcome == "" && !r.cancelled() {
			f.outcome = "complete"
			if !complete {
				f.outcome = "read error"
			}
		}
	}
}

// Called under planner.Lock. This must not Close the underlying reader:
// a Read or a Write may still be in progress on the serving goroutine.
func (r *Reader) detach() {
	f, c := r.flow, r.cache
	if f.closed {
		return
	}
	f.closed = true
	p := &c.planner
	if p.flows[f] {
		delete(p.flows, f)
		if !shadow {
			hybrid.Default.StreamBudget(f.session, false, 0)
		}
		var completed uint64
		if !r.cancelled() {
			p.learn(f, time.Now())
		}
		if f.http && (f.continuationEnd != 0 || f.rangeLimit != 0) && !f.stale && !r.cancelled() &&
			f.outcome == "complete" && f.pos == f.rangeEnd && f.sent == f.rangeEnd-f.rangeStart {
			completed = f.id
		}
		c.replanAfterRange(time.Now(), completed)
	}
}

func (r *Reader) unplan() {
	c, f := r.cache, r.flow
	p := &c.planner
	p.Lock()
	defer p.Unlock()
	if f.finished {
		return
	}
	f.finished = true
	r.detach()
	reason := "closed"
	if f.outcome != "" {
		reason = f.outcome
	}
	if r.cancelled() && reason != "complete" {
		reason = "cancelled"
		if r.ctx.Err() == context.DeadlineExceeded {
			reason = "timeout"
		}
	}
	var discarded int64
	if f.http && reason != "closed" {
		stats := &p.httpStats
		switch reason {
		case "complete":
			stats.HTTPCompleted++
		case "cancelled":
			stats.HTTPCancelled++
		case "timeout":
			stats.HTTPTimeouts++
		case "write error":
			stats.HTTPWriteErrors++
		case "read error":
			stats.HTTPReadErrors++
		}
		discarded = max(0, f.readBytes-f.sent)
		stats.HTTPDiscardedBytes += discarded
	}
	if f.http || !f.last.IsZero() {
		p.event(f, c.pieceLength, reason)
		p.history[len(p.history)-1].DiscardedBytes = discarded
	}
}
func (c *Cache) watchStreams(t *torrent.Torrent) {
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-t.Closed():
			return
		case now := <-tick.C:
			p := &c.planner
			p.Lock()
			if len(p.flows) > 0 || p.mkv.origin != nil {
				c.replan(now)
			}
			p.Unlock()
		}
	}
}
func (c *Cache) streamStateLocked(s *state.CacheState) {
	p := &c.planner
	s.Strategy = "deadline"
	if shadow {
		s.Strategy = "shadow"
	}
	s.Readers = append([]*state.ReaderState{}, p.rows...)
	s.HTTPStats = p.httpStats
	s.Events = append([]state.Event{}, p.history...)
	s.Plan = map[int]state.Demand{}
	if c.torrent == nil {
		return
	}
	s.DialQueue, s.DialAttempts, s.DialRotations = c.torrent.StreamDials()
	s.DialStarvedRotations, s.DialPreferred, s.DialIdleCredits = c.torrent.StreamDialProgress()
	s.DHTLookups, s.DHTValues, s.DHTErrors = c.torrent.StreamDiscovery()
	s.BlockRetries = c.torrent.StreamRetries()
	pending := c.torrent.StreamPending()
	s.Pending = pending
	for i, d := range p.plan {
		d.Pending = pending[i]
		s.Plan[i] = d
	}
}

// A short wait on a healthy head can be normal at a piece boundary.
// A prolonged wait overrides a high historical rate after a seek.
func streamStarved(r *state.ReaderState) bool {
	return r.Mode == "active" && r.BufferMS == 0 && r.WaitMS >= 750 &&
		(r.Useful < r.Rate || r.WaitMS >= 2000)
}

// Called under planner.Lock. Never hold a storage lock while entering the engine.
func (c *Cache) replan(now time.Time) {
	c.replanAfterRange(now, 0)
}

func (c *Cache) replanAfterRange(now time.Time, completed uint64) {
	t := c.torrent
	if t == nil || c.isClosed.Load() {
		return
	}
	p := &c.planner
	p.last = now
	if p.measured.IsZero() || now.Sub(p.measured) >= time.Second {
		stats := t.Stats()
		useful := stats.BytesReadUsefulData.Int64()
		if p.measured.IsZero() {
			p.net = 4 * MiB
		} else if useful > p.useful || len(p.plan) > 0 {
			sample := float64(useful-p.useful) / now.Sub(p.measured).Seconds()
			p.jitter = .8*p.jitter + .2*math.Abs(sample-p.net)
			p.net = .75*p.net + .25*sample
		}
		p.measured = now
		p.useful = useful
	}
	pref := hybrid.Default.Policy(c.hash.HexString()).Prefetch
	c.advanceMKV(now, pref)
	flows := make([]*flow, 0, len(p.flows))
	counts := map[uint64]int{}
	var required int64
	paired := map[uint64]int64{}
	adjacentFlows := map[*flow]bool{}
	spare := true
	for f := range p.flows {
		flows = append(flows, f)
		if f.active(now) {
			counts[f.group]++
			if pref && p.adjacent(f, now) {
				adjacentFlows[f] = true
				// Adjacent GETs share a playback clock, not two video bitrates.
				if f.rate > paired[f.group] {
					required += f.rate - paired[f.group]
					paired[f.group] = f.rate
				}
			} else {
				required += f.rate
			}
			if f.pos >= 0 && f.pos < f.fileEnd && !c.blocks[f.pos/c.pieceLength].Completion().Complete {
				spare = false
			}
		}
	}
	sort.Slice(flows, func(i, j int) bool { return flows[i].last.After(flows[j].last) })
	p.rows = nil
	d := map[int]state.Demand{}
	offsets := map[int]int64{}
	owners := map[uint64]uint64{}
	starved := map[uint64]bool{}
	underfed := map[uint64]bool{}
	unit := c.pieceLength
	samples := p.recent[:min(p.observations, len(p.recent))]
	latency := int64(80)
	if len(samples) > 0 {
		copySamples := append([]int64(nil), samples...)
		sort.Slice(copySamples, func(i, j int) bool { return copySamples[i] < copySamples[j] })
		latency = min(1800, max(latency, copySamples[(len(samples)-1)*95/100]))
	}
	deficit := float64(required) > p.net
	spare = spare && p.net > 1.2*float64(required) && (shadow || hybrid.Default.SpareCapacity())
	sBytes := t.StreamBytes()

	coldHead := map[uint64]bool{}
	for _, f := range flows {
		if f.pos < 0 || f.pos >= f.fileEnd {
			if !shadow {
				hybrid.Default.StreamBudget(f.session, false, 0)
			}
			continue
		}
		i := int(f.pos / unit)
		if i >= len(c.blocks) {
			continue
		}
		active := f.active(now)
		mode := "idle"
		if active {
			mode = "active"
		} else if f.stale {
			mode = "stale"
		} else if !f.video() {
			mode = "technical"
		}
		// A confirmed series of small ranges can cross the response boundary
		// only in the planner. Keep fileEnd intact so completing this response
		// immediately drops the window, even before Close.
		planEnd := f.fileEnd
		adjacent := adjacentFlows[f]
		continuing := active && pref && f.continuationEnd != 0 && f.fileEnd == f.rangeEnd
		if continuing {
			planEnd = f.continuationEnd
		} else if adjacent {
			planEnd = f.rangeLimit
		}
		remain := planEnd - f.pos
		var buffered int64
		for k := i; k < len(c.blocks) && k < i+128 && buffered < remain; k++ {
			if !c.blocks[k].Completion().Complete {
				break
			}
			buffered = min(remain, int64(k+1)*unit-f.pos)
		}
		seconds := float64(buffered) / float64(f.rate)
		if buffered == remain {
			seconds = 60
		}
		budget := int64(128 * MiB)
		if !shadow {
			budget = hybrid.Default.StreamBudget(f.session, active, seconds)
		}
		if f.lastSample.IsZero() {
			f.lastSample = now
			f.lastBytes = sBytes[f.id]
		} else if dt := now.Sub(f.lastSample).Seconds(); dt >= .5 {
			f.useful = max(0, int64(float64(sBytes[f.id]-f.lastBytes)/dt))
			f.lastBytes = sBytes[f.id]
			f.lastSample = now
		}
		groups := max(1, len(counts))
		share := min(budget, c.capacity/2) / int64(groups*max(1, counts[f.group]))
		window := int64(1)
		if adjacent {
			// Several seconds of near demand even when the head is missing.
			// Keep the existing per-reader and global fairness budgets.
			window = min(share, 64*MiB, max(4*unit, 6*f.rate))
		} else if continuing {
			// A short range may already be on SSD. Start immediately, but
			// never acquire the wide spare-bandwidth window on this hint.
			window = min(share, 32*MiB, 3*f.rate)
		} else if active && pref {
			// A fresh HTTP range may just be a header or index. Admit only its head.
			if f.confirmed >= min(512*1024, unit) {
				// Keep a time-based near window even below target rate. Two
				// pieces alone may cover less than a second of UHD. Requiring
				// two seconds already cached before admitting those bytes would
				// permanently lock fast streams out of read-ahead.
				window = min(share, max(2*unit, min(32*MiB, 3*f.rate)))
				if f.confirmed < unit {
					window = min(window, 2*unit-f.pos%unit)
				}
				if deficit {
					window = min(window, max(2*unit, 5*f.rate/2))
				}
				if spare && seconds >= 2 && f.confirmed >= unit {
					horizon := int64(8)
					if p.jitter > .25*p.net {
						horizon = 12
					}
					window = min(share, horizon*f.rate)
				}
			}
		}
		end := min(len(c.blocks), i+96, int((f.pos+min(remain, max(1, window))+unit-1)/unit))
		if !active && !f.waiting && (f.stale || f.video() || now.Sub(f.last) > 250*time.Millisecond) {
			end = i
		}
		if active && pref && !shadow && (continuing || adjacent || f.confirmed >= min(unit, 512*1024)) {
			for j := i + 1; j < end && j <= i+3 && int64(j-i)*unit <= 16*MiB; j++ {
				c.blocks[j].Warm()
			}
		}
		row := &state.ReaderState{Useful: f.useful, Repeated: f.repeated, Deficit: deficit && active, Start: i, Reader: i, End: end, ID: f.id, Group: f.group, Generation: f.generation, Intent: f.kind, Mode: mode, Offset: f.pos, Rate: f.rate, ReadBytes: f.readBytes, Sent: f.sent, FirstMS: f.first, BufferMS: buffered * 1000 / f.rate, Window: max(0, min(planEnd, int64(end)*unit)-f.pos)}
		if f.waiting {
			row.WaitMS = max(0, now.Sub(f.startWait).Milliseconds())
		}
		if active && f.video() && f.confirmed >= min(512*1024, unit) && row.WaitMS >= 120 && row.BufferMS == 0 && p.net < .85*float64(required) {
			underfed[f.group] = true
		}
		if active && f.video() && f.waiting && f.sent == 0 && buffered == 0 {
			coldHead[f.group] = true
		}
		if streamStarved(row) {
			starved[f.group] = true
		}
		p.rows = append(p.rows, row)
		owners[f.id] = f.group
		var bytesDue int64
		for k := i; k < end; k++ {
			if c.blocks[k].Completion().Complete {
				continue
			}
			missing := t.PieceBytesMissing(k)
			bytesDue += max(0, missing)
			need := max(0, int64(k)*unit-f.pos) * 1000 / f.rate
			eta := int64(float64(bytesDue)*float64(groups)*1000/max(128*1024, p.net)) + latency
			slack := need - eta - 350
			priority := 2
			switch {
			case f.kind == "lookup" && f.waiting:
				priority = 5
			case !active:
				priority = 1
			case k == i || slack <= 0 && k == i+1:
				priority = 5
			case slack < 2000 && need < 4000:
				priority = 4
			case need < 6500:
				priority = 3
			}
			old, ok := d[k]
			if !ok || priority > old.Priority || priority == old.Priority && (need < old.NeedMS || need == old.NeedMS && f.id > old.Owner) {
				offsets[k] = max(0, f.pos-int64(k)*unit)
				d[k] = state.Demand{Owner: f.id, NeedMS: need, ReadyMS: eta, SlackMS: slack, Priority: priority}
			}
		}
	}
	if len(p.generations) > 1024 {
		for k := range p.generations {
			keep := false
			for f := range p.flows {
				if "video:"+f.sid == k || "preview:"+f.sid == k {
					keep = true
					break
				}
			}
			if !keep {
				delete(p.generations, k)
			}
		}
	}
	var handoff []int
	for i, old := range p.plan {
		if _, still := d[i]; !still && p.videoOwners[old.Owner] && t.PieceState(i).Partial {
			p.rememberPartial(i)
			if len(flows) == 0 && hybrid.Default.Policy(c.hash.HexString()).Background {
				handoff = append(handoff, i)
			}
		}
	}
	p.videoOwners = make(map[uint64]bool)
	for _, f := range flows {
		if f.kind == "playback" && !f.focused && !f.stale {
			p.videoOwners[f.id] = true
		}
	}
	p.plan = d
	if shadow {
		return
	}
	prios := make(map[int]int, len(d))
	groups := map[uint64][]int{}
	for k, v := range d {
		prios[k] = v.Priority
		if v.Priority > 1 {
			owner := owners[v.Owner]
			groups[owner] = append(groups[owner], k)
		}
	}
	lanes := make([]torrent.StreamLane, 0, len(groups))
	for id, indices := range groups {
		sort.Slice(indices, func(a, b int) bool {
			x, y := d[indices[a]], d[indices[b]]
			if x.Priority != y.Priority {
				return x.Priority > y.Priority
			}
			if x.NeedMS == 0 || y.NeedMS == 0 || deficit {
				if x.NeedMS != y.NeedMS {
					return x.NeedMS < y.NeedMS
				}
			}
			if x.SlackMS != y.SlackMS {
				return x.SlackMS < y.SlackMS
			}
			return indices[a] < indices[b]
		})
		lanes = append(lanes, torrent.StreamLane{ID: id, ColdHead: coldHead[id], Pieces: indices, Starved: starved[id], Underfed: underfed[id]})
	}
	sort.Slice(lanes, func(i, j int) bool { return lanes[i].ID < lanes[j].ID })
	byPiece := map[int]uint64{}
	for k, v := range d {
		byPiece[k] = v.Owner
	}
	t.SetStreamPlanAfterRange(prios, lanes, byPiece, offsets, completed, handoff...)
}

// Join only exactly adjacent, delivered ranges with an explicit viewer
// identity. A repeated sniff, old generation or parallel position contributes
// no bytes to another position. Keep a bounded, short-lived set per torrent.
func (p *streamPlanner) delivered(f *flow, fileStart, end, n, threshold int64, now time.Time) bool {
	if f.stale || f.closed || !f.video() || n <= 0 {
		return false
	}
	if n >= threshold {
		return true
	}
	if f.sid == "" {
		return false
	}
	span := playbackSpan{f.sid, f.generation, f.explicit, fileStart, end, n, now.Add(8 * time.Second)}
	keep := p.playback[:0]
	for _, prev := range p.playback {
		if !now.Before(prev.until) {
			continue
		}
		if prev.sid == span.sid && prev.generation == span.generation && prev.explicit == span.explicit && prev.fileStart == fileStart {
			if prev.end == end-n {
				span.size = max(span.size, prev.size+n)
				continue
			}
			if prev.end == end {
				span.size = max(span.size, prev.size)
				continue
			}
		}
		keep = append(keep, prev)
	}
	p.playback = keep
	if span.size >= threshold {
		return true
	}
	if len(keep) >= 64 {
		copy(keep, keep[1:])
		keep = keep[:len(keep)-1]
	}
	p.playback = append(keep, span)
	return false
}

// Called once on threshold crossing, or after a short successful response.
// Do not use the backend read counter, which also includes MIME probes.
func (r *Reader) ConfirmDelivery(n, threshold int64) bool {
	if r.probe || n <= 0 || r.cancelled() {
		return false
	}
	if r.flow != nil {
		var targets [2]int64
		if r.mkvPrefix != nil {
			targets = mkvTargets(r.mkvPrefix, r.file.Length())
			r.mkvPrefix = nil
		}
		p := &r.cache.planner
		p.Lock()
		ok := !r.flow.focused && !r.cancelled() && r.flow.outcome == "" && p.delivered(r.flow, r.file.Offset(), r.flow.pos, n, threshold, time.Now())
		if ok && targets != [2]int64{} {
			r.queueMKV(targets, time.Now())
		}
		p.Unlock()
		if !ok {
			return false
		}
	} else if n < threshold {
		return false
	}
	return r.Session == nil || hybrid.Default.ConfirmPlayback(r.Session)
}
