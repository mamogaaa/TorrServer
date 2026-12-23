package torrent

import "time"

// NewManagedReader leaves scheduling to SetStreamPlan. Unlike NewReader it
// never creates implicit Now demand during HTTP ServeContent's size seeks.
func (f *File) NewManagedReader() Reader {
	return &reader{managed: true, t: f.t, mu: f.t.cl.locker(), offset: f.Offset(), length: f.Length()}
}

type StreamLane struct {
	ColdHead bool // active video waiting for its first bytes, without data ahead
	Underfed bool // confirmed playback below its rate with no buffered head
	Starved  bool // active playback blocked on a missing head piece
	ID       uint64
	Pieces   []int // sorted by deadline, unique across lanes
}
type streamPlan struct {
	handoff                                *time.Timer
	cancellations                          StreamCancelStats
	idleDials                              uint64
	discovery                              streamDiscovery
	dialUntil                              time.Time
	attempts, lastDial, retries            uint64
	rotations, starvedRotations, preferred uint64
	offsets                                map[int]int64
	owners                                 map[int]uint64
	bytes                                  map[uint64]int64
	priority                               map[int]int
	lanes                                  []StreamLane
	turn                                   uint64
	credit                                 map[uint64]int
}

// SetStreamPlan takes ownership of immutable inputs. Explicit DownloadPieces
// demand stays independent so a cancelled stream cannot clear a shared job.
func (t *Torrent) SetStreamPlan(prio map[int]int, lanes []StreamLane, owners map[int]uint64, offsets map[int]int64) {
	t.SetStreamPlanAfterRange(prio, lanes, owners, offsets, 0)
}

// SetStreamPlanAfterRange drops all old priorities immediately. Only on
// successful delivery of a confirmed contiguous HTTP range, let requests
// already on the wire survive the gap to the next range for up to 120 ms.
// A new head (including a seek) or withdrawn demand reconciles them sooner.
func (t *Torrent) SetStreamPlanAfterRange(prio map[int]int, lanes []StreamLane, owners map[int]uint64, offsets map[int]int64, completed uint64, partial ...int) {
	t.cl.lock()
	defer t.cl.unlock()
	if t.closed.IsSet() {
		return
	}
	if len(lanes) > 0 {
		t.stream.dialUntil = time.Now().Add(4 * time.Second)
	}
	old := t.stream.priority
	oldOwners := t.stream.owners
	t.stream.owners = owners
	t.stream.offsets = offsets
	if len(t.stream.bytes) > 256 || t.stream.bytes == nil {
		fresh := map[uint64]int64{}
		for _, id := range owners {
			fresh[id] = t.stream.bytes[id]
		}
		t.stream.bytes = fresh
	}
	t.stream.priority = prio
	t.stream.lanes = lanes
	if len(lanes) > 0 {
		t.signalStreamDiscovery(time.Now())
	}
	credits := make(map[uint64]int, len(lanes))
	for _, l := range lanes {
		credits[l.ID] = t.stream.credit[l.ID]
	}
	t.stream.credit = credits
	cancel := false
	for i, v := range old {
		if prio[i] != v {
			t.updatePiecePriority(i)
		}
		if v > 0 && prio[i] == 0 {
			cancel = true
		}
	}
	urgent := false
	for i, level := range prio {
		if level == 5 && old[i] < 5 {
			urgent = true
		}
		if old[i] == 0 {
			t.updatePiecePriority(i)
		}
	}
	if urgent {
		for c := range t.conns {
			c.requestsLowWater = len(c.requests)
			c.tickleWriter()
		}
	}
	if cancel || (urgent && t.stream.handoff != nil) {
		if timer := t.stream.handoff; timer != nil {
			timer.Stop()
			t.stream.handoff = nil
		}
		if urgent {
			completed = 0
			partial = nil
		}
		if t.cancelExceptRange(oldOwners, completed, partial...) {
			var timer *time.Timer
			grace := 120 * time.Millisecond
			// Keep already-issued blocks for one HDD scheduling tick. This
			// never creates new demand and an urgent read supersedes it.
			if len(partial) > 0 {
				grace = 400 * time.Millisecond
			}
			timer = time.AfterFunc(grace, func() {
				t.cl.lock()
				defer t.cl.unlock()
				if t.stream.handoff == timer {
					t.stream.handoff = nil
					if !t.closed.IsSet() {
						t.cancelUnusedRequests()
					}
				}
			})
			t.stream.handoff = timer
		}
	}
}

// Serve equal urgency streams in byte quanta shared across peer writers.
// Always skip unavailable peers. Deficits survive short request pipelines.
func (c *connection) serveStreams(visit func(int) bool, quota *int) {
	t := c.t
	s := &t.stream
	n := len(s.lanes)
	limit := c.nominalMaxRequests()
	for _, floor := range []int{4, 3, 2} {
		for {
			sent := false
			start := int(s.turn % uint64(n))
			for j := 0; j < n; j++ {
				if len(c.requests) >= limit {
					return
				}
				idx := (start + j) % n
				l := s.lanes[idx]
				for _, i := range l.Pieces {
					if s.priority[i] < floor || floor < 4 && s.priority[i] != floor || !c.PeerHasPiece(i) || !t.wantPieceIndex(i) {
						continue
					}
					// Distant work may only fill short peer queues. Leave free slots
					// so a new foreground range can immediately use a fast connection.
					if floor < 4 && len(c.requests) >= (limit+1)/2 {
						return
					}
					before := len(c.requests)
					budget := s.credit[l.ID]
					if budget <= 0 {
						budget += 64 << 10
					}
					if n == 1 {
						budget = 1 << 30
					}
					if floor < 4 {
						if budget > 64<<10 {
							budget = 64 << 10
						}
					}
					*quota = budget
					more := visit(i)
					if len(c.requests) > before {
						if n > 1 {
							s.credit[l.ID] = *quota
						} else {
							s.credit[l.ID] = 0
						}
						s.turn = uint64(idx + 1)
						sent = true
					}
					if !more {
						return
					}
					if len(c.requests) > before {
						break
					}
				}
			}
			if !sent {
				break
			}
		}
	}
}

// StreamPending counts requests, not completed chunks.
func (t *Torrent) StreamPending() map[int]int {
	t.cl.rLock()
	defer t.cl.rUnlock()
	counts := map[int]int{}
	for c := range t.conns {
		for r := range c.requests {
			counts[int(r.Index)]++
		}
	}
	return counts
}
func (t *Torrent) StreamBytes() map[uint64]int64 {
	t.cl.rLock()
	defer t.cl.rUnlock()
	a := map[uint64]int64{}
	for k, v := range t.stream.bytes {
		a[k] = v
	}
	return a
}

// ResetIdlePartial is the last resort when scratch space is full. Drop the
// bitmap and bytes together, under the same lock as request admission.
func (t *Torrent) ResetIdlePartial(i int, discard func() bool) bool {
	t.cl.lock()
	defer t.cl.unlock()
	if t.closed.IsSet() || t.pieceComplete(i) || t.piecePriority(i) != PiecePriorityNone {
		return false
	}
	p := &t.pieces[i]
	if p.hashing || p.queuedForHash() {
		return false
	}
	p.pendingWritesMutex.Lock()
	defer p.pendingWritesMutex.Unlock()
	if p.pendingWrites != 0 || !discard() {
		return false
	}
	t.pendAllChunkSpecs(i)
	t.publishPieceChange(i)
	return true
}
