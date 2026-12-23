package torrent

import "time"

// Estimate delivery while there is actual work in this peer's queue.
// Interested can stay true for minutes during a cache hit, paused playback,
// or while a different peer has all the missing chunks.
type streamPipe struct {
	started time.Time
	last    time.Time
	elapsed time.Duration
	chunks  int64
	replies uint8
}

func (p *streamPipe) begin(now time.Time) {
	if !p.started.IsZero() {
		return
	}
	if !p.last.IsZero() && now.Sub(p.last) > 30*time.Second {
		*p = streamPipe{}
	}
	p.started = now
}

func (p *streamPipe) busy(now time.Time) time.Duration {
	if p.started.IsZero() {
		return p.elapsed
	}
	return p.elapsed + now.Sub(p.started)
}

func (p *streamPipe) stop(now time.Time) {
	p.elapsed = p.busy(now)
	p.started = time.Time{}
}

func (p *streamPipe) delivered(now time.Time) {
	if !p.started.IsZero() {
		p.elapsed = p.busy(now)
		p.started = now
	}
	p.last = now
	if p.replies < 32 {
		p.replies++
	}
	p.chunks++
	// Discount old samples after a quarter second of busy time. Repeated
	// stalls should slow us down without poisoning the entire connection.
	for p.elapsed >= 250*time.Millisecond {
		p.chunks = (p.chunks + 1) / 2
		p.elapsed /= 2
	}
}

func (p *streamPipe) limit(now time.Time, peers int, advertised int, timeout time.Duration) int {
	busy := p.busy(now)
	floor := int64(2)
	// Bound the initial investment in unknown peers, especially in large
	// swarms. A slow connection falls back to two requests after one RTT.
	if busy < 250*time.Millisecond && p.replies < 32 {
		if peers == 1 {
			// Up to 512 KiB on a solitary source. In a larger swarm keep
			// early blocks available for other peers until we see service.
			floor = 32
		} else if peers <= 3 && p.replies < 8 {
			floor = 8
		} else if peers <= 8 && p.replies < 4 {
			floor = 4
		}
	}
	// Avoid extrapolating line rate from a single short burst. Let the
	// pipeline double as useful replies arrive, within the remote reqq.
	sample := max(int64(busy), int64(50*time.Millisecond))
	slots := min(p.chunks*int64(timeout/2)/sample, 2*p.chunks+floor)
	if !p.last.IsZero() && now.Sub(p.last) > 2*time.Second {
		slots = min(slots, 32)
	}
	return int(clamp(1, int64(advertised), max(floor, slots)))
}
