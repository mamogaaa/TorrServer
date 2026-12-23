package hybrid

import (
	"errors"
	"sort"
	"time"
)

type Session struct {
	confirmed bool
	near      bool
	idle      bool
	hash      string
	probe     bool
	until     time.Time
	ready     bool
}
type View struct {
	BackgroundPieces   []int
	BackgroundPriority int
	BackgroundActive   bool
	Policy
	Started                        bool
	Total, Hot, Cold, Cached, Last int64
	Readers, Probes                int
}
type Stats struct {
	BackgroundSettings BackgroundOptions
	BackgroundWait     int
	PressureStats
	DefaultPolicy                                                      Policy
	HDDPermit                                                          bool
	Foreground                                                         bool
	HostGuard, HostPaused                                              bool
	Enabled, Online, Critical, Limited                                 bool
	Hot, Cold, HotMax, ColdMax, Hits, Misses, Writes, Reads, Evictions int64
	Items                                                              map[string]View
}

func (s *Store) Snapshot() Stats {
	if s == nil {
		return Stats{}
	}
	s.Lock()
	defer s.Unlock()
	z := Stats{Enabled: true, DefaultPolicy: defaultPolicy(), Online: s.online && time.Since(s.heartbeat) < 10*time.Second, HotMax: s.hotMax, ColdMax: s.coldMax, Hits: s.hits, Misses: s.misses, Writes: s.writes, Reads: s.reads, Evictions: s.evictions, Items: map[string]View{}}
	z.PressureStats = s.pressure
	z.BackgroundSettings = s.bg.options
	z.BackgroundWait = s.bg.delay()

	z.HDDPermit = s.hddPermit && z.Online
	z.HostGuard = s.hostGuard
	z.HostPaused = s.hostGuard && (s.hostPaused || !z.Online)
	z.Critical, z.Limited = s.mode()
	for h, x := range s.items {
		a, b, c := x.usage()
		z.Hot += a
		z.Cold += b
		z.Items[h] = View{Policy: x.Policy, Started: x.Started, Total: x.Total, Hot: a, Cold: b, Cached: c, Last: x.Last, Readers: x.readers, Probes: x.probes, BackgroundActive: len(s.bg.active[h]) > 0, BackgroundPieces: s.bg.pieces(h)}
		if time.Now().Before(x.playingUntil) {
			z.Foreground = true
		}
	}
	z.Foreground = z.Foreground || s.bg.readers > 0 || len(s.sessions) > 0
	for i, h := range z.ranked() {
		v := z.Items[h]
		v.BackgroundPriority = backgroundPriority(i, s.bg.options.Torrents)
		z.Items[h] = v
	}
	return z
}
func (s *Store) Configure(h string, p Policy, size int64) error {
	if !Valid(h) {
		return errors.New("invalid hash")
	}
	s.Lock()
	defer s.Unlock()
	if p.Pin {
		p.Background = true
		need := size
		for k, x := range s.items {
			if k != h && x.Pin {
				need += x.Total
			}
		}
		if size <= 0 || need > s.coldMax*8/10 {
			return errors.New("insufficient cache for pin")
		}
	}
	x := s.items[h]
	if x == nil {
		x = &Item{Total: size}
		s.items[h] = x
	}
	if x.Purge {
		return errors.New("cache deletion in progress")
	}
	x.Policy = p
	x.Explicit = true
	x.Started = p.Pin || p.Background && x.Total <= s.coldMax*8/10 && (x.Started || s.hasPlayback(h) || time.Now().Before(x.playingUntil))
	s.dirty = true
	return nil
}
func (s *Store) Remove(h string) {
	s.Lock()
	defer s.Unlock()
	if x := s.items[h]; x != nil {
		x.Policy = defaultPolicy()
		x.Explicit = false
		x.Started = false
		x.Purge = true
		s.dirty = true
		s.wake()
	}
}

// Begin is for callers that already know this is a real playback or a probe.
func (s *Store) Begin(h string, probe bool) *Session {
	v := s.OpenReader(h, probe)
	if !probe {
		s.ConfirmPlayback(v)
	}
	return v
}

// OpenReader protects the data and gives even the first byte a streaming
// budget. A header sniff or failed range must not enroll a torrent in Auto.
func (s *Store) OpenReader(h string, probe bool) *Session {
	s.Lock()
	defer s.Unlock()
	x := s.items[h]
	if x == nil {
		return nil
	}
	v := &Session{hash: h, probe: probe, until: time.Now().Add(2 * time.Second)}
	s.sessions[v] = true
	if probe {
		x.probes++
	} else {
		x.readers++
	}
	return v
}

// Caller holds the store lock.
func (s *Store) hasPlayback(h string) bool {
	for v := range s.sessions {
		if v.hash == h && v.confirmed {
			return true
		}
	}
	return false
}

func (s *Store) ConfirmPlayback(v *Session) bool {
	s.Lock()
	defer s.Unlock()
	if v == nil || !s.sessions[v] || v.probe || v.confirmed {
		return false
	}
	x := s.items[v.hash]
	if x == nil || x.Purge {
		return false
	}
	v.confirmed = true
	x.Last = time.Now().Unix()
	if x.Background && x.Total <= s.coldMax*8/10 {
		x.Started = true
	}
	s.dirty = true
	return true
}
func (s *Store) End(v *Session) {
	s.Lock()
	defer s.Unlock()
	if !s.sessions[v] {
		return
	}
	delete(s.sessions, v)
	if len(s.sessions) == 0 {
		s.bg.closed = time.Now()
	}
	x := s.items[v.hash]
	if v.probe {
		x.probes--
	} else {
		x.readers--
		if v.confirmed {
			s.grace = time.Now().Add(60 * time.Second)
		}
	}
}
func (s *Store) Buffer(v *Session, seconds float64) {
	s.Lock()
	defer s.Unlock()
	if !s.sessions[v] || v.probe {
		return
	}
	if seconds < 10 {
		v.ready = false
	} else if seconds >= 30 {
		v.ready = true
	}
}
func (s *Store) mode() (critical, limited bool) {
	limited = time.Now().Before(s.grace)
	for v := range s.sessions {
		if !v.probe && !v.idle {
			limited = true
			if !v.ready || time.Now().Before(v.until) {
				critical = true
			}
		}
	}
	return
}
func (s *Store) Policy(h string) Policy {
	s.Lock()
	defer s.Unlock()
	if x := s.items[h]; x != nil {
		return x.Policy
	}
	return defaultPolicy()
}
func (s *Store) Evict(h string) error {
	s.Lock()
	defer s.Unlock()
	x := s.items[h]
	if x == nil || x.Pin || time.Now().Before(x.playingUntil) || x.readers+x.probes != 0 {
		return errors.New("busy, pinned or missing")
	}
	x.Purge = true
	x.Started = false
	s.dirty = true
	s.wake()
	return nil
}

// These ranks are local to the background queue. Negative values must
// never be cast to the unsigned piece priorities in the peer engine.
const RecentBackground = 3

func backgroundPriority(i, slots int) int { return -min(65535, max(1, i-slots+2)) }

func (z Stats) Queue() []string {
	if z.Foreground || z.HostPaused && !z.HDDPermit {
		return nil
	}
	return z.ranked()
}
func (z Stats) ranked() []string {
	var a []string
	for h, v := range z.Items {
		if v.Started && v.Background && (v.Total == 0 || v.Cached < v.Total) {
			a = append(a, h)
		}
	}
	sort.Slice(a, func(i, j int) bool {
		x, y := z.Items[a[i]], z.Items[a[j]]
		if x.Last != y.Last {
			return x.Last > y.Last
		}
		return a[i] < a[j]
	})
	return a
}

// Jellyfin can buffer a whole file and close the HTTP request while playback
// is still in progress. A heartbeat extends the low-bandwidth interval, never
// starts an unknown job, and expires automatically if the client disappears.
func (s *Store) Playing(h string) {
	s.Lock()
	defer s.Unlock()
	x := s.items[h]
	if x == nil || x.Purge || x.Last == 0 {
		return
	}
	now := time.Now()
	x.playingUntil = now.Add(15 * time.Second)
	s.grace = now.Add(60 * time.Second)
	if now.Unix()-x.Last >= 30 {
		x.Last = now.Unix()
		s.dirty = true
	}
}

// StreamBudget shares speculative bytes across active torrents. Explicit reads
// remain possible even when another swarm is stalled.
func (s *Store) StreamBudget(v *Session, active bool, seconds float64) int64 {
	s.Lock()
	defer s.Unlock()
	if v != nil && s.sessions[v] {
		v.idle = !active
		v.near = seconds >= 2
		if seconds < 3 {
			v.ready = false
		} else if seconds >= 7 {
			v.ready = true
		}
	}
	hashes := map[string]bool{}
	for a := range s.sessions {
		if !a.idle && !a.probe {
			hashes[a.hash] = true
		}
	}
	return min(128*MiB, min(s.hotMax/4, 256*MiB)/int64(max(1, len(hashes))))
}

// SpareCapacity prevents a well-fed swarm from expanding its distant window
// while another viewer needs its first seconds. The near window is independent.
func (s *Store) SpareCapacity() bool {
	s.Lock()
	defer s.Unlock()
	for r := range s.sessions {
		if !r.probe && !r.idle && !r.near {
			return false
		}
	}
	return s.scratch < min(512*MiB, s.hotMax/4)
}
