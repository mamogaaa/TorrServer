package hybrid

import (
	"sync"
	"time"
)

// Serialize admission with the lifetime of every reader, including readers
// without HTTP classification. Never call into the engine with Store locked.
type backgroundGate struct {
	sync.Mutex
	readers int
	active  map[string]func()
}

func (s *Store) HoldBackground() func() {
	g := &s.bg
	g.Lock()
	s.Lock()
	g.readers++
	s.Unlock()
	for h, stop := range g.active {
		stop()
		delete(g.active, h)
		s.SetBackground(h, false)
	}
	g.Unlock()
	return sync.OnceFunc(func() {
		s.Lock()
		g.readers--
		s.Unlock()
	})
}

func (s *Store) StartBackground(h string, start func() bool, stop func()) bool {
	g := &s.bg
	g.Lock()
	defer g.Unlock()
	s.Lock()
	x := s.items[h]
	ok := g.readers == 0 && len(s.sessions) == 0 && x != nil && !x.Purge && x.Started && x.Background &&
		s.online && time.Since(s.heartbeat) < 10*time.Second && (!s.hostGuard || !s.hostPaused || s.hddPermit)
	s.Unlock()
	if !ok || g.active[h] != nil || !start() {
		return false
	}
	if g.active == nil {
		g.active = make(map[string]func())
	}
	g.active[h] = stop
	s.SetBackground(h, true)
	return true
}

func (s *Store) StopBackground(h string) {
	g := &s.bg
	g.Lock()
	defer g.Unlock()
	if stop := g.active[h]; stop != nil {
		stop()
		delete(g.active, h)
		s.SetBackground(h, false)
	}
}
