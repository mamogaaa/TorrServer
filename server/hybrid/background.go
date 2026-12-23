package hybrid

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Independent from reader priorities and the torrent index (also on downgrade).
type BackgroundOptions struct {
	Enabled                                  bool
	Torrents, Pieces                         int
	MiBPerSecond, DelaySeconds, StallSeconds int
}

func (o BackgroundOptions) valid() bool {
	return o.Torrents >= 1 && o.Torrents <= RecentBackground && o.Pieces >= 1 && o.Pieces <= 16 &&
		o.MiBPerSecond >= 0 && o.MiBPerSecond <= 1024 && o.DelaySeconds >= 0 && o.DelaySeconds <= 600 &&
		o.StallSeconds >= 10 && o.StallSeconds <= 600
}
func (s *Store) loadBackground() error {
	o := BackgroundOptions{Enabled: true, Torrents: RecentBackground, Pieces: 4, StallSeconds: 60}
	b, err := os.ReadFile(filepath.Join(s.hot, "background.json"))
	if errors.Is(err, os.ErrNotExist) {
		if n, _ := strconv.Atoi(os.Getenv("TS_BACKGROUND_MIB")); n > 0 {
			o.MiBPerSecond = n
		}
	} else if err != nil {
		return err
	} else {
		o = BackgroundOptions{}
		if err = json.Unmarshal(b, &o); err != nil {
			return err
		}
	}
	if !o.valid() {
		return errors.New("invalid background settings")
	}
	s.bg.options = o
	return nil
}
func (s *Store) ConfigureBackground(o BackgroundOptions) error {
	if !o.valid() {
		return errors.New("invalid background settings")
	}
	// Never hold the reader admission lock across disk I/O.
	s.saveMu.Lock()
	defer s.saveMu.Unlock()
	b, err := json.Marshal(o)
	if err != nil {
		return err
	}
	if err = atomicFile(filepath.Join(s.hot, "background.json"), b); err != nil {
		return err
	}
	s.bg.Lock()
	defer s.bg.Unlock()
	s.Lock()
	same := s.bg.options == o
	s.bg.options = o
	s.Unlock()
	if !same {
		s.stopAll()
	}
	return nil
}

// Mutations take the gate then Store. Snapshot reads under Store only.
// Never hold Store when calling into the engine.
type backgroundGate struct {
	sync.Mutex
	readers int
	closed  time.Time
	options BackgroundOptions
	active  map[string]map[int]func()
}

func (g *backgroundGate) delay() int {
	left := time.Until(g.closed.Add(time.Duration(g.options.DelaySeconds) * time.Second))
	if left <= 0 {
		return 0
	}
	return int((left + time.Second - 1) / time.Second)
}
func (s *Store) HoldBackground() func() {
	g := &s.bg
	g.Lock()
	s.Lock()
	g.readers++
	s.Unlock()
	s.stopAll()
	g.Unlock()
	return sync.OnceFunc(func() {
		s.Lock()
		g.readers--
		if g.readers == 0 {
			g.closed = time.Now()
		}
		s.Unlock()
	})
}
func (s *Store) StartBackground(h string, index int, expected BackgroundOptions, start func() bool, stop func()) bool {
	g := &s.bg
	g.Lock()
	defer g.Unlock()
	s.Lock()
	x := s.items[h]
	o := g.options
	ok := o == expected && o.Enabled && g.readers == 0 && g.delay() == 0 && len(s.sessions) == 0 && x != nil && !x.Purge && x.Started && x.Background &&
		s.online && time.Since(s.heartbeat) < 10*time.Second && (!s.hostGuard || !s.hostPaused || s.hddPermit) &&
		(g.active[h] != nil || len(g.active) < o.Torrents) && len(g.active[h]) < o.Pieces && g.active[h][index] == nil
	if ok {
		for _, item := range s.items {
			if time.Now().Before(item.playingUntil) {
				ok = false
				break
			}
		}
	}
	s.Unlock()
	if !ok || !start() {
		return false
	}
	s.Lock()
	if g.active == nil {
		g.active = make(map[string]map[int]func())
	}
	if g.active[h] == nil {
		g.active[h] = make(map[int]func())
	}
	g.active[h][index] = stop
	s.Unlock()
	return true
}
func (s *Store) stopOne(h string, i int) {
	g := &s.bg
	if stop := g.active[h][i]; stop != nil {
		stop()
		s.Lock()
		delete(g.active[h], i)
		if len(g.active[h]) == 0 {
			delete(g.active, h)
		}
		s.Unlock()
	}
}
func (s *Store) stopAll() {
	for h, a := range s.bg.active {
		for i := range a {
			s.stopOne(h, i)
		}
	}
}
func (s *Store) StopBackground(h string, i int) {
	s.bg.Lock()
	defer s.bg.Unlock()
	s.stopOne(h, i)
}
func (g *backgroundGate) pieces(h string) []int {
	var a []int
	for i := range g.active[h] {
		a = append(a, i)
	}
	sort.Ints(a)
	return a
}
