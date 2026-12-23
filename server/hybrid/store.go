// Package hybrid shares verified BitTorrent pieces across readers and restarts.
// Only the cold worker touches the network filesystem for writes.
package hybrid

import (
	"crypto/sha1"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"golang.org/x/sync/singleflight"
)

const MiB = 1 << 20

type Policy struct {
	Prefetch   bool
	Background bool
	Pin        bool
}

func defaultPolicy() Policy { return Policy{Prefetch: true, Background: true} }

type Item struct {
	playingUntil time.Time

	epoch uint64
	Policy
	Explicit    bool
	Started     bool
	Last        int64
	Total, Unit int64
	// H = hot only, B = both, C = cold only. Position is the piece index.
	Locations         []byte
	Purge             bool
	readers, probes   int
	hot, cold, cached int64
}
type Store struct {
	bg                               backgroundGate
	pending                          []*coldWrite
	pressure                         PressureStats
	drainCursor                      string
	hostGuard, hostPaused, hddPermit bool
	checkHostAt                      time.Time
	fifo                             []string
	warming                          map[string]bool
	uploadBusy                       bool
	saveMu                           sync.Mutex
	BeforePurge                      func(string)
	heartbeat                        time.Time
	scratch, reserved                int64

	sync.Mutex
	items                                  map[string]*Item
	hot, cold                              string
	hotMax, coldMax                        int64
	online, dirty, cleaning                bool
	sessions                               map[*Session]bool
	grace                                  time.Time
	hits, misses, writes, reads, evictions int64
	flight                                 singleflight.Group
	lanes                                  chan struct{}
	memory                                 map[string][]byte
	memorySize                             int
	changed                                chan struct{}
}

var Default *Store

func Open(hot, cold string, hotMax, coldMax int64) (*Store, error) {
	if hot == "" || cold == "" || hot == cold || hotMax < 8*MiB || coldMax < hotMax {
		return nil, errors.New("invalid hybrid paths or capacity")
	}
	if err := os.MkdirAll(hot, 0700); err != nil {
		return nil, err
	}
	s := &Store{hostGuard: os.Getenv("TS_HOST_GUARD") == "1", warming: map[string]bool{}, hot: hot, cold: cold, hotMax: hotMax, coldMax: coldMax, items: map[string]*Item{}, sessions: map[*Session]bool{}, lanes: make(chan struct{}, 4), memory: map[string][]byte{}, changed: make(chan struct{}, 1)}
	if err := s.loadBackground(); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(hot, "index.json"))
	if err == nil {
		if err = json.Unmarshal(b, &s.items); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	for h, x := range s.items {
		if !Valid(h) || x == nil {
			return nil, errors.New("bad hybrid index")
		}
		// Legacy indexes did not distinguish Stream from an untouched policy.
		// Never retroactively schedule a download, even for an old Last timestamp.
		if !x.Explicit && x.Policy != defaultPolicy() {
			if x.Policy == (Policy{}) {
				x.Policy = defaultPolicy()
			} else {
				x.Explicit = true
			}
			s.dirty = true
		}
		for i, v := range x.Locations {
			if v == 'H' || v == 'B' {
				if st, e := os.Stat(s.path(h, i)); e != nil || st.Size() != x.size(i) {
					if v == 'H' {
						x.Locations[i] = 0
					} else {
						x.Locations[i] = 'C'
					}
					s.dirty = true
				}
			}
		}
		for i, v := range x.Locations {
			x.Locations[i] = 0
			x.set(i, v)
		}
	}
	return s, nil
}
func Valid(h string) bool                    { return len(h) == 40 && strings.Trim(h, "0123456789abcdef") == "" }
func (s *Store) path(h string, i int) string { return filepath.Join(s.hot, h, fmt.Sprint(i)) }
func (s *Store) Flush() error {
	s.saveMu.Lock()
	defer s.saveMu.Unlock()
	s.Lock()
	if !s.dirty {
		s.Unlock()
		return nil
	}
	b, e := json.Marshal(s.items)
	s.dirty = false
	s.Unlock()
	if e == nil {
		e = atomicFile(filepath.Join(s.hot, "index.json"), b)
	}
	if e != nil {
		s.Lock()
		s.dirty = true
		s.Unlock()
	}
	return e
}
func atomicFile(path string, b []byte) error {
	f, e := os.CreateTemp(filepath.Dir(path), ".tmp-")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	_, e = f.Write(b)
	if e == nil {
		e = f.Sync()
	}
	ce := f.Close()
	if e == nil {
		e = ce
	}
	if e != nil {
		return e
	}
	return os.Rename(f.Name(), path)
}
func (s *Store) Run() {
	go func() {
		for range time.Tick(time.Second) {
			if e := s.Flush(); e != nil {
				log.Print("hybrid index: ", e)
			}
		}
	}()
	go func() {
		for {
			select {
			case <-s.changed:
			case <-time.After(2 * time.Second):
			}
			// Merge adjacent arrivals into larger NFS writes.
			time.Sleep(80 * time.Millisecond)
			if e := s.drain(); e != nil {
				s.Lock()
				if s.online {
					log.Print("cold storage: ", e)
				}
				s.online = false
				s.Unlock()
				time.Sleep(3 * time.Second)
			}
		}
	}()
}
func (s *Store) wake() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}
func (s *Store) Bind(h string, info *metainfo.Info) {
	s.Lock()
	defer s.Unlock()
	x := s.items[h]
	if x == nil {
		x = &Item{Policy: defaultPolicy()}
		s.items[h] = x
	}
	if x.Unit == 0 {
		x.Unit = info.PieceLength
		x.Total = info.TotalLength()
		x.Locations = make([]byte, info.NumPieces())
		s.dirty = true
	}
}
func (x *Item) size(i int) int64             { return min(x.Unit, x.Total-int64(i)*x.Unit) }
func (x *Item) usage() (int64, int64, int64) { return x.hot, x.cold, x.cached }
func (x *Item) set(i int, v byte) {
	n := x.size(i)
	account := func(loc byte, n int64) {
		if loc == 0 {
			return
		}
		x.cached += n
		if loc != 'C' {
			x.hot += n
		}
		if loc != 'H' {
			x.cold += n
		}
	}
	account(x.Locations[i], -n)
	x.Locations[i] = v
	account(v, n)
}
func (s *Store) usage() (int64, int64) {
	var a, b int64
	for _, x := range s.items {
		h, c, _ := x.usage()
		a += h
		b += c
	}
	return a, b
}
func (s *Store) Has(h string, i int) bool {
	s.Lock()
	defer s.Unlock()
	x := s.items[h]
	return x != nil && !x.Purge && i < len(x.Locations) && x.Locations[i] != 0
}
func (s *Store) Put(h string, i int, data []byte) error {
	return s.putHot(h, i, data, nil, 0)
}
func (s *Store) putHot(h string, i int, data []byte, expected *Item, epoch uint64) error {
	s.Lock()
	x := s.items[h]
	if x == nil || x.Purge || (expected != nil && (expected != x || epoch != x.epoch)) || i < 0 || i >= len(x.Locations) || int64(len(data)) != x.size(i) {
		s.Unlock()
		return errors.New("invalid piece")
	}
	if x.Locations[i] != 0 {
		s.Unlock()
		return nil
	}
	epoch = x.epoch
	hot, _ := s.usage()
	if hot+s.reserved+int64(len(data)) > s.hotMax || x.readers == 0 && hot+s.reserved >= s.hotMax*3/4 {
		s.Unlock()
		return errors.New("hot cache full")
	}
	s.reserved += int64(len(data))
	s.Unlock()
	defer func() { s.Lock(); s.reserved -= int64(len(data)); s.Unlock() }()
	p := s.path(h, i)
	if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
		return err
	}
	if err := atomicFile(p, data); err != nil {
		return err
	}
	s.Lock()
	defer s.Unlock()
	if s.items[h] != x || x.Purge || x.epoch != epoch {
		return errors.New("evicted")
	}
	x.set(i, 'H')
	s.writes++
	s.dirty = true
	s.wake()
	return nil
}
func (s *Store) Read(h string, i int, want metainfo.Hash) ([]byte, error) {
	key := s.path(h, i)
	s.Lock()
	b := s.memory[key]
	if b != nil {
		s.hits++
	}
	s.Unlock()
	if b != nil {
		return b, nil
	}
	raw, e, _ := s.flight.Do(key, func() (any, error) {
		s.Lock()
		if data := s.memory[key]; data != nil {
			s.hits++
			s.Unlock()
			return data, nil
		}
		x := s.items[h]
		if x == nil || x.Purge || i >= len(x.Locations) || x.Locations[i] == 0 {
			s.Unlock()
			return nil, os.ErrNotExist
		}
		epoch := x.epoch
		loc, n, off := x.Locations[i], x.size(i), int64(i)*x.Unit
		s.Unlock()
		var b []byte
		if loc != 'C' {
			b, _ = os.ReadFile(key)
		}
		if (int64(len(b)) != n || sha1.Sum(b) != want) && loc != 'H' {
			ch := make(chan []byte, 1)
			timer := time.NewTimer(3 * time.Second)
			defer timer.Stop()
			select {
			case s.lanes <- struct{}{}:
				go func() {
					defer func() { <-s.lanes }()
					f, err := os.Open(filepath.Join(s.cold, h+".data"))
					if err != nil {
						ch <- nil
						return
					}
					defer f.Close()
					d := make([]byte, n)
					_, err = f.ReadAt(d, off)
					if err != nil {
						d = nil
					}
					ch <- d
				}()
			case <-timer.C:
				return nil, errors.New("cold queue busy")
			}
			select {
			case b = <-ch:
			case <-timer.C:
				return nil, errors.New("cold read timeout")
			}
		}
		valid := int64(len(b)) == n && sha1.Sum(b) == want
		s.Lock()
		defer s.Unlock()
		if !valid {
			s.misses++
			return nil, io.ErrUnexpectedEOF
		}
		if x.Purge || s.items[h] != x || x.epoch != epoch || x.Locations[i] == 0 {
			return nil, os.ErrNotExist
		}
		s.reads++
		s.rememberLocked(key, b)
		return b, nil
	})
	if e != nil {
		return nil, e
	}
	return raw.([]byte), nil
}
func (s *Store) Invalidate(h string, i int) {
	s.Lock()
	defer s.Unlock()
	if x := s.items[h]; x != nil && i < len(x.Locations) {
		x.set(i, 0)
		key := s.path(h, i)
		if b := s.memory[key]; b != nil {
			s.memorySize -= len(b)
			delete(s.memory, key)
			for k, v := range s.fifo {
				if v == key {
					s.fifo = append(s.fifo[:k], s.fifo[k+1:]...)
					break
				}
			}
		}
		s.dirty = true
	}
}

// The storage host renews an empty regular file while its pool has headroom.
func hostAllowsBackground(path string, now time.Time) bool {
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() != 0 {
		return false
	}
	age := now.Sub(st.ModTime())
	return age >= -10*time.Second && age < 45*time.Second
}

func (s *Store) drain() error {
	b, e := os.ReadFile(filepath.Join(s.cold, ".ts-volume"))
	if e != nil || strings.TrimSpace(string(b)) != "ts-hybrid-v1" {
		return errors.New("cold volume not mounted")
	}
	// This is the single cold-volume worker. Never stat NFS in Snapshot,
	// the scheduler, or a request handler.
	if s.hostGuard && !time.Now().Before(s.checkHostAt) {
		ok := hostAllowsBackground(filepath.Join(s.cold, ".ts-bg-ready"), time.Now())
		hdd := hostAllowsBackground(filepath.Join(s.cold, ".ts-bg-hdd-ready"), time.Now())
		s.Lock()
		s.hddPermit = hdd
		s.hostPaused = !ok
		s.Unlock()
		s.checkHostAt = time.Now().Add(2 * time.Second)
	}
	s.Lock()
	s.online = true
	s.heartbeat = time.Now()
	hot, cold := s.usage()
	if cold >= s.coldMax*9/10 {
		s.cleaning = true
	}
	if cold <= s.coldMax*8/10 {
		s.cleaning = false
	}
	keys := make([]string, 0, len(s.items))
	for k := range s.items {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return s.items[keys[i]].Last < s.items[keys[j]].Last })
	for _, h := range keys {
		x := s.items[h]
		_, cached, _ := x.usage()
		if x.readers+x.probes == 0 && (x.Purge || s.cleaning && !x.Pin && !time.Now().Before(x.playingUntil) && cached > 0) {
			x.Purge = true
			x.epoch++
			x.Started = false
			s.dirty = true
			s.Unlock()
			if e := s.Flush(); e != nil {
				return e
			}
			if s.BeforePurge != nil {
				s.BeforePurge(h)
			}
			if e = os.Remove(filepath.Join(s.cold, h+".data")); e != nil && !os.IsNotExist(e) {
				return e
			}
			if e = os.RemoveAll(filepath.Join(s.hot, h)); e != nil {
				return e
			}
			s.Lock()
			for i := range x.Locations {
				key := s.path(h, i)
				s.memorySize -= len(s.memory[key])
				delete(s.memory, key)
			}
			kept := s.fifo[:0]
			for _, key := range s.fifo {
				if s.memory[key] != nil {
					kept = append(kept, key)
				}
			}
			s.fifo = kept
			clear(x.Locations)
			x.hot = 0
			x.cold = 0
			x.cached = 0
			x.Purge = false
			x.Last = 0
			s.evictions++
			s.dirty = true
			s.Unlock()
			s.wake()
			return nil
		}
	}
	if len(s.pending) > 0 {
		return s.drainPending(cold)
	}
	if hot > s.hotMax/2 {
		var unlink []string
		for _, h := range keys {
			x := s.items[h]
			if x.readers+x.probes > 0 && hot < s.hotMax*3/4 {
				continue
			}
			for i, v := range x.Locations {
				if v == 'B' {
					x.set(i, 'C')
					hot -= x.size(i)
					unlink = append(unlink, s.path(h, i))
					s.dirty = true
					if hot <= s.hotMax*4/10 {
						break
					}
				}
			}
			if hot <= s.hotMax*4/10 {
				break
			}
		}
		if len(unlink) > 0 {
			s.Unlock()
			if e := s.Flush(); e != nil {
				return e
			}
			for _, p := range unlink {
				os.Remove(p)
			}
			s.wake()
			return nil
		}
	}
	// LRU chooses victims, not the next writer. Always rotate the writer
	// so a scanner producing new pieces cannot starve the viewing session.
	sort.Strings(keys)
	start := sort.Search(len(keys), func(i int) bool { return keys[i] > s.drainCursor })
	for n := range keys {
		h := keys[(start+n)%len(keys)]
		x := s.items[h]
		if x.cached == x.cold || x.Purge {
			continue
		}
		for i, v := range x.Locations {
			if v != 'H' {
				continue
			}
			j := i + 1
			for j < len(x.Locations) && x.Locations[j] == 'H' && int64(j-i+1)*x.Unit <= 32*MiB {
				j++
			}
			if cold+int64(j-i)*x.Unit > s.coldMax {
				s.Unlock()
				return errors.New("cold quota")
			}
			s.drainCursor = h
			playing := false
			for v := range s.sessions {
				if !v.probe {
					playing = true
					break
				}
			}
			s.Unlock()
			if playing {
				time.Sleep(300 * time.Millisecond)
			}
			f, e := os.OpenFile(filepath.Join(s.cold, h+".data"), os.O_CREATE|os.O_WRONLY, 0600)
			if e != nil {
				return e
			}
			defer f.Close()
			buf := make([]byte, 0, int64(j-i)*x.Unit)
			for k := i; k < j; k++ {
				part, e := os.ReadFile(s.path(h, k))
				if e != nil {
					return e
				}
				if int64(len(part)) != x.size(k) {
					return io.ErrUnexpectedEOF
				}
				buf = append(buf, part...)
			}
			if _, e = f.WriteAt(buf, int64(i)*x.Unit); e != nil {
				return e
			}
			if e = f.Sync(); e != nil {
				return e
			}
			s.Lock()
			for k := i; k < j; k++ {
				if x.Locations[k] == 'H' {
					x.set(k, 'B')
				}
			}
			s.dirty = true
			s.Unlock()
			s.wake()
			return nil
		}
	}
	s.Unlock()
	return nil
}

// Locations returns an isolated snapshot in piece order. No disk reads on UI polls.
func (s *Store) Locations(h string) []byte {
	_, _, locations := s.PieceLayout(h)
	return locations
}

// PieceLayout reads persisted layout metadata without binding a peer engine.
func (s *Store) PieceLayout(h string) (int64, int64, []byte) {
	s.Lock()
	defer s.Unlock()
	if x := s.items[h]; x != nil && !x.Purge {
		return x.Total, x.Unit, append([]byte(nil), x.Locations...)
	}
	return 0, 0, nil
}

func (s *Store) rememberLocked(key string, b []byte) {
	if s.memory[key] != nil || len(b) > 64*MiB {
		return
	}
	for s.memorySize+len(b) > 64*MiB && len(s.fifo) > 0 {
		oldest := s.fifo[0]
		s.fifo = s.fifo[1:]
		s.memorySize -= len(s.memory[oldest])
		delete(s.memory, oldest)
	}
	s.fifo = append(s.fifo, key)
	s.memory[key] = b
	s.memorySize += len(b)
}
