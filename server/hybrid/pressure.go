package hybrid

import (
	"crypto/sha1"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

// PressureStats counts bytes since process start, except for the live queue.
type PressureStats struct {
	PressurePending, PressureBytes, PressureBatches, PressureFallback int64
}

type coldWrite struct {
	hash              string
	item              *Item
	epoch             uint64
	index             int
	data              []byte // immutable while Block.saving, still readable by the player
	done              chan struct{}
	active, committed bool
}

const pressureLimit = 128 * MiB

// Called only by the asynchronous verified block spill. Keep startup and
// tail metadata on SSD, even while the host has suspended background work.
func (s *Store) putVerified(h string, i int, data []byte, digest metainfo.Hash) error {
	return s.spillVerified(h, i, data, digest, false)
}

func (s *Store) spillVerified(h string, i int, data []byte, digest metainfo.Hash, coldOnly bool) error {
	s.Lock()
	x := s.items[h]
	if coldOnly {
		if x == nil || x.Purge || i < 0 || i >= len(x.Locations) || x.size(i) != int64(len(data)) ||
			!s.online || time.Since(s.heartbeat) >= 10*time.Second ||
			(s.hostGuard && s.hostPaused && !s.hddPermit) {
			s.Unlock()
			return errors.New("HDD background unavailable")
		}
	} else if !s.hostGuard || !s.hostPaused || x == nil || x.Purge || i < 0 || i >= len(x.Locations)-1 ||
		x.Locations[i] != 0 || int64(i)*x.Unit < 16*MiB || x.size(i) != int64(len(data)) ||
		len(data) > 32*MiB || (x.readers == 0 && !time.Now().Before(x.playingUntil)) {
		s.Unlock()
		return s.Put(h, i, data)
	}
	epoch := x.epoch
	s.Unlock()
	// Direct writes populate the authenticated read cache without a disk read.
	if sha1.Sum(data) != digest {
		return errors.New("invalid spill digest")
	}
	s.Lock()
	if s.items[h] != x || x.Purge || x.epoch != epoch {
		s.Unlock()
		return errors.New("evicted")
	}
	if x.Locations[i] != 0 {
		s.Unlock()
		return nil
	}
	for _, w := range s.pending {
		if w.item == x && w.epoch == epoch && w.index == i {
			s.Unlock()
			<-w.done
			if w.committed {
				return nil
			}
			return errors.New("concurrent spill not committed")
		}
	}
	n := int64(len(data))
	_, cold := s.usage()
	if s.online && time.Since(s.heartbeat) < 10*time.Second && len(s.pending) < 128 &&
		s.pressure.PressurePending+n <= pressureLimit && cold+s.pressure.PressurePending+n <= s.coldMax {
		w := &coldWrite{hash: h, item: x, epoch: epoch, index: i, data: data, done: make(chan struct{})}
		s.pending = append(s.pending, w)
		s.pressure.PressurePending += n
		s.wake()
		s.Unlock()
		timer := time.NewTimer(3 * time.Second)
		defer timer.Stop()
		select {
		case <-w.done:
		case <-timer.C:
			s.Lock()
			// Never race an in-flight write with its SSD fallback. Only one
			// bounded batch may stay pinned if the NFS mount stops responding.
			if !w.active {
				s.finishLocked(w, false)
			}
			s.Unlock()
			<-w.done
		}
		if w.committed {
			return nil
		}
		s.Lock()
	}
	if coldOnly {
		s.Unlock()
		return errors.New("background piece awaiting HDD")
	}
	s.pressure.PressureFallback += n
	s.Unlock()
	return s.putHot(h, i, data, x, epoch)
}

func (s *Store) finishLocked(w *coldWrite, committed bool) {
	for i, p := range s.pending {
		if p != w {
			continue
		}
		s.pressure.PressurePending -= int64(len(w.data))
		copy(s.pending[i:], s.pending[i+1:])
		s.pending[len(s.pending)-1] = nil
		s.pending = s.pending[:len(s.pending)-1]
		w.committed = committed
		close(w.done)
		return
	}
}

// Called with Store locked by the sole NFS writer. Returns unlocked.
func (s *Store) drainPending(cold int64) error {
	first := s.pending[0]
	x := first.item
	if x.Purge || s.items[first.hash] != x || first.epoch != x.epoch || x.Locations[first.index] != 0 || cold+int64(len(first.data)) > s.coldMax {
		s.finishLocked(first, false)
		s.Unlock()
		s.wake()
		return nil
	}
	var batch []*coldWrite
	var size int64
	for _, w := range s.pending {
		next := size + int64(len(w.data))
		if w.item != x || w.epoch != x.epoch || x.Locations[w.index] != 0 || (next > 32*MiB && w != first) || cold+next > s.coldMax {
			continue
		}
		w.active = true
		batch = append(batch, w)
		size = next
	}
	s.Unlock()
	err := writeBatch(filepath.Join(s.cold, first.hash+".data"), batch, x.Unit)
	s.Lock()
	if err == nil {
		s.pressure.PressureBatches++
	}
	for _, w := range batch {
		ok := err == nil && !x.Purge && s.items[w.hash] == x && x.epoch == w.epoch && x.Locations[w.index] == 0
		if ok {
			x.set(w.index, 'C')
			if len(w.data) <= 32*MiB {
				s.rememberLocked(s.path(w.hash, w.index), w.data)
			}
			s.pressure.PressureBytes += int64(len(w.data))
			s.writes++
			s.dirty = true
		}
		s.finishLocked(w, ok)
	}
	s.Unlock()
	s.wake()
	return err
}

func writeBatch(path string, batch []*coldWrite, unit int64) (err error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() {
		if e := f.Close(); err == nil {
			err = e
		}
	}()
	sort.Slice(batch, func(i, j int) bool { return batch[i].index < batch[j].index })
	for len(batch) > 0 {
		n := 1
		for n < len(batch) && batch[n].index == batch[0].index+n {
			n++
		}
		data := batch[0].data
		if n > 1 {
			data = make([]byte, 0, int64(n)*unit)
			for _, w := range batch[:n] {
				data = append(data, w.data...)
			}
		}
		if _, err = f.WriteAt(data, int64(batch[0].index)*unit); err != nil {
			return err
		}
		batch = batch[n:]
	}
	return f.Sync()
}
