package hybrid

import (
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

// A Block exists once per peer engine piece, not once per HTTP request.
// Writes stay in memory until the engine authenticates the complete piece.
type Block struct {
	sync.RWMutex
	Store    *Store
	Hash     string
	Index    int
	Size     int64
	Digest   metainfo.Hash
	data     []byte
	temp     *os.File
	retired  bool
	coldOnly bool
	verified bool
	saving   bool
	access   atomic.Int64
}

// ReserveCold is called before the engine requests a background piece.
// Keep the tag through cancellation: late or partial peer writes can arrive
// after a reader takes over. Never move those bytes to the local SSD.
func (p *Block) ReserveCold() bool {
	p.Lock()
	defer p.Unlock()
	if p.retired || p.verified || p.saving || p.Size <= 0 || p.Size > pressureLimit {
		return false
	}
	p.coldOnly = true
	return true
}

func (p *Block) WriteAt(b []byte, off int64) (int, error) {
	p.Lock()
	defer p.Unlock()
	if off < 0 || off+int64(len(b)) > p.Size {
		return 0, io.ErrShortWrite
	}
	p.access.Store(time.Now().UnixNano())
	if err := p.restore(); err != nil {
		return 0, err
	}
	if p.data == nil || p.verified {
		p.data = make([]byte, p.Size)
		p.verified = false
	}
	return copy(p.data[off:], b), nil
}
func (p *Block) ReadAt(b []byte, off int64) (int, error) {
	p.access.Store(time.Now().UnixNano())
	p.RLock()
	if p.temp != nil {
		defer p.RUnlock()
		return p.temp.ReadAt(b, off)
	}
	if p.data != nil {
		defer p.RUnlock()
		return section(b, p.data, off)
	}
	p.RUnlock()
	d, e := p.Store.Read(p.Hash, p.Index, p.Digest)
	if e != nil {
		p.Store.Invalidate(p.Hash, p.Index)
		return 0, e
	}
	return section(b, d, off)
}
func section(b, d []byte, off int64) (int, error) {
	if off < 0 || off >= int64(len(d)) {
		return 0, io.EOF
	}
	n := copy(b, d[off:])
	if n < len(b) {
		return n, io.EOF
	}
	return n, nil
}
func (p *Block) Completion() storage.Completion {
	p.RLock()
	defer p.RUnlock()
	return storage.Completion{Ok: true, Complete: p.verified || p.data == nil && p.temp == nil && p.Store.Has(p.Hash, p.Index)}
}
func (p *Block) MarkNotComplete() error {
	p.Lock()
	defer p.Unlock()
	p.discardTemp()
	p.data = nil
	p.verified = false
	p.Store.Invalidate(p.Hash, p.Index)
	return nil
}
func (p *Block) MarkComplete() error {
	p.Lock()
	if p.temp != nil {
		p.verified = true
		p.Unlock()
		go p.Spill()
		return nil
	}
	if p.data == nil || p.verified {
		p.Unlock()
		return nil
	}
	p.verified = true
	p.access.Store(time.Now().UnixNano())
	p.Unlock()
	// MarkComplete runs inside the engine's client lock. No disk I/O here.
	p.Spill()
	return nil
}

// Spill can be retried after backpressure without asking peers for more data.
func (p *Block) Spill() {
	p.Lock()
	if !p.verified || p.saving {
		p.Unlock()
		return
	}
	if p.restore() != nil || p.data == nil {
		p.Unlock()
		return
	}
	p.saving = true
	data := p.data
	coldOnly := p.coldOnly
	p.Unlock()
	go func() {
		e := p.Store.spillVerified(p.Hash, p.Index, data, p.Digest, coldOnly)
		p.Lock()
		defer p.Unlock()
		p.saving = false
		if e == nil && len(p.data) > 0 && &p.data[0] == &data[0] {
			p.data = nil
			p.coldOnly = false
			p.verified = false
		}
	}()
}
func (p *Block) Ram() int64 { p.RLock(); defer p.RUnlock(); return int64(len(p.data)) }
func (p *Block) Forget() bool {
	p.Lock()
	defer p.Unlock()
	if !p.verified || p.saving {
		return false
	}
	p.verified = false
	p.data = nil
	return true
}

func (p *Block) Age() int64 { return p.access.Load() }

// Warm queues verified cold pieces only. Foreground reads share this work
// via singleflight and retain at least two of the four cold I/O lanes.
func (p *Block) Warm() { p.prepare(true) }

// TryUpload runs under the torrent client's mutex. Only return resident
// bytes here. The peer writer retries after asynchronous verification.
func (p *Block) TryUpload(dst []byte, off int64) (int, error, bool) {
	if !p.TryRLock() {
		return 0, nil, false
	}
	if p.verified && p.data != nil {
		n, err := section(dst, p.data, off)
		p.RUnlock()
		return n, err, true
	}
	p.RUnlock()
	b, err := p.prepare(false)
	if err != nil {
		return 0, err, true
	}
	if b == nil {
		return 0, nil, false
	}
	n, err := section(dst, b, off)
	return n, err, true
}

func (p *Block) prepare(warm bool) ([]byte, error) {
	s := p.Store
	key := s.path(p.Hash, p.Index)
	s.Lock()
	defer s.Unlock()
	x := s.items[p.Hash]
	if x == nil || x.Purge || p.Index >= len(x.Locations) || x.Locations[p.Index] == 0 {
		return nil, os.ErrNotExist
	}
	if b := s.memory[key]; b != nil {
		return b, nil
	}
	if warm && x.Locations[p.Index] != 'C' {
		return nil, nil
	}
	if s.warming[key] || len(s.warming) >= 2 || (!warm && s.uploadBusy) {
		return nil, nil
	}
	if !warm {
		s.uploadBusy = true
	}
	s.warming[key] = true
	go func() {
		_, err := s.Read(p.Hash, p.Index, p.Digest)
		s.Lock()
		delete(s.warming, key)
		if !warm {
			s.uploadBusy = false
		}
		s.Unlock()
		if !warm && err == io.ErrUnexpectedEOF {
			s.Invalidate(p.Hash, p.Index)
		}
	}()
	return nil, nil
}
