package hybrid

import (
	"io"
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
	verified bool
	saving   bool
	access   atomic.Int64
}

func (p *Block) WriteAt(b []byte, off int64) (int, error) {
	p.Lock()
	defer p.Unlock()
	if off < 0 || off+int64(len(b)) > p.Size {
		return 0, io.ErrShortWrite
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
	return storage.Completion{Ok: true, Complete: p.verified || p.data == nil && p.Store.Has(p.Hash, p.Index)}
}
func (p *Block) MarkNotComplete() error {
	p.Lock()
	defer p.Unlock()
	p.data = nil
	p.verified = false
	p.Store.Invalidate(p.Hash, p.Index)
	return nil
}
func (p *Block) MarkComplete() error {
	p.Lock()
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
	p.saving = true
	data := p.data
	p.Unlock()
	go func() {
		e := p.Store.Put(p.Hash, p.Index, data)
		p.Lock()
		defer p.Unlock()
		p.saving = false
		if e == nil && len(p.data) > 0 && &p.data[0] == &data[0] {
			p.data = nil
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
