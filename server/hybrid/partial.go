package hybrid

import (
	"os"
	"time"
)

// Park keeps dirty bytes paired with the engine's live chunk bitmap. Unlink
// immediately: no unverified file can be mistaken for a piece after restart.
func (p *Block) Park(before time.Time) bool {
	if !p.TryLock() {
		return false
	}
	defer p.Unlock()
	if p.retired || p.coldOnly || p.data == nil || p.verified || p.saving || p.access.Load() >= before.UnixNano() {
		return false
	}
	s := p.Store
	s.Lock()
	hot, _ := s.usage()
	if s.scratch+p.Size > min(512*MiB, s.hotMax/4) || hot+s.reserved+p.Size > s.hotMax {
		s.Unlock()
		return false
	}
	s.scratch += p.Size
	s.reserved += p.Size
	s.Unlock()
	file, err := os.CreateTemp(s.hot, ".partial-*")
	if err == nil {
		if err = os.Remove(file.Name()); err == nil {
			if _, err = file.Write(p.data); err == nil {
				p.temp = file
				p.data = nil
				return true
			}
		}
		file.Close()
	}
	p.releaseScratch()
	return false
}
func (p *Block) releaseScratch() {
	s := p.Store
	s.Lock()
	s.scratch -= p.Size
	s.reserved -= p.Size
	s.Unlock()
}
func (p *Block) discardTemp() {
	if p.temp != nil {
		p.temp.Close()
		p.temp = nil
		p.releaseScratch()
	}
}
func (p *Block) restore() error {
	if p.temp == nil {
		return nil
	}
	data := make([]byte, p.Size)
	if _, err := p.temp.ReadAt(data, 0); err != nil {
		return err
	}
	p.data = data
	p.discardTemp()
	return nil
}
func (p *Block) Retire() {
	p.Lock()
	defer p.Unlock()
	p.retired = true
	p.discardTemp()
}
func (p *Block) Partial() (ram, ssd int64) {
	p.RLock()
	defer p.RUnlock()
	if p.temp != nil {
		return 0, p.Size
	}
	if !p.verified {
		return int64(len(p.data)), 0
	}
	return 0, 0
}

// Only used by ResetIdlePartial, with no pending writes or readers.
func (p *Block) DropIdle() bool {
	if !p.TryLock() {
		return false
	}
	defer p.Unlock()
	if p.verified || p.data == nil || p.saving || time.Since(time.Unix(0, p.Age())) < time.Second {
		return false
	}
	p.data = nil
	return true
}
