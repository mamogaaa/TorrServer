package api

import (
	"server/torr/storage/state"
	"sync"
)

// Opt-in diffs for live maps. Keep only the last snapshot for a small number
// of torrents. A stale token (including multiple tabs) gets a full resync.
var maps struct {
	sync.Mutex
	seq    uint64
	byHash map[string]snapshot
}

type snapshot struct {
	token  uint64
	pieces map[int]state.ItemState
}

func cacheDelta(req cacheReqJS, s *state.CacheState) *state.CacheState {
	if !s.Hybrid || !req.Delta || len(s.Pieces) > 100000 {
		return s
	}
	maps.Lock()
	defer maps.Unlock()
	if maps.byHash == nil {
		maps.byHash = map[string]snapshot{}
	}
	old := maps.byHash[s.Hash]
	if old.token == 0 && len(maps.byHash) >= 6 {
		for k := range maps.byHash {
			delete(maps.byHash, k)
			break
		}
	}
	maps.seq++
	maps.byHash[s.Hash] = snapshot{maps.seq, s.Pieces}
	s.Revision = maps.seq
	if req.Since == 0 || req.Since != old.token || maps.seq%30 == 0 {
		return s
	}
	s.Base = req.Since
	changed := map[int]state.ItemState{}
	for i, p := range s.Pieces {
		if v, ok := old.pieces[i]; !ok || v != p {
			changed[i] = p
		}
	}
	for i := range old.pieces {
		if _, ok := s.Pieces[i]; !ok {
			s.Removed = append(s.Removed, i)
		}
	}
	s.Pieces = changed
	return s
}
