package api

import (
	"server/torr/storage/state"
	"testing"
)

func TestCacheDelta(t *testing.T) {
	snap := func(i int, rev uint64) *state.CacheState {
		return cacheDelta(cacheReqJS{Delta: true, Since: rev}, &state.CacheState{Hash: "test", Hybrid: true, Pieces: map[int]state.ItemState{1: {Size: 1}, i: {Size: 2}}})
	}
	a := snap(2, 0)
	b := snap(3, a.Revision)
	if b.Base != 0 && (b.Base != a.Revision || len(b.Pieces) != 1 || len(b.Removed) != 1 || b.Removed[0] != 2) {
		t.Fatal(b)
	}
	if c := snap(4, a.Revision); c.Base != 0 || len(c.Pieces) != 2 {
		t.Fatal("stale revision must resync")
	}
}
