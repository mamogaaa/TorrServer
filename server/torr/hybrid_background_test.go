package torr

import (
	"reflect"
	"server/hybrid"
	"testing"
	"time"
)

func TestHDDSlots(t *testing.T) {
	now := time.Now()
	z := hybrid.Stats{HostPaused: true, HDDPermit: true, Online: true, ColdMax: 1024, Items: map[string]hybrid.View{}}
	for i, h := range []string{"older", "slow", "avatar", "transformers", "oldest"} {
		z.Items[h] = hybrid.View{Started: true, Policy: hybrid.Policy{Background: true}, Last: int64([]int{1, 2, 3, 4, 0}[i])}
	}
	first := []string{"transformers", "avatar", "slow"}
	if !reflect.DeepEqual(candidates(z, false, nil, now), first) {
		t.Fatal("recency")
	}
	var b backgroundBudget
	b.update(now, 0, hybrid.MiB)
	b.update(now.Add(5*time.Second), hybrid.MiB, hybrid.MiB)
	if !b.spare || len(candidates(z, b.spare, nil, now)) != 4 {
		t.Fatal("missing spare")
	}
	b.update(now.Add(10*time.Second), 7*hybrid.MiB, hybrid.MiB)
	if b.spare || b.debt != 2*hybrid.MiB {
		t.Fatal("unbounded admission")
	}
	if !reflect.DeepEqual(candidates(z, false, map[string]time.Time{"slow": now.Add(time.Minute)}, now), []string{"transformers", "avatar", "older"}) {
		t.Fatal("stalled")
	}
	for _, block := range []func(*hybrid.Stats){
		func(z *hybrid.Stats) { z.Foreground = true }, func(z *hybrid.Stats) { z.Critical = true },
		func(z *hybrid.Stats) { z.Online = false }, func(z *hybrid.Stats) { z.HDDPermit = false },
		func(z *hybrid.Stats) { z.Cold = z.ColdMax },
	} {
		copy := z
		block(&copy)
		if len(candidates(copy, true, nil, now)) != 0 {
			t.Fatal("unblocked")
		}
	}
}
