package torr

import (
	"reflect"
	"server/hybrid"
	"testing"
	"time"
)

func TestHDDSlots(t *testing.T) {
	now := time.Now()
	z := hybrid.Stats{BackgroundSettings: hybrid.BackgroundOptions{Enabled: true, Torrents: 3}, HostPaused: true, HDDPermit: true, Online: true, ColdMax: 1024, Items: map[string]hybrid.View{}}
	for i, h := range []string{"older", "slow", "avatar", "transformers", "oldest"} {
		z.Items[h] = hybrid.View{Started: true, Policy: hybrid.Policy{Background: true}, Last: int64([]int{1, 2, 3, 4, 0}[i])}
	}
	first := []string{"transformers", "avatar", "slow"}
	if !reflect.DeepEqual(candidates(z, nil, now), first) {
		t.Fatal("recency")
	}
	var b backgroundBudget
	for i := 0; i < 50; i++ {
		b.update(now.Add(time.Duration(i)*time.Second), 100*hybrid.MiB, 0)
		if b.debt != 0 {
			t.Fatal("unlimited throttled")
		}
	}
	b.update(now, 0, hybrid.MiB)
	b.update(now.Add(time.Second), 3*hybrid.MiB, hybrid.MiB)
	if b.debt != 2*hybrid.MiB {
		t.Fatal("optional pacing")
	}
	b.update(now.Add(time.Second), 0, 0)
	if b.debt != 0 {
		t.Fatal("old debt")
	}
	z.BackgroundSettings.Torrents = 1
	if len(candidates(z, nil, now)) != 1 {
		t.Fatal("slots")
	}
	z.BackgroundSettings.Torrents = 3
	if !reflect.DeepEqual(candidates(z, map[string]time.Time{"slow": now.Add(time.Minute)}, now), []string{"transformers", "avatar", "older"}) {
		t.Fatal("stalled")
	}
	for _, block := range []func(*hybrid.Stats){
		func(z *hybrid.Stats) { z.BackgroundSettings.Enabled = false }, func(z *hybrid.Stats) { z.BackgroundWait = 1 }, func(z *hybrid.Stats) { z.Foreground = true }, func(z *hybrid.Stats) { z.Critical = true },
		func(z *hybrid.Stats) { z.Online = false }, func(z *hybrid.Stats) { z.HDDPermit = false },
		func(z *hybrid.Stats) { z.Cold = z.ColdMax },
	} {
		copy := z
		block(&copy)
		if len(candidates(copy, nil, now)) != 0 {
			t.Fatal("unblocked")
		}
	}
}
