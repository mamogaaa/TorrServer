package torr

import (
	"errors"
	"log"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/anacrolix/torrent"
	"golang.org/x/time/rate"
	"server/hybrid"
	cacheSt "server/torr/storage/state"
)

func capacity(name string, def int64) int64 {
	n, e := strconv.ParseInt(os.Getenv(name), 10, 64)
	if e != nil || n <= 0 {
		return def
	}
	return n * hybrid.MiB
}
func init() {
	if os.Getenv("TS_HYBRID") != "1" {
		return
	}
	s, e := hybrid.Open(os.Getenv("TS_HOT"), os.Getenv("TS_COLD"), capacity("TS_HOT_MIB", 7<<30), capacity("TS_COLD_MIB", 980<<30))
	if e != nil {
		log.Fatal(e)
	}
	hybrid.Default = s

}
func uploadLimiter(kb int) *rate.Limiter {
	l := rate.Inf
	if kb > 0 {
		l = rate.Limit(kb * 1024)
	}
	return rate.NewLimiter(l, 64*1024)
}
func ConfigureHybrid(h string, p hybrid.Policy) error {
	hash, ok := hashFromHex(h)
	if !ok {
		return errors.New("invalid hash")
	}
	db := GetTorrentDB(hash)
	if db == nil {
		return errors.New("save torrent first")
	}
	return hybrid.Default.Configure(h, p, db.Size)
}

type job struct {
	t        *torrent.Torrent
	size     int64
	left     int64
	progress time.Time
}

// Optional aggregate pacing at piece boundaries. Zero never accrues debt.
type backgroundBudget struct {
	last        time.Time
	debt, limit int64
}

func (b *backgroundBudget) update(now time.Time, received, limit int64) {
	if limit == 0 || b.limit != limit {
		*b = backgroundBudget{last: now, limit: limit}
		return
	}
	b.debt = max(0, b.debt+received-int64(now.Sub(b.last).Seconds()*float64(limit)))
	b.last = now
}

func backgroundBlocked(z hybrid.Stats) bool {
	return !z.BackgroundSettings.Enabled || z.BackgroundWait > 0 || !z.Online || z.HostPaused && !z.HDDPermit || z.Critical || z.Foreground || z.Cold >= z.ColdMax*9/10
}

func candidates(z hybrid.Stats, stalled map[string]time.Time, now time.Time) []string {
	if backgroundBlocked(z) {
		return nil
	}
	n := z.BackgroundSettings.Torrents
	var out []string
	for _, h := range z.Queue() {
		if now.Before(stalled[h]) {
			continue
		}
		out = append(out, h)
		if len(out) == n {
			break
		}
	}
	return out
}

func (bt *BTServer) schedule() {
	hybrid.Default.BeforePurge = func(h string) {
		if hash, ok := hashFromHex(h); ok {
			bt.RemoveTorrent(hash)
		}
	}
	hybrid.Default.Run()
	jobs := map[string]map[int]*job{}
	pending := map[string]time.Time{}
	stalled := map[string]time.Time{}
	since := map[string]time.Time{}
	cursor := map[string]int{}
	var budget backgroundBudget

	var previous *rate.Limiter
	var ceiling rate.Limit
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for range tick.C {
		z := hybrid.Default.Snapshot()
		bt.mu.RLock()
		limit := bt.config.UploadRateLimiter
		bt.mu.RUnlock()
		if previous != limit {
			previous = limit
			ceiling = limit.Limit()
		}
		speed := ceiling
		if z.Limited {
			speed = min(speed, 128*1024)
		}
		if z.Critical {
			speed = min(speed, 64*1024)
		}
		if speed != limit.Limit() {
			limit.SetLimit(speed)
		}
		now := time.Now()
		blocked := backgroundBlocked(z)
		o := z.BackgroundSettings
		timeout := time.Duration(o.StallSeconds) * time.Second
		var received, outstanding int64
		for h, group := range jobs {
			v := z.Items[h]
			for i, j := range group {
				select {
				case <-j.t.Closed():
				default:
					if !blocked && v.Background && v.Started && slices.Contains(v.BackgroundPieces, i) {
						left := j.t.PieceBytesMissing(i)
						if left < j.left {
							received += j.left - left
							j.progress = now
						}
						j.left = left
						if !hybrid.Default.Has(h, i) {
							if now.Sub(j.progress) < timeout {
								outstanding += j.size
								continue
							}
							stalled[h] = now.Add(timeout)
						}
					}
				}
				hybrid.Default.StopBackground(h, i)
				delete(group, i)
				cursor[h] = min(cursor[h], i)
			}
			if len(group) == 0 {
				delete(jobs, h)
			}
		}
		if blocked {
			budget = backgroundBudget{}
			continue
		}
		order := candidates(z, stalled, now)
		for h, group := range jobs {
			if !slices.Contains(order, h) {
				for i, j := range group {
					hybrid.Default.StopBackground(h, i)
					outstanding -= j.size
					cursor[h] = min(cursor[h], i)
				}
				delete(jobs, h)
			}
		}
		budget.update(now, received, int64(o.MiBPerSecond)*hybrid.MiB)
		if budget.debt > 0 || z.PressurePending != 0 {
			continue
		}
		// Fill one layer across recent titles before increasing depth. Bound
		// outstanding bytes even when users choose 16 pieces and large torrents.
		const maxBytes = 128 * hybrid.MiB
		partials := map[string][]int{}
		for depth := 1; depth <= o.Pieces; depth++ {
			for _, h := range order {
				if len(jobs[h]) != depth-1 || now.Before(stalled[h]) {
					continue
				}
				hash, ok := hashFromHex(h)
				if !ok {
					continue
				}
				tr := bt.GetTorrent(hash)
				if tr == nil {
					if !now.Before(pending[h]) {
						pending[h] = now.Add(timeout)
						go func() { GetTorrent(h) }()
					}
					if since[h].IsZero() {
						since[h] = now
					}
					if now.Sub(since[h]) > timeout {
						stalled[h] = now.Add(timeout)
						delete(since, h)
					}
					continue
				}
				tr.muTorrent.Lock()
				t := tr.Torrent
				tr.muTorrent.Unlock()
				if t == nil || t.Info() == nil {
					if since[h].IsZero() {
						since[h] = now
					} else if now.Sub(since[h]) > timeout {
						stalled[h] = now.Add(timeout)
						delete(since, h)
					}
					continue
				}
				delete(since, h)
				bt.mu.RLock()
				storage := bt.storage
				bt.mu.RUnlock()
				if storage == nil {
					break
				}
				cache := storage.GetCache(hash)
				n := t.NumPieces()
				if _, ok := partials[h]; !ok {
					partials[h] = cache.ResumePieces(t)
				}
				resume := partials[h]
				for k := -len(resume); k < n; k++ {
					i := (cursor[h] + k) % n
					if k < 0 {
						i = resume[k+len(resume)]
					}
					if jobs[h][i] != nil {
						continue
					}
					state := t.PieceState(i)
					if state.Complete || state.Checking || state.Priority != torrent.PiecePriorityNone {
						continue
					}
					size := t.Info().Piece(i).Length()
					if outstanding+size > maxBytes {
						break
					}
					left := t.PieceBytesMissing(i)
					if hybrid.Default.StartBackground(h, i, o, func() bool {
						return cache.ReserveCold(t, i) && t.StartBackgroundPiece(i)
					}, func() { t.StopBackgroundPiece(i) }) {
						tr.AddExpiredTime(90 * time.Second)
						if jobs[h] == nil {
							jobs[h] = map[int]*job{}
						}
						jobs[h][i] = &job{t, size, left, now}
						outstanding += size
						if k >= 0 {
							cursor[h] = i
						}
					}
					break
				}
			}
		}
	}

}

// PeekCache never starts a torrent or extends its expiry.
func PeekCache(h string) *cacheSt.CacheState {
	hash, ok := hashFromHex(h)
	if !ok {
		return nil
	}
	if t := bts.GetTorrent(hash); t != nil {
		if st := t.CacheState(); st != nil {
			return st
		}
	}
	if hybrid.Default == nil {
		return nil
	}
	total, unit, locations := hybrid.Default.PieceLayout(hash.HexString())
	if unit <= 0 || len(locations) == 0 {
		return nil
	}
	st := &cacheSt.CacheState{Hybrid: true, Hash: hash.HexString(), PiecesLength: unit, PiecesCount: len(locations), Pieces: map[int]cacheSt.ItemState{}, Readers: []*cacheSt.ReaderState{}}
	for i, v := range locations {
		if v == 0 {
			continue
		}
		size := min(unit, total-int64(i)*unit)
		st.Pieces[i] = cacheSt.ItemState{Id: i, Length: size, Size: size, Completed: true, Location: string(v)}
		st.Filled += size
	}
	return st
}
