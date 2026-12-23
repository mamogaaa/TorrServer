package torr

import (
	"errors"
	"log"
	"os"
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
	i        int
	left     int64
	progress time.Time
}

// A shared budget measures data that arrived, not the size of requests.
// No idle credit. At most one outstanding piece per selected torrent.
type backgroundBudget struct {
	last, window time.Time
	bytes, debt  int64
	spare        bool
}

func (b *backgroundBudget) update(now time.Time, received, rate int64) {
	if b.last.IsZero() {
		b.last = now
		b.window = now
	}
	b.debt = max(0, b.debt+received-int64(now.Sub(b.last).Seconds()*float64(rate)))
	b.last = now
	b.bytes += received
	if elapsed := now.Sub(b.window); elapsed >= 5*time.Second {
		b.spare = float64(b.bytes) < elapsed.Seconds()*float64(rate)*0.8
		b.window = now
		b.bytes = 0
	}
}

func backgroundBlocked(z hybrid.Stats) bool {
	return !z.Online || z.HostPaused && !z.HDDPermit || z.Critical || z.Foreground || z.Cold >= z.ColdMax*9/10
}

// Recent titles share the same priority. Only open a fourth slot when
// the previous five seconds used less than 80% of the shared budget.
func candidates(z hybrid.Stats, spare bool, stalled map[string]time.Time, now time.Time) []string {
	if backgroundBlocked(z) {
		return nil
	}
	n := hybrid.RecentBackground
	if spare {
		n++
	}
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
	jobs := map[string]*job{}
	pending := map[string]time.Time{}
	stalled := map[string]time.Time{}
	since := map[string]time.Time{}
	cursor := map[string]int{}
	var budget backgroundBudget
	bgLimit := capacity("TS_BACKGROUND_MIB", hybrid.MiB)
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
		var received int64
		for h, j := range jobs {
			v := z.Items[h]
			select {
			case <-j.t.Closed():
			default:
				if !blocked && v.BackgroundActive && v.Background && v.Started {
					left := j.t.PieceBytesMissing(j.i)
					if left < j.left {
						received += j.left - left
						j.progress = now
					}
					j.left = left
					if !hybrid.Default.Has(h, j.i) {
						if now.Sub(j.progress) < 60*time.Second {
							continue
						}
						stalled[h] = now.Add(time.Minute)
					}
				}
			}
			hybrid.Default.StopBackground(h)
			delete(jobs, h)
		}
		if blocked {
			budget = backgroundBudget{}
			continue
		}
		speedLimit := bgLimit
		if z.Limited {
			speedLimit = 256 * 1024
		}
		budget.update(now, received, speedLimit)
		if budget.debt > 0 || z.PressurePending != 0 {
			continue
		}
		for _, h := range candidates(z, budget.spare, stalled, now) {
			if jobs[h] != nil || len(jobs) >= hybrid.RecentBackground+1 {
				continue
			}
			hash, ok := hashFromHex(h)
			if !ok {
				continue
			}
			tr := bt.GetTorrent(hash)
			if tr == nil {
				if !now.Before(pending[h]) {
					pending[h] = now.Add(time.Minute)
					go func() { GetTorrent(h) }()
				}
				if since[h].IsZero() {
					since[h] = now
				}
				if now.Sub(since[h]) > 60*time.Second {
					stalled[h] = now.Add(time.Minute)
					delete(since, h)
				}
				continue
			}
			tr.muTorrent.Lock()
			t := tr.Torrent
			tr.muTorrent.Unlock()
			if t == nil || t.Info() == nil {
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
			for k := 0; k < n; k++ {
				i := (cursor[h] + k) % n
				state := t.PieceState(i)
				if state.Complete || state.Priority != torrent.PiecePriorityNone {
					continue
				}
				left := t.PieceBytesMissing(i)
				if hybrid.Default.StartBackground(h, func() bool {
					return cache.ReserveCold(t, i) && t.StartBackgroundPiece(i)
				}, func() { t.StopBackgroundPiece(i) }) {
					tr.AddExpiredTime(90 * time.Second)
					jobs[h] = &job{t, i, left, now}
					cursor[h] = i
				}
				break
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
