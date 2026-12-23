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
	t    *torrent.Torrent
	i    int
	h    string
	size int64
}

func (j job) cancel() { j.t.CancelPieces(j.i, j.i+1) }

// A single admission budget covers all background torrents. CancelPieces
// clears explicit priorities only; the engine's Reader demand takes precedence.
func (bt *BTServer) schedule() {
	hybrid.Default.BeforePurge = func(h string) {
		if hash, ok := hashFromHex(h); ok {
			bt.RemoveTorrent(hash)
		}
	}
	hybrid.Default.Run()
	jobs := map[struct {
		h string
		i int
	}]job{}
	pending := map[string]time.Time{}
	var token int64
	var paused bool
	var next time.Time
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
		if z.Hot >= z.HotMax*3/4*85/100 {
			paused = true
		} else if z.Hot < z.HotMax*3/4*60/100 {
			paused = false
		}
		blocked := z.HostPaused || paused || z.Critical || !z.Online || z.Cold >= z.ColdMax*9/10
		for id, j := range jobs {
			select {
			case <-j.t.Closed():
				delete(jobs, id)
				continue
			default:
			}
			if !z.Items[j.h].Started || blocked || z.Limited && len(jobs) > 1 {
				j.cancel()
				delete(jobs, id)
				continue
			}
			if j.t.PieceState(j.i).Complete {
				j.cancel()
				delete(jobs, id)
			}
		}

		if z.Limited && token > 0 {
			token = 0
		}
		if blocked {
			token = 0
		} else if z.Limited {
			token += 128 * 1024
		} else {
			increment := int64(8 * hybrid.MiB)
			if z.Hot >= z.HotMax*3/4*75/100 {
				increment = hybrid.MiB
				token = 0
			}
			token = min(token+increment, 32*hybrid.MiB)
		}
		active := 0
		for _, h := range z.Queue() {
			v := z.Items[h]
			hash, _ := hashFromHex(h)
			tr := bt.GetTorrent(hash)
			if tr == nil {
				if time.Now().Before(pending[h]) || blocked {
					continue
				}
				pending[h] = time.Now().Add(60 * time.Second)
				go func() { GetTorrent(h) }()
				continue
			}
			tr.AddExpiredTime(90 * time.Second)
			tr.muTorrent.Lock()
			t := tr.Torrent
			tr.muTorrent.Unlock()
			if t == nil || t.Info() == nil {
				continue
			}

			if blocked || v.Cached == v.Total && v.Total > 0 || time.Now().Before(next) {
				continue
			}
			active++
			if active > 3 {
				continue
			}
			maxJobs := 12
			if z.Limited {
				maxJobs = 1
			}
			if len(jobs) >= maxJobs || token <= 0 {
				continue
			}
			for i := 0; i < t.NumPieces() && len(jobs) < maxJobs && token > 0; i++ {
				if t.PieceState(i).Complete {
					continue
				}
				// Don't add background priority to pieces already owned by a reader.
				if t.PieceState(i).Priority != torrent.PiecePriorityNone {
					continue
				}
				size := t.Info().Piece(i).Length()
				t.DownloadPieces(i, i+1)
				jobs[struct {
					h string
					i int
				}{h, i}] = job{t, i, h, size}
				token -= size
				if z.Limited {
					token = 0
					next = time.Now().Add(time.Duration(float64(time.Second) * float64(size) / (512 * 1024)))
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
