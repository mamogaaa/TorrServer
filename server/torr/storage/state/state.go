package state

import (
	"server/torr/state"

	"github.com/anacrolix/torrent"
)

// HTTPStats counts single-range and full media responses for this cache.
type HTTPStats struct {
	HTTPCompleted, HTTPCancelled, HTTPTimeouts uint64
	HTTPWriteErrors, HTTPReadErrors            uint64
	HTTPSentBytes, HTTPDiscardedBytes          int64
}

type CacheState struct {
	PeerCancels torrent.StreamCancelStats
	HTTPStats
	DHTLookups, DHTValues, DHTErrors uint64
	DialIdleCredits                  uint64
	DialQueue                        int
	DialAttempts                     uint64
	DialRotations                    uint64
	DialStarvedRotations             uint64
	DialPreferred                    uint64
	BlockRetries                     uint64
	Revision, Base                   uint64         `json:",omitempty"`
	Removed                          []int          `json:",omitempty"`
	Pending                          map[int]int    `json:",omitempty"`
	Plan                             map[int]Demand `json:",omitempty"`
	Events                           []Event        `json:",omitempty"`
	Strategy                         string         `json:",omitempty"`
	PartialRAM, PartialSSD           int64
	Hybrid                           bool `json:",omitempty"`
	Hash                             string
	Capacity                         int64
	Filled                           int64
	PiecesLength                     int64
	PiecesCount                      int
	Torrent                          *state.TorrentStatus
	Pieces                           map[int]ItemState
	Readers                          []*ReaderState
}

type ItemState struct {
	Id        int
	Length    int64
	Size      int64
	Completed bool
	Priority  int
	Location  string `json:",omitempty"`
	Parked    bool   `json:",omitempty"`
	Checking  bool   `json:",omitempty"`
}

type ReaderState struct {
	ReadBytes                                             int64
	Useful, Repeated                                      int64
	Deficit                                               bool
	ID, Group, Generation                                 uint64
	Intent, Mode                                          string
	Rate, Window, BufferMS, WaitMS, Sent, FirstMS, Offset int64
	Start                                                 int
	End                                                   int
	Reader                                                int
}

type Demand struct {
	Owner                    uint64
	NeedMS, ReadyMS, SlackMS int64
	Priority, Pending        int
}
type Event struct {
	ReadBytes, DiscardedBytes int64
	Offset, Sent, Repeated    int64
	At                        int64
	ID                        uint64
	Piece                     int
	Reason                    string
}
