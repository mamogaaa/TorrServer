package state

import (
	"server/torr/state"
)

type CacheState struct {
	Hybrid       bool `json:",omitempty"`
	Hash         string
	Capacity     int64
	Filled       int64
	PiecesLength int64
	PiecesCount  int
	Torrent      *state.TorrentStatus
	Pieces       map[int]ItemState
	Readers      []*ReaderState
}

type ItemState struct {
	Id        int
	Length    int64
	Size      int64
	Completed bool
	Priority  int
	Location  string `json:",omitempty"`
	Checking  bool   `json:",omitempty"`
}

type ReaderState struct {
	Start  int
	End    int
	Reader int
}
