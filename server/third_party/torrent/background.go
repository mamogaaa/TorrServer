package torrent

// Only claim unowned pieces. Background work must not modify reader
// priorities or cancel retained requests for other pieces on the same peer.
func (t *Torrent) StartBackgroundPiece(i int) bool {
	t.cl.lock()
	defer t.cl.unlock()
	if t.closed.IsSet() || i < 0 || i >= len(t.pieces) || t.pieceComplete(i) || t.piecePriority(i) != PiecePriorityNone || t.pieces[i].priority != PiecePriorityNone {
		return false
	}
	t.downloadPiecesLocked(i, i+1)
	return true
}

func (t *Torrent) StopBackgroundPiece(i int) {
	t.cl.lock()
	defer t.cl.unlock()
	if t.closed.IsSet() || i < 0 || i >= len(t.pieces) || t.pieces[i].priority != PiecePriorityNormal {
		return
	}
	t.pieces[i].priority = PiecePriorityNone
	t.updatePiecePriority(i)
	if t.piecePriority(i) != PiecePriorityNone || t.wantPieceIndex(i) {
		return
	}
	for c := range t.conns {
		for r := range c.requests {
			if int(r.Index) == i {
				c.postCancel(r, false)
			}
		}
	}
}
