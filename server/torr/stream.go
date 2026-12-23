package torr

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"server/torr/storage/torrstor"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/anacrolix/dms/dlna"
	"github.com/anacrolix/missinggo/v2/httptoo"
	"github.com/anacrolix/torrent"

	mt "server/mimetype"
	sets "server/settings"
	"server/torr/state"
)

// Add atomic counter for concurrent streams
var activeStreams int32
var requestSequence uint64

// Count bytes accepted by the HTTP writer. A metadata response, a rejected
// range and multipart framing must never mark a file as played.
type playbackWriter struct {
	http.ResponseWriter
	ctx                       context.Context
	threshold, sent, expected int64
	eligible, failed          bool
	record                    func(int, bool)
	report                    func(bool)
	confirm                   func(int64, int64) bool
	viewed                    func()
}

func (w *playbackWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *playbackWriter) WriteHeader(code int) {
	w.eligible = (code == http.StatusOK || code == http.StatusPartialContent) && !strings.HasPrefix(strings.ToLower(w.Header().Get("Content-Type")), "multipart/")
	if n, err := strconv.ParseInt(w.Header().Get("Content-Length"), 10, 64); err == nil {
		w.expected = n
	}
	w.ResponseWriter.WriteHeader(code)
}
func (w *playbackWriter) Write(p []byte) (int, error) {
	if w.ctx != nil && w.ctx.Err() != nil {
		return 0, w.ctx.Err()
	}
	n, err := w.ResponseWriter.Write(p)
	if w.eligible {
		if n != len(p) && err == nil {
			err = io.ErrShortWrite
		}
		w.failed = w.failed || err != nil
		if w.record != nil {
			w.record(n, w.failed)
		}
		w.sent += int64(n)
		if !w.failed && w.sent >= w.threshold {
			w.confirmOnce()
		}
	}
	return n, err
}

func (w *playbackWriter) confirmOnce() {
	if w.confirm != nil && (w.ctx == nil || w.ctx.Err() == nil) {
		if w.confirm(w.sent, w.threshold) {
			w.viewed()
		}
		w.confirm = nil
	}
}

func (w *playbackWriter) finish() {
	if !w.eligible {
		return
	}
	// ServeContent doesn't return the error from io.CopyN. Only a
	// complete short response may contribute to an adjacent range.
	complete := !w.failed && (w.ctx == nil || w.ctx.Err() == nil) && (w.expected == 0 || w.sent == w.expected)
	if complete && w.sent > 0 {
		w.confirmOnce()
	}
	if w.report != nil {
		w.report(complete)
	}
}

func (t *Torrent) Stream(fileID int, req *http.Request, resp http.ResponseWriter) error {
	// Increment active streams counter
	streamID := atomic.AddUint64(&requestSequence, 1)
	atomic.AddInt32(&activeStreams, 1)
	defer atomic.AddInt32(&activeStreams, -1)
	// Stream disconnect timeout (same as torrent)
	streamTimeout := sets.BTsets.TorrentDisconnectTimeout

	if !t.GotInfo() {
		http.NotFound(resp, req)
		return errors.New("torrent doesn't have info yet")
	}
	// Get file information
	st := t.Status()
	var stFile *state.TorrentFileStat
	for _, fileStat := range st.FileStats {
		if fileStat.Id == fileID {
			stFile = fileStat
			break
		}
	}
	// The handler has already checked the request, so every failure from here on must
	// still answer it: returning without a write made gin send an empty 200 OK, which
	// players read as a zero-length file.
	if stFile == nil {
		err := fmt.Errorf("file with id %v not found", fileID)
		http.Error(resp, err.Error(), http.StatusNotFound)
		return err
	}
	// Find the actual torrent file
	files := t.Files()
	var file *torrent.File
	for _, tfile := range files {
		if tfile.Path() == stFile.Path {
			file = tfile
			break
		}
	}
	if file == nil {
		err := fmt.Errorf("file with id %v not found", fileID)
		http.Error(resp, err.Error(), http.StatusNotFound)
		return err
	}
	// Check file size limit
	if int64(sets.MaxSize) > 0 && file.Length() > int64(sets.MaxSize) {
		err := fmt.Errorf("file size exceeded max allowed %d bytes", sets.MaxSize)
		log.Printf("File %s size (%d) exceeded max allowed %d bytes", file.DisplayPath(), file.Length(), sets.MaxSize)
		http.Error(resp, err.Error(), http.StatusForbidden)
		return err
	}
	// Create reader with context for timeout
	reader := t.NewReader(file)
	if reader == nil {
		// NewReader returns nil only for a torrent closed after the GotInfo check above
		err := errors.New("cannot create torrent reader")
		http.Error(resp, err.Error(), http.StatusServiceUnavailable)
		return err
	}
	kind := req.URL.Query().Get("intent")
	if kind == "" {
		kind = req.Header.Get("X-Torr-Intent")
	}
	switch kind {
	case "lookup", "playback", "seek", "audio", "subtitle", "preview", "probe", "background":
	default:
		kind = "auto"
	}
	if req.Method == http.MethodHead {
		kind = "probe"
	}
	reader.Hints(req, kind)
	probe := kind != "playback" && kind != "seek" && kind != "auto"
	if kind == "lookup" || kind == "probe" || kind == "preview" {
		ctx, cancel := context.WithTimeout(req.Context(), 45*time.Second)
		defer cancel()
		req = req.WithContext(ctx)
	}
	// Close and account for a completed response before cancelling the
	// handler-owned timeout. Otherwise every preview looks cancelled.
	defer t.CloseReader(reader)
	defer reader.Classify(probe)()
	// A read waiting for data must end when the client goes away (players drop the
	// connection on every seek), otherwise the reader outlives the request
	if req.Method == http.MethodGet {
		reader.TrackHTTP()
	}
	reader.SetContext(req.Context())

	if sets.BTsets.ResponsiveMode {
		reader.SetResponsive()
	}
	// Log connection
	host, port, clerr := net.SplitHostPort(req.RemoteAddr)

	if sets.BTsets.EnableDebug {
		if clerr != nil {
			log.Printf("[Stream:%d] Connect client (Active streams: %d)", streamID, atomic.LoadInt32(&activeStreams))
		} else {
			log.Printf("[Stream:%d] Connect client %s:%s (Active streams: %d)",
				streamID, host, port, atomic.LoadInt32(&activeStreams))
		}
	}

	if req.Method == http.MethodGet {
		w := &playbackWriter{ResponseWriter: resp, ctx: req.Context(), threshold: min(file.Length(), 512<<10), record: reader.HTTPWrite, report: reader.HTTPFinish}
		if reader.Focused() {
			w.threshold = torrstor.FocusThreshold
		}
		if !probe {
			hash := t.Hash().HexString()
			w.confirm = reader.ConfirmDelivery
			w.viewed = func() {
				for _, v := range sets.ListViewed(hash) {
					if v.FileIndex == fileID {
						return
					}
				}
				sets.SetViewed(&sets.Viewed{Hash: hash, FileIndex: fileID})
			}
		}
		resp = w
		defer w.finish()
	}

	// Set response headers
	resp.Header().Set("Connection", "close")
	// Set response header for Kodi
	resp.Header().Set("Server", "TorrServer (Portable SDK for UPnP devices)")
	// Add timeout header if configured
	if streamTimeout > 0 {
		resp.Header().Set("X-Stream-Timeout", fmt.Sprintf("%d", streamTimeout))
	}
	// Add ETag
	etag := hex.EncodeToString(fmt.Appendf(nil, "%s/%s", t.Hash().HexString(), file.Path()))
	resp.Header().Set("ETag", httptoo.EncodeQuotedString(etag))
	// DLNA headers
	resp.Header().Set("transferMode.dlna.org", "Streaming")
	// add MimeType
	mime, err := mt.MimeTypeByPath(file.Path())
	if err == nil && mime.IsMedia() {
		resp.Header().Set("content-type", mime.String())
	}
	// DLNA Seek
	if req.Header.Get("getContentFeatures.dlna.org") != "" {
		resp.Header().Set("contentFeatures.dlna.org", dlna.ContentFeatures{
			SupportRange:    true,
			SupportTimeSeek: true,
		}.String())
	}
	// Add support for range requests
	if req.Header.Get("Range") != "" {
		resp.Header().Set("Accept-Ranges", "bytes")
	}
	// // Create a context with timeout if configured
	// ctx := req.Context()
	// if streamTimeout > 0 {
	// 	var cancel context.CancelFunc
	// 	ctx, cancel = context.WithTimeout(ctx, time.Duration(streamTimeout)*time.Second)
	// 	defer cancel()
	// }
	// // Update request with new context
	// req = req.WithContext(ctx)
	// // Handle client disconnections better
	// wrappedResp := &contextResponseWriter{
	// 	ResponseWriter: resp,
	// 	ctx:            ctx,
	// }
	// http.ServeContent(wrappedResp, req, file.Path(), time.Unix(t.Timestamp, 0), reader)

	if probe || reader.Planned() {
		http.ServeContent(resp, req, file.Path(), time.Unix(t.Timestamp, 0), reader)
	} else {
		http.ServeContent(resp, req, file.Path(), time.Unix(t.Timestamp, 0), newBufferedStreamReader(reader, 1<<20))
	}

	if sets.BTsets.EnableDebug {
		if clerr != nil {
			log.Printf("[Stream:%d] Disconnect client", streamID)
		} else {
			log.Printf("[Stream:%d] Disconnect client %s:%s", streamID, host, port)
		}
	}
	return nil
}

// GetActiveStreams returns number of currently active streams
func GetActiveStreams() int32 {
	return atomic.LoadInt32(&activeStreams)
}
