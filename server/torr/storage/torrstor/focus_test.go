package torrstor

import (
	"context"
	"net/http/httptest"
	"testing"
)

func TestFocusUpgrade(t *testing.T) {
	c, tor := newPlanTestCache(t)
	for _, tc := range []struct {
		intent, hint string
		focused      bool
	}{
		{"playback", "lookup", true}, {"playback", "preview", true},
		{"preview", "lookup", false}, {"seek", "preview", false}, {"playback", "invalid", false},
	} {
		r := c.NewReader(tor.Files()[0])
		req := httptest.NewRequest("GET", "/stream?sid=viewer&focus="+tc.hint, nil)
		req.Header.Set("Range", "bytes=100-")
		r.Hints(req, tc.intent)
		r.TrackHTTP()
		r.SetContext(context.Background())
		if r.Focused() != tc.focused {
			t.Fatal(tc)
		}
		if tc.focused {
			r.HTTPWrite(FocusThreshold-1, false)
			if r.flow.kind != tc.hint || r.ConfirmDelivery(FocusThreshold-1, 512<<10) {
				t.Fatal("promoted early", tc)
			}
			r.HTTPWrite(1, false)
			if r.Focused() || r.flow.kind != "playback" {
				t.Fatal("did not promote", tc)
			}
		} else if r.flow.kind != tc.intent {
			t.Fatal("changed explicit intent")
		}
		c.CloseReader(r)
	}
}
func TestFocusCancel(t *testing.T) {
	c, tor := newPlanTestCache(t)
	ctx, cancel := context.WithCancel(context.Background())
	r := c.NewReader(tor.Files()[0])
	req := httptest.NewRequest("GET", "/stream?sid=viewer&focus=lookup", nil)
	req.Header.Set("Range", "bytes=42-")
	r.Hints(req, "playback")
	r.TrackHTTP()
	r.SetContext(ctx)
	cancel()
	r.HTTPWrite(FocusThreshold, false)
	if !r.Focused() || r.ConfirmDelivery(FocusThreshold, FocusThreshold) {
		t.Fatal("cancelled request promoted")
	}
	c.CloseReader(r)
}
