package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/harry2611/clipforge/services/api-gateway/internal/live"
)

const (
	keepAlive = 15 * time.Second
	// The token is checked only when a stream opens. Ending streams regularly
	// makes the browser prove itself again.
	maxStream = 10 * time.Minute
)

// events streams changes to the caller's clips as server-sent events. Updates
// can be missed between connections, so clients reload after each "open".
func (a *API) events(w http.ResponseWriter, r *http.Request) {
	updates, cancel, err := a.Live.Subscribe(userID(r))
	if errors.Is(err, live.ErrTooMany) {
		writeError(w, r, http.StatusTooManyRequests, "too_many_streams", err.Error())
		return
	}
	defer cancel()
	openStreams.Inc()
	defer openStreams.Dec()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no") // tells nginx not to hold events back
	rc := http.NewResponseController(w)
	send := func(msg string) bool {
		// A deadline per write, so a dead connection cannot block forever.
		_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		_, err := fmt.Fprint(w, msg)
		return err == nil && rc.Flush() == nil
	}
	if !send("event: open\ndata: {}\n\n") {
		return
	}
	tick := time.NewTicker(keepAlive)
	defer tick.Stop()
	end := time.NewTimer(maxStream)
	defer end.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-a.Closing:
			return
		case <-end.C:
			return
		case <-tick.C:
			if !send(": keep-alive\n\n") {
				return
			}
		case u, ok := <-updates:
			if !ok {
				return
			}
			b, err := json.Marshal(u)
			if err != nil || !send("event: clip\ndata: "+string(b)+"\n\n") {
				return
			}
		}
	}
}
