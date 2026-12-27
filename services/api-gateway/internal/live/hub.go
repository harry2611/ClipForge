// Package live fans clip updates out to connected browsers.
package live

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	"github.com/harry2611/clipforge/pkg/kafka"
)

const (
	maxPerUser = 10
	buffer     = 16
)

// ErrTooMany means a user has too many streams open.
var ErrTooMany = errors.New("too many open streams")

type Update struct {
	ClipID  string `json:"clip_id"`
	Status  string `json:"status"`
	Version int64  `json:"version"`
}

// Hub passes updates to the streams of each clip's owner. Every gateway replica
// reads all events and drops those for users connected elsewhere, so replicas
// need not know about each other.
type Hub struct {
	mu   sync.Mutex
	subs map[string]map[chan Update]struct{}
}

func NewHub() *Hub { return &Hub{subs: map[string]map[chan Update]struct{}{}} }

// Subscribe returns a stream of updates for owner. The channel is closed if the
// reader falls behind; the browser then reconnects and reloads. Call cancel when
// done.
func (h *Hub) Subscribe(owner string) (updates <-chan Update, cancel func(), err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.subs[owner]) >= maxPerUser {
		return nil, nil, ErrTooMany
	}
	if h.subs[owner] == nil {
		h.subs[owner] = map[chan Update]struct{}{}
	}
	ch := make(chan Update, buffer)
	h.subs[owner][ch] = struct{}{}
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.drop(owner, ch)
	}, nil
}

func (h *Hub) publish(owner string, u Update) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs[owner] {
		select {
		case ch <- u:
		default: // never let one slow browser hold up the rest
			h.drop(owner, ch)
		}
	}
}

// drop closes ch once. The caller holds mu.
func (h *Hub) drop(owner string, ch chan Update) {
	if _, ok := h.subs[owner][ch]; !ok {
		return
	}
	delete(h.subs[owner], ch)
	close(ch)
	if len(h.subs[owner]) == 0 {
		delete(h.subs, owner)
	}
}

// Apply handles a ClipChanged event.
func (h *Hub) Apply(_ context.Context, payload []byte) error {
	var e eventsv1.ClipChanged
	if err := proto.Unmarshal(payload, &e); err != nil {
		return fmt.Errorf("%w: %w", kafka.ErrPoison, err)
	}
	status := strings.ToLower(strings.TrimPrefix(e.GetStatus().String(), "CLIP_STATUS_"))
	if e.GetStatus() == clipv1.ClipStatus_CLIP_STATUS_UNSPECIFIED {
		return nil // written before events carried a status
	}
	h.publish(e.GetOwnerId(), Update{ClipID: e.GetClipId(), Status: status, Version: e.GetVersion()})
	return nil
}
