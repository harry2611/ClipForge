package clip

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/services/clip-service/internal/store"
)

var statuses = map[clipv1.ClipStatus]string{
	clipv1.ClipStatus_CLIP_STATUS_PROCESSING: "processing",
	clipv1.ClipStatus_CLIP_STATUS_READY:      "ready",
	clipv1.ClipStatus_CLIP_STATUS_FAILED:     "failed",
}

// ApplyStatus handles a ClipStatusChanged event. The version check makes
// repeated and out-of-order events harmless.
func (s *Server) ApplyStatus(ctx context.Context, payload []byte) error {
	var e eventsv1.ClipStatusChanged
	if err := proto.Unmarshal(payload, &e); err != nil {
		return fmt.Errorf("%w: %w", kafka.ErrPoison, err)
	}
	id, err := uuid.Parse(e.GetClipId())
	name, ok := statuses[e.GetStatus()]
	if err != nil || !ok {
		return fmt.Errorf("%w: clip %q, status %v", kafka.ErrPoison, e.GetClipId(), e.GetStatus())
	}
	_, err = s.change(ctx, func(q *store.Queries) (store.Clip, error) {
		return q.ApplyStatus(ctx, store.ApplyStatusParams{
			ID: id, Status: name, Version: e.GetVersion(), OutputPrefix: e.GetOutputPrefix(), FailureReason: e.GetFailureReason(),
		})
	})
	applied := err == nil
	if err != nil && !pg.IsNoRows(err) {
		return fmt.Errorf("apply status: %w", err)
	}
	s.log.InfoContext(ctx, "clip status", "clip_id", id, "status", name, "version", e.GetVersion(), "applied", applied)
	return nil
}
