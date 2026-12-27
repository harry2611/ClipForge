package clip

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/services/clip-service/internal/store"
)

const maxBatch = 100

// change runs update and announces the result in one transaction.
func (s *Server) change(ctx context.Context, update func(*store.Queries) (store.Clip, error)) (store.Clip, error) {
	var c store.Clip
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		if c, err = update(s.q.WithTx(tx)); err != nil {
			return err
		}
		e := &eventsv1.ClipChanged{
			ClipId: c.ID.String(), OwnerId: c.OwnerID.String(), Version: c.Version, Status: protoStatus(c.Status),
			Listed: c.Status == "ready" && c.Visibility == "public" && c.DeletedAt == nil,
		}
		if c.ReadyAt != nil {
			e.ReadyAt = timestamppb.New(*c.ReadyAt)
		}
		return enqueue(ctx, tx, kafka.TopicClipChanged, c.ID, e)
	})
	return c, err
}

func enqueue(ctx context.Context, tx pgx.Tx, topic string, clipID uuid.UUID, m proto.Message) error {
	payload, err := proto.Marshal(m)
	if err != nil {
		return err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return err
	}
	return outbox.Enqueue(ctx, tx, outbox.Event{ID: id, Topic: topic, Key: clipID.String(), Payload: payload})
}

func (s *Server) BatchGetClips(ctx context.Context, r *clipv1.BatchGetClipsRequest) (*clipv1.BatchGetClipsResponse, error) {
	if len(r.GetIds()) > maxBatch {
		return nil, status.Errorf(codes.InvalidArgument, "ask for at most %d clips at a time", maxBatch)
	}
	ids := make([]uuid.UUID, len(r.GetIds()))
	for i, raw := range r.GetIds() {
		var err error
		if ids[i], err = parseID("ids", raw); err != nil {
			return nil, err
		}
	}
	rows, err := s.q.GetClips(ctx, ids)
	if err != nil {
		return nil, s.fail(ctx, "batch get clips", err)
	}
	resp := &clipv1.BatchGetClipsResponse{}
	for _, c := range rows {
		resp.Clips = append(resp.Clips, toProto(c))
	}
	return resp, nil
}
