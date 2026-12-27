package feed

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	feedv1 "github.com/harry2611/clipforge/gen/feed/v1"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/outbox"
)

const (
	defaultPageSize = 20
	maxPageSize     = 50
	viewWindow      = time.Hour // a viewer counts once per clip in this time
)

// Server implements the FeedService gRPC API and handles the events behind it.
type Server struct {
	feedv1.UnimplementedFeedServiceServer
	Index     *Index
	Cache     *Cache
	Publisher outbox.Publisher
	Log       *slog.Logger
}

type lister func(ctx context.Context, cursor string, size int) ([]string, string, error)

func (s *Server) ListTrending(ctx context.Context, r *feedv1.ListTrendingRequest) (*feedv1.ListTrendingResponse, error) {
	items, next, err := s.list(ctx, s.Index.Trending, r.GetPageToken(), r.GetPageSize())
	if err != nil {
		return nil, err
	}
	return &feedv1.ListTrendingResponse{Items: items, NextPageToken: next}, nil
}

func (s *Server) ListRecent(ctx context.Context, r *feedv1.ListRecentRequest) (*feedv1.ListRecentResponse, error) {
	items, next, err := s.list(ctx, s.Index.Recent, r.GetPageToken(), r.GetPageSize())
	if err != nil {
		return nil, err
	}
	return &feedv1.ListRecentResponse{Items: items, NextPageToken: next}, nil
}

func (s *Server) list(ctx context.Context, from lister, cursor string, size int32) ([]*feedv1.FeedItem, string, error) {
	if size <= 0 {
		size = defaultPageSize
	}
	ids, next, err := from(ctx, cursor, int(min(size, maxPageSize)))
	if errors.Is(err, errCursor) {
		return nil, "", status.Error(codes.InvalidArgument, err.Error())
	}
	if err != nil {
		return nil, "", s.fail(ctx, "read ranking", err)
	}
	clips, err := s.Cache.Get(ctx, ids)
	if err != nil {
		return nil, "", s.fail(ctx, "load clips", err)
	}
	views, err := s.Index.Views(ctx, ids)
	if err != nil {
		return nil, "", s.fail(ctx, "read views", err)
	}
	var items []*feedv1.FeedItem
	for _, id := range ids {
		// A snapshot can still hold a clip that was since hidden or deleted.
		if c := clips[id]; c.GetStatus() == clipv1.ClipStatus_CLIP_STATUS_READY && c.GetVisibility() == clipv1.Visibility_VISIBILITY_PUBLIC {
			items = append(items, &feedv1.FeedItem{Clip: c, Views: views[id]})
		}
	}
	return items, next, nil
}

func (s *Server) RecordView(ctx context.Context, r *feedv1.RecordViewRequest) (*feedv1.RecordViewResponse, error) {
	if uuid.Validate(r.GetClipId()) != nil || r.GetViewerKey() == "" || len(r.GetViewerKey()) > 128 {
		return nil, status.Error(codes.InvalidArgument, "clip_id must be a UUID and viewer_key must be set")
	}
	key := "feed:viewed:" + r.GetClipId() + ":" + r.GetViewerKey()
	first, err := s.Index.Redis.SetNX(ctx, key, 1, viewWindow).Result()
	if err != nil {
		return nil, s.fail(ctx, "check viewer", err)
	}
	if !first {
		return &feedv1.RecordViewResponse{}, nil
	}
	id := uuid.New()
	payload, err := proto.Marshal(&eventsv1.ViewRecorded{Id: id.String(), ClipId: r.GetClipId(), ViewedAt: timestamppb.Now()})
	if err == nil {
		err = s.Publisher.Publish(ctx, []outbox.Event{{ID: id, Topic: kafka.TopicViewRecorded, Key: r.GetClipId(), Payload: payload}})
	}
	if err != nil {
		// Forget the viewer, so that a retry can count.
		if derr := s.Index.Redis.Del(context.WithoutCancel(ctx), key).Err(); derr != nil {
			s.Log.WarnContext(ctx, "forget viewer", "error", derr)
		}
		return nil, s.fail(ctx, "publish view", err)
	}
	return &feedv1.RecordViewResponse{}, nil
}

// ApplyClipChanged handles a ClipChanged event.
func (s *Server) ApplyClipChanged(ctx context.Context, payload []byte) error {
	var e eventsv1.ClipChanged
	if err := proto.Unmarshal(payload, &e); err != nil {
		return fmt.Errorf("%w: %w", kafka.ErrPoison, err)
	}
	if uuid.Validate(e.GetClipId()) != nil || (e.GetListed() && e.GetReadyAt() == nil) {
		return fmt.Errorf("%w: invalid change to clip %q", kafka.ErrPoison, e.GetClipId())
	}
	return s.Index.SetListed(ctx, e.GetClipId(), e.GetVersion(), e.GetListed(), e.GetReadyAt().AsTime())
}

// ApplyView handles a ViewRecorded event.
func (s *Server) ApplyView(ctx context.Context, payload []byte) error {
	var e eventsv1.ViewRecorded
	if err := proto.Unmarshal(payload, &e); err != nil {
		return fmt.Errorf("%w: %w", kafka.ErrPoison, err)
	}
	if uuid.Validate(e.GetClipId()) != nil || e.GetId() == "" || e.GetViewedAt() == nil {
		return fmt.Errorf("%w: invalid view of clip %q", kafka.ErrPoison, e.GetClipId())
	}
	return s.Index.AddView(ctx, e.GetId(), e.GetClipId(), e.GetViewedAt().AsTime())
}

func (s *Server) fail(ctx context.Context, op string, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	s.Log.ErrorContext(ctx, op, "error", err)
	// Everything here depends on another system, so trying again may help.
	return status.Error(codes.Unavailable, "feed is temporarily unavailable")
}
