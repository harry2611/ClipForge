// Package clip implements the ClipService gRPC API.
package clip

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/services/clip-service/internal/store"
)

const (
	minLengthMS     = 5_000
	maxLengthMS     = 60_000
	maxTitleRunes   = 120
	maxKeyBytes     = 128
	defaultPageSize = 20
	maxPageSize     = 100
)

type Server struct {
	clipv1.UnimplementedClipServiceServer
	pool    *pgxpool.Pool
	q       *store.Queries
	uploads uploadv1.UploadServiceClient
	log     *slog.Logger
}

func NewServer(pool *pgxpool.Pool, uploads uploadv1.UploadServiceClient, log *slog.Logger) *Server {
	return &Server{pool: pool, q: store.New(pool), uploads: uploads, log: log}
}

func (s *Server) CreateClip(ctx context.Context, r *clipv1.CreateClipRequest) (*clipv1.CreateClipResponse, error) {
	p, err := createParams(r)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	video, err := s.findVideo(ctx, p)
	if err != nil {
		return nil, err
	}
	var c store.Clip
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		if c, err = s.q.WithTx(tx).InsertClip(ctx, p); err != nil {
			return err // includes "no rows" for a repeated key, which sends no event
		}
		payload, err := proto.Marshal(&eventsv1.ClipRequested{
			ClipId: c.ID.String(), OwnerId: c.OwnerID.String(), SourceKey: video.GetStorageKey(),
			ContentType: video.GetContentType(), StartMs: c.StartMs, EndMs: c.EndMs,
		})
		if err != nil {
			return err
		}
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		return outbox.Enqueue(ctx, tx, outbox.Event{ID: id, Topic: kafka.TopicClipRequested, Key: c.ID.String(), Payload: payload})
	})
	if pg.IsNoRows(err) {
		// The key was already used: replay the original clip, unless this
		// request differs from the one that created it.
		c, err = s.q.GetClipByKey(ctx, store.GetClipByKeyParams{OwnerID: p.OwnerID, IdempotencyKey: p.IdempotencyKey})
		if err == nil && !bytes.Equal(c.RequestHash, p.RequestHash) {
			return nil, status.Error(codes.AlreadyExists, "idempotency key was used with a different request")
		}
	}
	if err != nil {
		return nil, s.fail(ctx, "create clip", err)
	}
	return &clipv1.CreateClipResponse{Clip: toProto(c)}, nil
}

func (s *Server) GetClip(ctx context.Context, r *clipv1.GetClipRequest) (*clipv1.GetClipResponse, error) {
	id, err := parseID("id", r.GetId())
	if err != nil {
		return nil, err
	}
	c, err := s.q.GetClip(ctx, id)
	if err != nil {
		return nil, s.fail(ctx, "get clip", err)
	}
	if c.Status != "ready" && c.OwnerID.String() != r.GetViewerId() {
		return nil, errNotFound
	}
	return &clipv1.GetClipResponse{Clip: toProto(c)}, nil
}

func (s *Server) ListClips(ctx context.Context, r *clipv1.ListClipsRequest) (*clipv1.ListClipsResponse, error) {
	owner, err := parseID("owner_id", r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	before, beforeID, err := decodeCursor(r.GetPageToken())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid page token")
	}
	size := r.GetPageSize()
	if size <= 0 {
		size = defaultPageSize
	}
	size = min(size, maxPageSize)

	// One extra row tells us whether another page exists.
	rows, err := s.q.ListClips(ctx, store.ListClipsParams{
		OwnerID: owner, BeforeTime: before, BeforeID: beforeID, MaxRows: size + 1,
	})
	if err != nil {
		return nil, s.fail(ctx, "list clips", err)
	}
	resp := &clipv1.ListClipsResponse{}
	if len(rows) > int(size) {
		rows = rows[:size]
		last := rows[size-1]
		resp.NextPageToken = encodeCursor(last.CreatedAt, last.ID)
	}
	for _, c := range rows {
		resp.Clips = append(resp.Clips, toProto(c))
	}
	return resp, nil
}

func (s *Server) UpdateClip(ctx context.Context, r *clipv1.UpdateClipRequest) (*clipv1.UpdateClipResponse, error) {
	id, err := parseID("id", r.GetId())
	if err != nil {
		return nil, err
	}
	owner, err := parseID("owner_id", r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	p := store.UpdateClipParams{ID: id, OwnerID: owner}
	if r.Title != nil {
		t, err := cleanTitle(r.GetTitle())
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		p.Title = &t
	}
	if r.Visibility != nil {
		v, ok := visibilities[r.GetVisibility()]
		if !ok {
			return nil, status.Error(codes.InvalidArgument, errVisibility.Error())
		}
		p.Visibility = &v
	}
	// Someone else's clip is reported as missing, so IDs cannot be probed.
	c, err := s.q.UpdateClip(ctx, p)
	if err != nil {
		return nil, s.fail(ctx, "update clip", err)
	}
	return &clipv1.UpdateClipResponse{Clip: toProto(c)}, nil
}

func (s *Server) DeleteClip(ctx context.Context, r *clipv1.DeleteClipRequest) (*clipv1.DeleteClipResponse, error) {
	id, err := parseID("id", r.GetId())
	if err != nil {
		return nil, err
	}
	owner, err := parseID("owner_id", r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	n, err := s.q.DeleteClip(ctx, store.DeleteClipParams{ID: id, OwnerID: owner})
	if err != nil {
		return nil, s.fail(ctx, "delete clip", err)
	}
	if n == 0 {
		return nil, errNotFound
	}
	return &clipv1.DeleteClipResponse{}, nil
}

// findVideo returns the video if the owner has finished uploading it.
func (s *Server) findVideo(ctx context.Context, p store.InsertClipParams) (*uploadv1.Upload, error) {
	r, err := s.uploads.GetUpload(ctx, &uploadv1.GetUploadRequest{Id: p.VideoID.String(), OwnerId: p.OwnerID.String()})
	switch status.Code(err) {
	case codes.OK:
	case codes.NotFound:
		return nil, status.Error(codes.InvalidArgument, "video not found")
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		s.log.WarnContext(ctx, "check video", "error", err)
		return nil, status.Error(status.Code(err), "upload-service did not answer")
	default:
		return nil, s.fail(ctx, "check video", err)
	}
	if r.GetUpload().GetStatus() != uploadv1.UploadStatus_UPLOAD_STATUS_COMPLETED {
		return nil, status.Error(codes.FailedPrecondition, "video has not finished uploading")
	}
	return r.GetUpload(), nil
}

var (
	errNotFound   = status.Error(codes.NotFound, "clip not found")
	errVisibility = errors.New("visibility must be public or unlisted")
)

// fail logs unexpected errors and hides their details from callers.
func (s *Server) fail(ctx context.Context, op string, err error) error {
	switch {
	case pg.IsNoRows(err):
		return errNotFound
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	}
	s.log.ErrorContext(ctx, op, "error", err)
	return status.Error(codes.Internal, "internal error")
}

func createParams(r *clipv1.CreateClipRequest) (store.InsertClipParams, error) {
	var p store.InsertClipParams
	var err error
	if p.OwnerID, err = uuid.Parse(r.GetOwnerId()); err != nil {
		return p, errors.New("owner_id must be a UUID")
	}
	if p.VideoID, err = uuid.Parse(r.GetVideoId()); err != nil {
		return p, errors.New("video_id must be a UUID")
	}
	if p.Title, err = cleanTitle(r.GetTitle()); err != nil {
		return p, err
	}
	p.StartMs, p.EndMs = r.GetStartMs(), r.GetEndMs()
	if err := validateRange(p.StartMs, p.EndMs); err != nil {
		return p, err
	}
	var ok bool
	if p.Visibility, ok = visibilities[r.GetVisibility()]; !ok {
		return p, errVisibility
	}
	if k := r.GetIdempotencyKey(); k != "" {
		if len(k) > maxKeyBytes {
			return p, fmt.Errorf("idempotency key must be at most %d bytes", maxKeyBytes)
		}
		p.IdempotencyKey = &k
	}
	if p.ID, err = uuid.NewV7(); err != nil {
		return p, err
	}
	b, err := json.Marshal([]any{p.VideoID, p.Title, p.StartMs, p.EndMs, p.Visibility})
	if err != nil {
		return p, err
	}
	h := sha256.Sum256(b)
	p.RequestHash = h[:]
	return p, nil
}

func validateRange(start, end int64) error {
	if start < 0 || end <= start {
		return errors.New("start_ms must be at least 0 and before end_ms")
	}
	if n := end - start; n < minLengthMS || n > maxLengthMS {
		return fmt.Errorf("clip must be between %d and %d seconds long", minLengthMS/1000, maxLengthMS/1000)
	}
	return nil
}

func cleanTitle(s string) (string, error) {
	s = strings.TrimSpace(s)
	if n := utf8.RuneCountInString(s); n < 1 || n > maxTitleRunes {
		return "", fmt.Errorf("title must be 1 to %d characters", maxTitleRunes)
	}
	return s, nil
}

func parseID(field, s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return id, status.Errorf(codes.InvalidArgument, "%s must be a UUID", field)
	}
	return id, nil
}

// A cursor is the (created_at, id) of the last row seen. Unlike OFFSET it
// stays correct when rows are inserted, and costs the same on every page.
func encodeCursor(t time.Time, id uuid.UUID) string {
	return base64.RawURLEncoding.EncodeToString(fmt.Appendf(nil, "%d|%s", t.UnixMicro(), id))
}

func decodeCursor(s string) (time.Time, uuid.UUID, error) {
	if s == "" {
		return time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC), uuid.Max, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	ts, rawID, _ := strings.Cut(string(b), "|")
	us, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	t := time.UnixMicro(us).UTC()
	if t.Year() < 1970 || t.Year() > 9999 {
		return time.Time{}, uuid.Nil, errors.New("time out of range")
	}
	id, err := uuid.Parse(rawID)
	return t, id, err
}

var visibilities = map[clipv1.Visibility]string{
	clipv1.Visibility_VISIBILITY_PUBLIC:   "public",
	clipv1.Visibility_VISIBILITY_UNLISTED: "unlisted",
}

func toProto(c store.Clip) *clipv1.Clip {
	return &clipv1.Clip{
		Id: c.ID.String(), OwnerId: c.OwnerID.String(), VideoId: c.VideoID.String(),
		Title: c.Title, StartMs: c.StartMs, EndMs: c.EndMs,
		Status:     clipv1.ClipStatus(clipv1.ClipStatus_value["CLIP_STATUS_"+strings.ToUpper(c.Status)]),
		Visibility: clipv1.Visibility(clipv1.Visibility_value["VISIBILITY_"+strings.ToUpper(c.Visibility)]),
		CreatedAt:  timestamppb.New(c.CreatedAt), UpdatedAt: timestamppb.New(c.UpdatedAt),
		OutputPrefix: c.OutputPrefix, FailureReason: c.FailureReason,
	}
}
