// Package upload implements the UploadService gRPC API.
package upload

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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

	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/services/upload-service/internal/blob"
	"github.com/harry2611/clipforge/services/upload-service/internal/store"
)

const (
	maxSize = 2 << 30
	// Small enough that a dropped connection costs little, and above S3's
	// 5 MiB minimum. The largest upload has 256 parts.
	partSize       = 8 << 20
	maxPresign     = 32
	presignTTL     = 15 * time.Minute
	sourceTTL      = 2 * time.Hour // long enough for an editing session
	uploadLifetime = 24 * time.Hour
	cleanupBatch   = 100
)

var contentTypes = map[string]bool{
	"video/mp4": true, "video/quicktime": true, "video/webm": true, "video/x-matroska": true,
}

// EnqueueFunc stores an event in tx; in production it is outbox.Enqueue.
type EnqueueFunc func(ctx context.Context, tx pgx.Tx, e outbox.Event) error

type Server struct {
	uploadv1.UnimplementedUploadServiceServer
	pool    *pgxpool.Pool
	q       *store.Queries
	blobs   *blob.Store
	enqueue EnqueueFunc
	log     *slog.Logger
}

func NewServer(pool *pgxpool.Pool, blobs *blob.Store, enqueue EnqueueFunc, log *slog.Logger) *Server {
	return &Server{pool: pool, q: store.New(pool), blobs: blobs, enqueue: enqueue, log: log}
}

func (s *Server) CreateUpload(ctx context.Context, r *uploadv1.CreateUploadRequest) (*uploadv1.CreateUploadResponse, error) {
	owner, err := parseID("owner_id", r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(r.GetFilename())
	switch {
	case !utf8.ValidString(name) || name == "" || utf8.RuneCountInString(name) > 255:
		return nil, status.Error(codes.InvalidArgument, "filename must be 1 to 255 characters")
	case !contentTypes[r.GetContentType()]:
		return nil, status.Error(codes.InvalidArgument, "content_type must be an MP4, MOV, WebM or MKV video type")
	case r.GetSizeBytes() < 1 || r.GetSizeBytes() > maxSize:
		return nil, status.Error(codes.InvalidArgument, "size_bytes must be between 1 byte and 2 GiB")
	}
	id, err := uuid.NewV7()
	if err != nil {
		return nil, s.fail(ctx, "new id", err)
	}
	// The key never contains user input.
	key := fmt.Sprintf("sources/%s", id)
	multipart, err := s.blobs.CreateMultipart(ctx, key, r.GetContentType())
	if err != nil {
		return nil, s.fail(ctx, "create multipart", err)
	}
	u, err := s.q.InsertUpload(ctx, store.InsertUploadParams{
		ID: id, OwnerID: owner, Filename: name, ContentType: r.GetContentType(), SizeBytes: r.GetSizeBytes(),
		PartSize: partSize, StorageKey: key, MultipartID: multipart, ExpiresAt: time.Now().Add(uploadLifetime),
	})
	if err != nil {
		// The empty multipart upload is left behind. It holds no data, and
		// the bucket's lifecycle rule removes it.
		return nil, s.fail(ctx, "insert upload", err)
	}
	return &uploadv1.CreateUploadResponse{Upload: toProto(u)}, nil
}

func (s *Server) GetUpload(ctx context.Context, r *uploadv1.GetUploadRequest) (*uploadv1.GetUploadResponse, error) {
	u, err := s.load(ctx, r.GetId(), r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	out := toProto(u)
	if u.Status == "uploading" {
		// Storage is the source of truth for parts, so a client that lost
		// track, or never heard back, still resumes correctly.
		parts, err := s.blobs.Parts(ctx, u.StorageKey, u.MultipartID)
		if err != nil && !errors.Is(err, blob.ErrNoMultipart) {
			return nil, s.fail(ctx, "list parts", err)
		}
		for _, p := range parts {
			out.UploadedParts = append(out.UploadedParts, p.Number)
		}
	}
	return &uploadv1.GetUploadResponse{Upload: out}, nil
}

func (s *Server) PresignParts(ctx context.Context, r *uploadv1.PresignPartsRequest) (*uploadv1.PresignPartsResponse, error) {
	u, err := s.load(ctx, r.GetId(), r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	if u.Status != "uploading" {
		return nil, notUploading(u)
	}
	if n := len(r.GetPartNumbers()); n < 1 || n > maxPresign {
		return nil, status.Errorf(codes.InvalidArgument, "ask for 1 to %d parts at a time", maxPresign)
	}
	resp := &uploadv1.PresignPartsResponse{}
	for _, n := range r.GetPartNumbers() {
		size := partLength(u.SizeBytes, u.PartSize, n)
		if size == 0 {
			return nil, status.Errorf(codes.InvalidArgument, "part_numbers must be between 1 and %d", partCount(u.SizeBytes, u.PartSize))
		}
		url, err := s.blobs.PresignPart(ctx, u.StorageKey, u.MultipartID, n, size, presignTTL)
		if err != nil {
			return nil, s.fail(ctx, "presign part", err)
		}
		resp.Parts = append(resp.Parts, &uploadv1.PresignedPart{PartNumber: n, Url: url, SizeBytes: size})
	}
	return resp, nil
}

func (s *Server) PresignSource(ctx context.Context, r *uploadv1.PresignSourceRequest) (*uploadv1.PresignSourceResponse, error) {
	u, err := s.load(ctx, r.GetId(), r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	if u.Status != "completed" {
		return nil, status.Error(codes.FailedPrecondition, "upload has not finished")
	}
	url, err := s.blobs.PresignGet(ctx, u.StorageKey, sourceTTL)
	if err != nil {
		return nil, s.fail(ctx, "presign source", err)
	}
	return &uploadv1.PresignSourceResponse{Url: url}, nil
}

// CompleteUpload spans storage and Postgres, which share no transaction. Each
// step can be repeated, so a retry after a crash at any point finishes the job.
func (s *Server) CompleteUpload(ctx context.Context, r *uploadv1.CompleteUploadRequest) (*uploadv1.CompleteUploadResponse, error) {
	u, err := s.load(ctx, r.GetId(), r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	switch u.Status {
	case "completed":
		return &uploadv1.CompleteUploadResponse{Upload: toProto(u)}, nil
	case "aborted":
		return nil, notUploading(u)
	}
	if err := s.assemble(ctx, u); err != nil {
		return nil, err
	}

	var done store.Upload
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		// Only one caller can make this transition, so only one event exists.
		if done, err = s.q.WithTx(tx).MarkCompleted(ctx, u.ID); err != nil {
			return err
		}
		payload, err := proto.Marshal(&eventsv1.UploadCompleted{
			UploadId: done.ID.String(), OwnerId: done.OwnerID.String(), StorageKey: done.StorageKey,
			ContentType: done.ContentType, SizeBytes: done.SizeBytes, CompletedAt: timestamppb.New(*done.CompletedAt),
		})
		if err != nil {
			return err
		}
		id, err := uuid.NewV7()
		if err != nil {
			return err
		}
		return s.enqueue(ctx, tx, outbox.Event{ID: id, Topic: kafka.TopicUploadCompleted, Key: done.ID.String(), Payload: payload})
	})
	if pg.IsNoRows(err) {
		// Another request completed or aborted it first.
		if done, err = s.load(ctx, r.GetId(), r.GetOwnerId()); err != nil {
			return nil, err
		}
		if done.Status != "completed" {
			return nil, notUploading(done)
		}
	}
	if err != nil {
		return nil, s.fail(ctx, "complete upload", err)
	}
	return &uploadv1.CompleteUploadResponse{Upload: toProto(done)}, nil
}

// assemble joins the parts into one object, unless that already happened.
func (s *Server) assemble(ctx context.Context, u store.Upload) error {
	parts, err := s.blobs.Parts(ctx, u.StorageKey, u.MultipartID)
	if err == nil {
		var total int64
		for _, p := range parts {
			total += p.Size
		}
		if want := partCount(u.SizeBytes, u.PartSize); len(parts) != int(want) || total != u.SizeBytes {
			return status.Errorf(codes.FailedPrecondition, "upload is incomplete: %d of %d parts stored", len(parts), want)
		}
		err = s.blobs.CompleteMultipart(ctx, u.StorageKey, u.MultipartID, parts)
	}
	if errors.Is(err, blob.ErrNoMultipart) {
		size, ok, err := s.blobs.Size(ctx, u.StorageKey)
		if err != nil {
			return s.fail(ctx, "check object", err)
		}
		if ok && size == u.SizeBytes {
			return nil
		}
		return status.Error(codes.FailedPrecondition, "upload no longer exists in storage; start again")
	}
	if err != nil {
		return s.fail(ctx, "assemble upload", err)
	}
	return nil
}

func (s *Server) AbortUpload(ctx context.Context, r *uploadv1.AbortUploadRequest) (*uploadv1.AbortUploadResponse, error) {
	u, err := s.load(ctx, r.GetId(), r.GetOwnerId())
	if err != nil {
		return nil, err
	}
	aborted, err := s.q.MarkAborted(ctx, store.MarkAbortedParams{ID: u.ID, OwnerID: u.OwnerID})
	if pg.IsNoRows(err) {
		if u, err = s.load(ctx, r.GetId(), r.GetOwnerId()); err != nil {
			return nil, err
		}
		if u.Status == "completed" {
			return nil, notUploading(u)
		}
		return &uploadv1.AbortUploadResponse{}, nil
	}
	if err != nil {
		return nil, s.fail(ctx, "abort upload", err)
	}
	if err := s.clean(ctx, aborted); err != nil {
		s.log.WarnContext(ctx, "cleanup deferred to the janitor", "upload_id", aborted.ID, "error", err)
	}
	return &uploadv1.AbortUploadResponse{}, nil
}

// RunJanitor periodically expires abandoned uploads and removes their data.
func (s *Server) RunJanitor(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if err := s.sweep(ctx); err != nil && ctx.Err() == nil {
			s.log.ErrorContext(ctx, "janitor", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// sweep changes the status before touching storage, so it can never delete an
// upload that is completing. Repeating it, or running it twice at once, is safe.
func (s *Server) sweep(ctx context.Context) error {
	n, err := s.q.ExpireUploads(ctx)
	if err != nil {
		return fmt.Errorf("expire: %w", err)
	}
	if n > 0 {
		s.log.InfoContext(ctx, "expired uploads", "count", n)
	}
	rows, err := s.q.ListUncleaned(ctx, cleanupBatch)
	if err != nil {
		return fmt.Errorf("list uncleaned: %w", err)
	}
	var errs []error
	for _, u := range rows {
		if err := s.clean(ctx, u); err != nil {
			errs = append(errs, fmt.Errorf("upload %s: %w", u.ID, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Server) clean(ctx context.Context, u store.Upload) error {
	if err := s.blobs.Remove(ctx, u.StorageKey, u.MultipartID); err != nil {
		return err
	}
	return s.q.MarkCleaned(ctx, u.ID)
}

func (s *Server) load(ctx context.Context, rawID, rawOwner string) (store.Upload, error) {
	id, err := parseID("id", rawID)
	if err != nil {
		return store.Upload{}, err
	}
	owner, err := parseID("owner_id", rawOwner)
	if err != nil {
		return store.Upload{}, err
	}
	u, err := s.q.GetUpload(ctx, store.GetUploadParams{ID: id, OwnerID: owner})
	if pg.IsNoRows(err) {
		return u, status.Error(codes.NotFound, "upload not found")
	}
	if err != nil {
		return u, s.fail(ctx, "get upload", err)
	}
	return u, nil
}

func (s *Server) fail(ctx context.Context, op string, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	s.log.ErrorContext(ctx, op, "error", err)
	return status.Error(codes.Internal, "internal error")
}

func notUploading(u store.Upload) error {
	return status.Errorf(codes.FailedPrecondition, "upload is already %s", u.Status)
}

func parseID(field, s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return id, status.Errorf(codes.InvalidArgument, "%s must be a UUID", field)
	}
	return id, nil
}

func partCount(size, part int64) int32 { return int32((size + part - 1) / part) }

// partLength returns the size of part n, or 0 if there is no such part.
func partLength(size, part int64, n int32) int64 {
	if n < 1 || n > partCount(size, part) {
		return 0
	}
	return min(part, size-int64(n-1)*part)
}

func toProto(u store.Upload) *uploadv1.Upload {
	return &uploadv1.Upload{
		Id: u.ID.String(), OwnerId: u.OwnerID.String(), Filename: u.Filename, ContentType: u.ContentType,
		SizeBytes: u.SizeBytes, PartSize: u.PartSize, PartCount: partCount(u.SizeBytes, u.PartSize),
		Status:    uploadv1.UploadStatus(uploadv1.UploadStatus_value["UPLOAD_STATUS_"+strings.ToUpper(u.Status)]),
		CreatedAt: timestamppb.New(u.CreatedAt), ExpiresAt: timestamppb.New(u.ExpiresAt),
		StorageKey: u.StorageKey,
	}
}
