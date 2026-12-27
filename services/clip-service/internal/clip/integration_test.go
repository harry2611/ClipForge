//go:build integration

package clip

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/testpg"
	"github.com/harry2611/clipforge/services/clip-service/internal/store"
)

// fakeUploads reports every video as status, or fails with err.
type fakeUploads struct {
	uploadv1.UploadServiceClient
	status uploadv1.UploadStatus
	err    error
}

func (f *fakeUploads) GetUpload(context.Context, *uploadv1.GetUploadRequest, ...grpc.CallOption) (*uploadv1.GetUploadResponse, error) {
	return &uploadv1.GetUploadResponse{Upload: &uploadv1.Upload{Status: f.status}}, f.err
}

func request(owner, key string) *clipv1.CreateClipRequest {
	return &clipv1.CreateClipRequest{
		OwnerId: owner, VideoId: "0193e5a0-0000-7000-8000-000000000001", Title: "ace", StartMs: 1000, EndMs: 21000,
		Visibility: clipv1.Visibility_VISIBILITY_PUBLIC, IdempotencyKey: key,
	}
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("got %v (%v), want %v", got, err, want)
	}
}

func TestClips(t *testing.T) {
	pool := testpg.New(t, store.Migrations)
	uploads := &fakeUploads{status: uploadv1.UploadStatus_UPLOAD_STATUS_COMPLETED}
	s := NewServer(pool, uploads, slog.New(slog.DiscardHandler))
	ctx := context.Background()

	t.Run("video must be the owner's and finished", func(t *testing.T) {
		defer func(old fakeUploads) { *uploads = old }(*uploads)
		for _, tc := range []struct {
			fake fakeUploads
			want codes.Code
		}{
			{fakeUploads{status: uploadv1.UploadStatus_UPLOAD_STATUS_UPLOADING}, codes.FailedPrecondition},
			{fakeUploads{err: status.Error(codes.NotFound, "")}, codes.InvalidArgument},
			{fakeUploads{err: status.Error(codes.Unavailable, "")}, codes.Unavailable},
		} {
			*uploads = tc.fake
			_, err := s.CreateClip(ctx, request(uuid.NewString(), ""))
			wantCode(t, err, tc.want)
		}
	})

	t.Run("status changes apply in order and only once", func(t *testing.T) {
		owner := uuid.NewString()
		created, err := s.CreateClip(ctx, request(owner, ""))
		wantCode(t, err, codes.OK)
		id := created.Clip.Id
		for _, step := range []struct {
			version   int64
			send, now clipv1.ClipStatus
		}{
			{3, clipv1.ClipStatus_CLIP_STATUS_READY, clipv1.ClipStatus_CLIP_STATUS_READY},
			{2, clipv1.ClipStatus_CLIP_STATUS_PROCESSING, clipv1.ClipStatus_CLIP_STATUS_READY}, // late
			{3, clipv1.ClipStatus_CLIP_STATUS_FAILED, clipv1.ClipStatus_CLIP_STATUS_READY},     // repeat
			{4, clipv1.ClipStatus_CLIP_STATUS_PROCESSING, clipv1.ClipStatus_CLIP_STATUS_PROCESSING},
		} {
			b, err := proto.Marshal(&eventsv1.ClipStatusChanged{ClipId: id, Status: step.send, Version: step.version, OutputPrefix: "p"})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.ApplyStatus(ctx, b); err != nil {
				t.Fatal(err)
			}
			r, err := s.GetClip(ctx, &clipv1.GetClipRequest{Id: id, ViewerId: owner})
			wantCode(t, err, codes.OK)
			if r.Clip.Status != step.now {
				t.Fatalf("after version %d: %v, want %v", step.version, r.Clip.Status, step.now)
			}
		}
		if err := s.ApplyStatus(ctx, []byte("junk")); !errors.Is(err, kafka.ErrPoison) {
			t.Fatalf("junk: %v", err)
		}
	})

	t.Run("public changes are announced with rising versions", func(t *testing.T) {
		owner := uuid.NewString()
		created, err := s.CreateClip(ctx, request(owner, ""))
		wantCode(t, err, codes.OK)
		id := created.Clip.Id
		b, err := proto.Marshal(&eventsv1.ClipStatusChanged{ClipId: id, Status: clipv1.ClipStatus_CLIP_STATUS_READY, Version: 3, OutputPrefix: "p"})
		if err != nil {
			t.Fatal(err)
		}
		for range 2 { // the repeat changes nothing, so it must announce nothing
			if err := s.ApplyStatus(ctx, b); err != nil {
				t.Fatal(err)
			}
		}
		for _, v := range []clipv1.Visibility{clipv1.Visibility_VISIBILITY_UNLISTED, clipv1.Visibility_VISIBILITY_PUBLIC} {
			_, err := s.UpdateClip(ctx, &clipv1.UpdateClipRequest{Id: id, OwnerId: owner, Visibility: &v})
			wantCode(t, err, codes.OK)
		}
		batch, err := s.BatchGetClips(ctx, &clipv1.BatchGetClipsRequest{Ids: []string{id, uuid.NewString()}})
		wantCode(t, err, codes.OK)
		if len(batch.Clips) != 1 || batch.Clips[0].Version != 4 || batch.Clips[0].ReadyAt == nil {
			t.Fatalf("batch %v", batch)
		}
		_, err = s.DeleteClip(ctx, &clipv1.DeleteClipRequest{Id: id, OwnerId: owner})
		wantCode(t, err, codes.OK)

		rows, err := pool.Query(ctx, "SELECT payload FROM outbox WHERE key = $1 AND topic = 'clip.changed' ORDER BY seq", id)
		if err != nil {
			t.Fatal(err)
		}
		payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
		if err != nil {
			t.Fatal(err)
		}
		want := []bool{true, false, true, false} // ready, unlisted, public, deleted
		if len(payloads) != len(want) {
			t.Fatalf("%d events, want %d", len(payloads), len(want))
		}
		for i, p := range payloads {
			var e eventsv1.ClipChanged
			if err := proto.Unmarshal(p, &e); err != nil {
				t.Fatal(err)
			}
			if e.Listed != want[i] || e.Version != int64(i+2) || e.OwnerId != owner || e.Status != clipv1.ClipStatus_CLIP_STATUS_READY {
				t.Errorf("event %d: %v", i, &e)
			}
		}
	})

	t.Run("ownership and lifecycle", func(t *testing.T) {
		owner, other := uuid.NewString(), uuid.NewString()
		created, err := s.CreateClip(ctx, request(owner, ""))
		wantCode(t, err, codes.OK)
		id := created.Clip.Id
		if created.Clip.Status != clipv1.ClipStatus_CLIP_STATUS_PENDING {
			t.Fatalf("status %v", created.Clip.Status)
		}

		_, err = s.GetClip(ctx, &clipv1.GetClipRequest{Id: id, ViewerId: owner})
		wantCode(t, err, codes.OK)
		_, err = s.GetClip(ctx, &clipv1.GetClipRequest{Id: id})
		wantCode(t, err, codes.NotFound)

		title := "new title"
		_, err = s.UpdateClip(ctx, &clipv1.UpdateClipRequest{Id: id, OwnerId: other, Title: &title})
		wantCode(t, err, codes.NotFound)
		up, err := s.UpdateClip(ctx, &clipv1.UpdateClipRequest{Id: id, OwnerId: owner, Title: &title})
		wantCode(t, err, codes.OK)
		if up.Clip.Title != title || up.Clip.Visibility != clipv1.Visibility_VISIBILITY_PUBLIC {
			t.Fatalf("update: %v", up.Clip)
		}

		if _, err := pool.Exec(ctx, "UPDATE clips SET status = 'ready' WHERE id = $1", id); err != nil {
			t.Fatal(err)
		}
		_, err = s.GetClip(ctx, &clipv1.GetClipRequest{Id: id})
		wantCode(t, err, codes.OK)

		_, err = s.DeleteClip(ctx, &clipv1.DeleteClipRequest{Id: id, OwnerId: other})
		wantCode(t, err, codes.NotFound)
		_, err = s.DeleteClip(ctx, &clipv1.DeleteClipRequest{Id: id, OwnerId: owner})
		wantCode(t, err, codes.OK)
		_, err = s.GetClip(ctx, &clipv1.GetClipRequest{Id: id, ViewerId: owner})
		wantCode(t, err, codes.NotFound)
	})

	t.Run("concurrent creates with one key make one clip", func(t *testing.T) {
		owner := uuid.NewString()
		var wg sync.WaitGroup
		ids, errs := make([]string, 20), make([]error, 20)
		for i := range ids {
			wg.Go(func() {
				r, err := s.CreateClip(ctx, request(owner, "key-1"))
				ids[i], errs[i] = r.GetClip().GetId(), err
			})
		}
		wg.Wait()
		for i := range ids {
			wantCode(t, errs[i], codes.OK)
			if ids[i] != ids[0] {
				t.Fatalf("two clips: %s and %s", ids[i], ids[0])
			}
		}
		var events int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE key = $1 AND topic = 'clip.requested'", ids[0]).Scan(&events); err != nil || events != 1 {
			t.Fatalf("%d ClipRequested events, %v", events, err)
		}
		changed := request(owner, "key-1")
		changed.EndMs++
		_, err := s.CreateClip(ctx, changed)
		wantCode(t, err, codes.AlreadyExists)
		_, err = s.CreateClip(ctx, request(uuid.NewString(), "key-1"))
		wantCode(t, err, codes.OK) // keys are scoped to the owner
	})

	t.Run("pagination is stable while clips are added", func(t *testing.T) {
		owner := uuid.NewString()
		want := map[string]bool{}
		for i := range 5 {
			r, err := s.CreateClip(ctx, request(owner, fmt.Sprint(i)))
			wantCode(t, err, codes.OK)
			want[r.Clip.Id] = true
		}
		var token string
		for pages := 1; ; pages++ {
			r, err := s.ListClips(ctx, &clipv1.ListClipsRequest{OwnerId: owner, PageSize: 2, PageToken: token})
			wantCode(t, err, codes.OK)
			for _, c := range r.Clips {
				if !want[c.Id] {
					t.Fatalf("duplicate or unexpected clip %s", c.Id)
				}
				delete(want, c.Id)
			}
			if token = r.NextPageToken; token == "" {
				if pages != 3 {
					t.Fatalf("got %d pages, want 3", pages)
				}
				break
			}
			_, err = s.CreateClip(ctx, request(owner, ""))
			wantCode(t, err, codes.OK)
		}
		if len(want) != 0 {
			t.Fatalf("missed clips: %v", want)
		}
	})
}
