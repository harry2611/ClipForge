//go:build integration

package clip

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	"github.com/harry2611/clipforge/pkg/testpg"
	"github.com/harry2611/clipforge/services/clip-service/internal/store"
)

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
	s := NewServer(pool, slog.New(slog.DiscardHandler))
	ctx := context.Background()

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
