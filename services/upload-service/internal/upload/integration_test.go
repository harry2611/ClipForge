//go:build integration

package upload

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/testpg"
	"github.com/harry2611/clipforge/pkg/tests3"
	"github.com/harry2611/clipforge/services/upload-service/internal/blob"
	"github.com/harry2611/clipforge/services/upload-service/internal/store"
)

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("got %v (%v), want %v", got, err, want)
	}
}

func put(t *testing.T, url string, size int64) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, url, bytes.NewReader(make([]byte, size)))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode
}

func TestUploads(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", tests3.AccessKey)
	t.Setenv("AWS_SECRET_ACCESS_KEY", tests3.SecretKey)
	t.Setenv("AWS_REGION", "us-east-1")
	ctx := context.Background()
	pool := testpg.New(t, store.Migrations)
	endpoint := tests3.New(t)
	blobs, err := blob.New(ctx, "media", endpoint, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second call must accept the existing bucket
		if err := blobs.EnsureBucket(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Collects events in memory in place of the outbox.
	var mu sync.Mutex
	var events []outbox.Event
	var enqueueErr error
	s := NewServer(pool, blobs, func(_ context.Context, _ pgx.Tx, e outbox.Event) error {
		mu.Lock()
		defer mu.Unlock()
		if enqueueErr != nil {
			return enqueueErr
		}
		events = append(events, e)
		return nil
	}, slog.New(slog.DiscardHandler))

	const size = partSize + 1000 // two parts
	create := func(t *testing.T, owner string) string {
		t.Helper()
		r, err := s.CreateUpload(ctx, &uploadv1.CreateUploadRequest{OwnerId: owner, Filename: "a.mp4", ContentType: "video/mp4", SizeBytes: size})
		wantCode(t, err, codes.OK)
		return r.Upload.Id
	}
	send := func(t *testing.T, owner, id string, parts ...int32) {
		t.Helper()
		r, err := s.PresignParts(ctx, &uploadv1.PresignPartsRequest{Id: id, OwnerId: owner, PartNumbers: parts})
		wantCode(t, err, codes.OK)
		for _, p := range r.Parts {
			if code := put(t, p.Url, p.SizeBytes); code != 200 {
				t.Fatalf("part %d: %d", p.PartNumber, code)
			}
		}
	}
	complete := func(owner, id string) error {
		_, err := s.CompleteUpload(ctx, &uploadv1.CompleteUploadRequest{Id: id, OwnerId: owner})
		return err
	}
	stored := func(t *testing.T, id string) bool {
		t.Helper()
		_, ok, err := blobs.Size(ctx, "sources/"+id)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}

	t.Run("interrupt, resume, complete", func(t *testing.T) {
		events = nil
		owner := uuid.NewString()
		id := create(t, owner)
		send(t, owner, id, 2) // parts may arrive in any order
		wantCode(t, complete(owner, id), codes.FailedPrecondition)

		r, err := s.GetUpload(ctx, &uploadv1.GetUploadRequest{Id: id, OwnerId: owner})
		wantCode(t, err, codes.OK)
		if !slices.Equal(r.Upload.UploadedParts, []int32{2}) || r.Upload.PartCount != 2 {
			t.Fatalf("resume state: %v", r.Upload)
		}
		send(t, owner, id, 1)
		wantCode(t, complete(owner, id), codes.OK)
		wantCode(t, complete(owner, id), codes.OK)
		if !stored(t, id) || len(events) != 1 {
			t.Fatalf("stored %v, %d events", stored(t, id), len(events))
		}
		var e eventsv1.UploadCompleted
		if err := proto.Unmarshal(events[0].Payload, &e); err != nil || e.UploadId != id || e.SizeBytes != size {
			t.Fatalf("event %v, %v", &e, err)
		}
	})

	t.Run("only the owner can watch the source, once complete", func(t *testing.T) {
		owner := uuid.NewString()
		id := create(t, owner)
		source := func(who string) (*uploadv1.PresignSourceResponse, error) {
			return s.PresignSource(ctx, &uploadv1.PresignSourceRequest{Id: id, OwnerId: who})
		}
		_, err := source(owner)
		wantCode(t, err, codes.FailedPrecondition)
		send(t, owner, id, 1, 2)
		wantCode(t, complete(owner, id), codes.OK)
		_, err = source(uuid.NewString())
		wantCode(t, err, codes.NotFound)
		r, err := source(owner)
		wantCode(t, err, codes.OK)
		resp, err := http.Get(r.Url)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close() //nolint:errcheck // test
		if resp.StatusCode != 200 || resp.ContentLength != size || resp.Header.Get("Content-Type") != "video/mp4" {
			t.Fatalf("%d, %d bytes, %s", resp.StatusCode, resp.ContentLength, resp.Header.Get("Content-Type"))
		}
	})

	t.Run("storage rejects a part of the wrong size", func(t *testing.T) {
		owner := uuid.NewString()
		r, err := s.PresignParts(ctx, &uploadv1.PresignPartsRequest{Id: create(t, owner), OwnerId: owner, PartNumbers: []int32{2}})
		wantCode(t, err, codes.OK)
		if code := put(t, r.Parts[0].Url, r.Parts[0].SizeBytes+1); code != 403 {
			t.Fatalf("oversized part: got %d, want 403", code)
		}
	})

	t.Run("other users see nothing", func(t *testing.T) {
		id, other := create(t, uuid.NewString()), uuid.NewString()
		_, err := s.GetUpload(ctx, &uploadv1.GetUploadRequest{Id: id, OwnerId: other})
		wantCode(t, err, codes.NotFound)
		_, err = s.PresignParts(ctx, &uploadv1.PresignPartsRequest{Id: id, OwnerId: other, PartNumbers: []int32{1}})
		wantCode(t, err, codes.NotFound)
		wantCode(t, complete(other, id), codes.NotFound)
		_, err = s.AbortUpload(ctx, &uploadv1.AbortUploadRequest{Id: id, OwnerId: other})
		wantCode(t, err, codes.NotFound)
	})

	t.Run("concurrent completes emit one event", func(t *testing.T) {
		events = nil
		owner := uuid.NewString()
		id := create(t, owner)
		send(t, owner, id, 1, 2)
		errs := make([]error, 8)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Go(func() { errs[i] = complete(owner, id) })
		}
		wg.Wait()
		for _, err := range errs {
			wantCode(t, err, codes.OK)
		}
		if len(events) != 1 {
			t.Fatalf("%d events", len(events))
		}
	})

	t.Run("retry finishes after a crash between storage and database", func(t *testing.T) {
		events, enqueueErr = nil, errors.New("crash")
		owner := uuid.NewString()
		id := create(t, owner)
		send(t, owner, id, 1, 2)
		wantCode(t, complete(owner, id), codes.Internal)
		r, err := s.GetUpload(ctx, &uploadv1.GetUploadRequest{Id: id, OwnerId: owner})
		wantCode(t, err, codes.OK)
		if r.Upload.Status != uploadv1.UploadStatus_UPLOAD_STATUS_UPLOADING {
			t.Fatalf("status moved without an event: %v", r.Upload.Status)
		}
		enqueueErr = nil
		wantCode(t, complete(owner, id), codes.OK)
		if len(events) != 1 {
			t.Fatalf("%d events", len(events))
		}
	})

	t.Run("abort is final and repeatable", func(t *testing.T) {
		owner := uuid.NewString()
		id := create(t, owner)
		send(t, owner, id, 1, 2)
		for range 2 {
			_, err := s.AbortUpload(ctx, &uploadv1.AbortUploadRequest{Id: id, OwnerId: owner})
			wantCode(t, err, codes.OK)
		}
		wantCode(t, complete(owner, id), codes.FailedPrecondition)
	})

	t.Run("janitor removes only expired uploads", func(t *testing.T) {
		owner := uuid.NewString()
		abandoned, active, finished := create(t, owner), create(t, owner), create(t, owner)
		// Assembled in storage, but the database step never happened.
		send(t, owner, abandoned, 1, 2)
		enqueueErr = errors.New("crash")
		wantCode(t, complete(owner, abandoned), codes.Internal)
		enqueueErr = nil
		send(t, owner, finished, 1, 2)
		wantCode(t, complete(owner, finished), codes.OK)
		if _, err := pool.Exec(ctx, "UPDATE uploads SET expires_at = now() - interval '1 minute' WHERE id = ANY($1::uuid[])", []string{abandoned, finished}); err != nil {
			t.Fatal(err)
		}
		if !stored(t, abandoned) {
			t.Fatal("setup: object should exist")
		}
		if err := s.sweep(ctx); err != nil {
			t.Fatal(err)
		}
		if stored(t, abandoned) || !stored(t, finished) {
			t.Fatalf("abandoned kept: %v, finished kept: %v", stored(t, abandoned), stored(t, finished))
		}
		send(t, owner, active, 1)
	})

	t.Run("validation", func(t *testing.T) {
		for name, r := range map[string]*uploadv1.CreateUploadRequest{
			"type":  {Filename: "a", ContentType: "text/html", SizeBytes: 1},
			"empty": {Filename: "a", ContentType: "video/mp4"},
			"big":   {Filename: "a", ContentType: "video/mp4", SizeBytes: maxSize + 1},
			"name":  {Filename: " ", ContentType: "video/mp4", SizeBytes: 1},
		} {
			r.OwnerId = uuid.NewString()
			if _, err := s.CreateUpload(ctx, r); status.Code(err) != codes.InvalidArgument {
				t.Errorf("%s: %v", name, err)
			}
		}
	})
}
