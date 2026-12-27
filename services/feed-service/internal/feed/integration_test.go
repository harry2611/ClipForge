//go:build integration

package feed

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	feedv1 "github.com/harry2611/clipforge/gen/feed/v1"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/testredis"
)

// fakeClips serves clips from memory and counts calls.
type fakeClips struct {
	clipv1.ClipServiceClient
	clips  map[string]*clipv1.Clip
	calls  int
	before func() // runs after reading and before answering
}

func (f *fakeClips) BatchGetClips(_ context.Context, r *clipv1.BatchGetClipsRequest, _ ...grpc.CallOption) (*clipv1.BatchGetClipsResponse, error) {
	f.calls++
	resp := &clipv1.BatchGetClipsResponse{}
	for _, id := range r.Ids {
		if c := f.clips[id]; c != nil {
			resp.Clips = append(resp.Clips, proto.CloneOf(c))
		}
	}
	if f.before != nil {
		f.before()
	}
	return resp, nil
}

type fakePublisher struct {
	events []outbox.Event
	err    error
}

func (p *fakePublisher) Publish(_ context.Context, e []outbox.Event) error {
	if p.err != nil {
		return p.err
	}
	p.events = append(p.events, e...)
	return nil
}

func TestFeed(t *testing.T) {
	rdb := testredis.New(t)
	ctx := context.Background()
	const halfLife = time.Hour
	now := time.Now().Truncate(time.Millisecond)

	var s *Server
	var clips *fakeClips
	var pub *fakePublisher
	reset := func(t *testing.T) {
		t.Helper()
		if err := rdb.FlushDB(ctx).Err(); err != nil {
			t.Fatal(err)
		}
		log := slog.New(slog.DiscardHandler)
		clips, pub = &fakeClips{clips: map[string]*clipv1.Clip{}}, &fakePublisher{}
		s = &Server{Index: &Index{Redis: rdb, HalfLife: halfLife}, Cache: &Cache{Redis: rdb, Clips: clips, Log: log}, Publisher: pub, Log: log}
	}
	check := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	// add lists a ready public clip.
	add := func(t *testing.T, readyAt time.Time) string {
		t.Helper()
		id := uuid.NewString()
		clips.clips[id] = &clipv1.Clip{Id: id, Title: "v1", Version: 1, Status: clipv1.ClipStatus_CLIP_STATUS_READY, Visibility: clipv1.Visibility_VISIBILITY_PUBLIC}
		check(t, s.Index.SetListed(ctx, id, 1, true, readyAt))
		return id
	}
	view := func(t *testing.T, id string, n int, at time.Time) {
		t.Helper()
		for range n {
			check(t, s.Index.AddView(ctx, uuid.NewString(), id, at))
		}
	}
	trending := func(t *testing.T) []*feedv1.FeedItem {
		t.Helper()
		// Each check wants current scores, not the last half minute's snapshot.
		if keys := rdb.Keys(ctx, trendingKey+":*").Val(); len(keys) > 0 {
			check(t, rdb.Del(ctx, keys...).Err())
		}
		r, err := s.ListTrending(ctx, &feedv1.ListTrendingRequest{})
		check(t, err)
		return r.Items
	}
	ids := func(items []*feedv1.FeedItem) []string {
		var out []string
		for _, i := range items {
			out = append(out, i.Clip.Id)
		}
		return out
	}

	t.Run("views lose half their weight per half-life", func(t *testing.T) {
		reset(t)
		start := now.Add(-100 * halfLife) // old enough for the starting view not to matter
		old, fresh := add(t, start), add(t, start)
		view(t, old, 8, now.Add(-2*halfLife)) // worth 2 now
		view(t, fresh, 3, now)
		if got := ids(trending(t)); !slices.Equal(got, []string{fresh, old}) {
			t.Fatalf("3 fresh views should beat 8 old ones: %v", got)
		}
		view(t, old, 2, now) // worth 4
		got := trending(t)
		if !slices.Equal(ids(got), []string{old, fresh}) || got[0].Views != 10 {
			t.Fatalf("got %v with %d views", ids(got), got[0].Views)
		}
		x := float64(now.UnixMilli()) / float64(halfLife.Milliseconds())
		if weight := math.Exp2(rdb.ZScore(ctx, trendingKey, old).Val() - x); math.Abs(weight-4) > 0.001 {
			t.Fatalf("weight %v, want 4", weight)
		}
	})

	t.Run("a repeated view event counts once", func(t *testing.T) {
		reset(t)
		id, event := add(t, now), uuid.NewString()
		for range 3 {
			check(t, s.Index.AddView(ctx, event, id, now))
		}
		if v := trending(t)[0].Views; v != 1 {
			t.Fatalf("%d views", v)
		}
	})

	t.Run("hiding a clip removes it at once, even from a snapshot", func(t *testing.T) {
		reset(t)
		id := add(t, now)
		if len(trending(t)) != 1 {
			t.Fatal("setup")
		}
		clips.clips[id].Visibility, clips.clips[id].Version = clipv1.Visibility_VISIBILITY_UNLISTED, 2
		check(t, s.Index.SetListed(ctx, id, 2, false, now))
		tr, err := s.ListTrending(ctx, &feedv1.ListTrendingRequest{}) // still on the old snapshot
		check(t, err)
		re, err := s.ListRecent(ctx, &feedv1.ListRecentRequest{})
		check(t, err)
		if len(tr.Items)+len(re.Items) != 0 {
			t.Fatalf("still shown: %v %v", tr.Items, re.Items)
		}
		view(t, id, 1, now) // must not bring it back
		if len(trending(t)) != 0 {
			t.Fatal("a view relisted the clip")
		}
	})

	t.Run("trending pages do not shift while scores move", func(t *testing.T) {
		reset(t)
		var all []string
		for i := range 7 {
			id := add(t, now.Add(-100*halfLife))
			view(t, id, i+1, now)
			all = append([]string{id}, all...)
		}
		var got []string
		token := ""
		for {
			r, err := s.ListTrending(ctx, &feedv1.ListTrendingRequest{PageSize: 3, PageToken: token})
			check(t, err)
			got = append(got, ids(r.Items)...)
			if token = r.NextPageToken; token == "" {
				break
			}
			view(t, all[len(all)-1], 20, now) // the last clip shoots to the top
		}
		if !slices.Equal(got, all) {
			t.Fatalf("got %v, want %v", got, all)
		}
	})

	t.Run("recent pages handle equal times", func(t *testing.T) {
		reset(t)
		want := map[string]bool{}
		for i := range 9 {
			want[add(t, now.Add(time.Duration(i/5)*time.Second))] = true // groups of 5 and 4
		}
		token := ""
		for {
			r, err := s.ListRecent(ctx, &feedv1.ListRecentRequest{PageSize: 2, PageToken: token})
			check(t, err)
			for _, id := range ids(r.Items) {
				if !want[id] {
					t.Fatalf("repeated %s", id)
				}
				delete(want, id)
			}
			if token = r.NextPageToken; token == "" {
				break
			}
		}
		if len(want) != 0 {
			t.Fatalf("missed %v", want)
		}
		_, err := s.ListRecent(ctx, &feedv1.ListRecentRequest{PageToken: "junk"})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("junk token: %v", err)
		}
	})

	t.Run("cache is used, and invalidated by changes", func(t *testing.T) {
		reset(t)
		id := add(t, now)
		trending(t)
		trending(t)
		if clips.calls != 1 {
			t.Fatalf("%d calls, want 1", clips.calls)
		}
		clips.clips[id].Title, clips.clips[id].Version = "v2", 2
		check(t, s.Index.SetListed(ctx, id, 2, true, now))
		if got := trending(t)[0].Clip.Title; got != "v2" {
			t.Fatalf("stale title %q", got)
		}
	})

	t.Run("a slow reader cannot cache an old copy over a change", func(t *testing.T) {
		reset(t)
		id := add(t, now)
		clips.before = func() { // the change lands between the read and the cache write
			clips.before = nil
			clips.clips[id].Title, clips.clips[id].Version = "v2", 2
			check(t, s.Index.SetListed(ctx, id, 2, true, now))
		}
		trending(t)
		if got := trending(t)[0].Clip.Title; got != "v2" {
			t.Fatalf("stale title %q was cached", got)
		}
	})

	t.Run("one view per viewer, and a failed publish can be retried", func(t *testing.T) {
		reset(t)
		id := add(t, now)
		record := func(viewer string) error {
			_, err := s.RecordView(ctx, &feedv1.RecordViewRequest{ClipId: id, ViewerKey: viewer})
			return err
		}
		pub.err = errors.New("broker down")
		if err := record("a"); status.Code(err) != codes.Unavailable {
			t.Fatalf("got %v", err)
		}
		pub.err = nil
		for _, v := range []string{"a", "a", "b"} {
			check(t, record(v))
		}
		if len(pub.events) != 2 {
			t.Fatalf("%d events, want 2", len(pub.events))
		}
		for _, e := range pub.events {
			check(t, s.ApplyView(ctx, e.Payload))
		}
		if v := trending(t)[0].Views; v != 2 {
			t.Fatalf("%d views", v)
		}
		if err := s.ApplyView(ctx, []byte("junk")); !errors.Is(err, kafka.ErrPoison) {
			t.Fatalf("junk: %v", err)
		}
	})
}
