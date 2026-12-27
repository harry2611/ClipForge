//go:build integration

package api

import (
	"bufio"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	feedv1 "github.com/harry2611/clipforge/gen/feed/v1"
	"github.com/harry2611/clipforge/pkg/ratelimit"
	"github.com/harry2611/clipforge/pkg/testpg"
	"github.com/harry2611/clipforge/services/api-gateway/internal/auth"
	"github.com/harry2611/clipforge/services/api-gateway/internal/live"
	"github.com/harry2611/clipforge/services/api-gateway/internal/store"
)

// fakeClips records the last create and fails gets with err.
type fakeClips struct {
	clipv1.ClipServiceClient
	created *clipv1.CreateClipRequest
	err     error
}

func (f *fakeClips) CreateClip(_ context.Context, r *clipv1.CreateClipRequest, _ ...grpc.CallOption) (*clipv1.CreateClipResponse, error) {
	f.created = r
	return &clipv1.CreateClipResponse{Clip: &clipv1.Clip{Id: "c1", OwnerId: r.OwnerId, Status: clipv1.ClipStatus_CLIP_STATUS_PENDING}}, nil
}

func (f *fakeClips) GetClip(context.Context, *clipv1.GetClipRequest, ...grpc.CallOption) (*clipv1.GetClipResponse, error) {
	return nil, f.err
}

type fakeFeed struct {
	feedv1.FeedServiceClient
	items   []*feedv1.FeedItem
	viewers []string
}

func (f *fakeFeed) ListTrending(context.Context, *feedv1.ListTrendingRequest, ...grpc.CallOption) (*feedv1.ListTrendingResponse, error) {
	return &feedv1.ListTrendingResponse{Items: f.items, NextPageToken: "next"}, nil
}

func (f *fakeFeed) RecordView(_ context.Context, r *feedv1.RecordViewRequest, _ ...grpc.CallOption) (*feedv1.RecordViewResponse, error) {
	f.viewers = append(f.viewers, r.ViewerKey)
	return &feedv1.RecordViewResponse{}, nil
}

type harness struct {
	t     *testing.T
	h     http.Handler
	clips *fakeClips
}

func (h harness) do(method, path, body string, headers ...string) *httptest.ResponseRecorder {
	h.t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	for i := 0; i < len(headers); i += 2 {
		r.Header.Set(headers[i], headers[i+1])
	}
	w := httptest.NewRecorder()
	h.h.ServeHTTP(w, r)
	return w
}

func (h harness) want(w *httptest.ResponseRecorder, code int) {
	h.t.Helper()
	if w.Code != code {
		h.t.Fatalf("got %d, want %d: %s", w.Code, code, w.Body)
	}
}

func cookie(w *httptest.ResponseRecorder) string {
	for _, c := range w.Result().Cookies() {
		if c.Name == refreshCookie {
			return c.Name + "=" + c.Value
		}
	}
	return ""
}

func access(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var out struct {
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || out.AccessToken == "" {
		t.Fatalf("no access token: %v %s", err, w.Body)
	}
	return "Bearer " + out.AccessToken
}

func TestGateway(t *testing.T) {
	pool := testpg.New(t, store.Migrations)
	signer, err := auth.NewSigner(strings.Repeat("k", 32), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := auth.NewService(context.Background(), pool, signer, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	clips, feed := &fakeClips{}, &fakeFeed{}
	limiter := &fakeLimiter{res: ratelimit.Result{Allowed: true}}
	hub, closing := live.NewHub(), make(chan struct{})
	h := harness{t, (&API{Live: hub, Closing: closing, Auth: svc, Clips: clips, Feed: feed, Limiter: limiter, ViewerKey: []byte("k"), Ready: pool.Ping, Log: slog.New(slog.DiscardHandler)}).Routes(), clips}

	const creds = `{"email":"ana@example.com","password":"long enough pw"}`
	w := h.do("POST", "/v1/auth/signup", `{"email":"Ana@Example.com","display_name":"Ana","password":"long enough pw"}`)
	h.want(w, 201)
	token := access(t, w)

	t.Run("signup and login errors", func(t *testing.T) {
		h.want(h.do("POST", "/v1/auth/signup", `{"email":"ana@example.com","display_name":"B","password":"long enough pw"}`), 409)
		h.want(h.do("POST", "/v1/auth/signup", `{"email":"b@example.com","display_name":"B","password":"short"}`), 400)
		h.want(h.do("POST", "/v1/auth/login", `{"email":"ana@example.com","password":"wrong password"}`), 401)
		h.want(h.do("POST", "/v1/auth/login", `{"email":"nobody@example.com","password":"long enough pw"}`), 401)
		h.want(h.do("POST", "/v1/auth/login", creds), 200)
	})

	t.Run("access control", func(t *testing.T) {
		h.want(h.do("GET", "/v1/me", ""), 401)
		h.want(h.do("GET", "/v1/me", "", "Authorization", "Bearer nope"), 401)
		h.want(h.do("GET", "/v1/me", "", "Authorization", token), 200)
	})

	age := func(d time.Duration) { // makes every used token look older
		t.Helper()
		if _, err := pool.Exec(context.Background(), "UPDATE refresh_tokens SET used_at = used_at - $1::interval", d); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("refresh rotates, and late reuse revokes the family", func(t *testing.T) {
		first := cookie(h.do("POST", "/v1/auth/login", creds))
		w := h.do("POST", "/v1/auth/refresh", "", "Cookie", first)
		h.want(w, 200)
		second := cookie(w)
		if second == first {
			t.Fatal("token was not rotated")
		}
		age(time.Minute)
		h.want(h.do("POST", "/v1/auth/refresh", "", "Cookie", first), 401)
		h.want(h.do("POST", "/v1/auth/refresh", "", "Cookie", second), 401)
	})

	t.Run("a refresh whose answer was lost can be repeated, briefly", func(t *testing.T) {
		c := cookie(h.do("POST", "/v1/auth/login", creds))
		h.want(h.do("POST", "/v1/auth/refresh", "", "Cookie", c), 200)
		age(6 * time.Second)
		h.want(h.do("POST", "/v1/auth/refresh", "", "Cookie", c), 200)
		age(6 * time.Second) // 12s after the first use: repeating did not extend it
		h.want(h.do("POST", "/v1/auth/refresh", "", "Cookie", c), 401)
	})

	t.Run("concurrent refreshes each get their own token", func(t *testing.T) {
		c := cookie(h.do("POST", "/v1/auth/login", creds))
		var wg sync.WaitGroup
		got := make([]*httptest.ResponseRecorder, 10)
		for i := range got {
			wg.Go(func() { got[i] = h.do("POST", "/v1/auth/refresh", "", "Cookie", c) })
		}
		wg.Wait()
		seen := map[string]bool{}
		for _, w := range got {
			h.want(w, 200)
			seen[cookie(w)] = true
		}
		if len(seen) != len(got) {
			t.Fatalf("%d different tokens, want %d", len(seen), len(got))
		}
	})

	t.Run("logout ends the session even within the grace period", func(t *testing.T) {
		old := cookie(h.do("POST", "/v1/auth/login", creds))
		w := h.do("POST", "/v1/auth/refresh", "", "Cookie", old)
		h.want(h.do("POST", "/v1/auth/logout", "", "Cookie", cookie(w)), 204)
		h.want(h.do("POST", "/v1/auth/refresh", "", "Cookie", old), 401)
	})

	t.Run("logout revokes", func(t *testing.T) {
		c := cookie(h.do("POST", "/v1/auth/login", creds))
		h.want(h.do("POST", "/v1/auth/logout", "", "Cookie", c), 204)
		h.want(h.do("POST", "/v1/auth/refresh", "", "Cookie", c), 401)
	})

	t.Run("clips use the token's owner and forward the key", func(t *testing.T) {
		h.want(h.do("POST", "/v1/clips", `{}`), 401)
		h.want(h.do("POST", "/v1/clips", `{"owner_id":"someone-else"}`, "Authorization", token), 400)
		h.want(h.do("POST", "/v1/clips", `{"title":"x"}`, "Authorization", token, "Idempotency-Key", "k1"), 201)
		if clips.created.IdempotencyKey != "k1" || clips.created.OwnerId == "" {
			t.Fatalf("request: %v", clips.created)
		}
	})

	t.Run("feed adds owner names", func(t *testing.T) {
		feed.items = []*feedv1.FeedItem{{Clip: &clipv1.Clip{Id: "c1", OwnerId: clips.created.OwnerId}, Views: 7}}
		w := h.do("GET", "/v1/feed/trending", "")
		h.want(w, 200)
		for _, want := range []string{`"owner_name":"Ana"`, `"views":7`, `"next_cursor":"next"`} {
			if !strings.Contains(w.Body.String(), want) {
				t.Errorf("no %s in %s", want, w.Body)
			}
		}
		h.want(h.do("GET", "/v1/feed/trending?limit=0", ""), 400)
	})

	t.Run("viewers are told apart but not identified", func(t *testing.T) {
		h.want(h.do("POST", "/v1/clips/x/views", ""), 204)
		h.want(h.do("POST", "/v1/clips/x/views", "", "User-Agent", "other"), 204)
		h.want(h.do("POST", "/v1/clips/x/views", "", "Authorization", token), 204)
		h.want(h.do("POST", "/v1/clips/x/views", "", "Authorization", token, "User-Agent", "other"), 204)
		v := feed.viewers
		if v[0] == v[1] || v[1] == v[2] || v[2] != v[3] || strings.Contains(v[0], "192.0.2.1") {
			t.Fatalf("viewer keys %v", v)
		}
	})

	t.Run("limits apply per user once signed in", func(t *testing.T) {
		h.do("GET", "/v1/me", "", "Authorization", token)
		if limiter.key != "user:"+clips.created.OwnerId {
			t.Errorf("key %q", limiter.key)
		}
		limiter.res.Allowed = false
		h.want(h.do("POST", "/v1/auth/login", creds), 429)
		h.want(h.do("GET", "/healthz", ""), 200)
		limiter.res.Allowed = true
	})

	t.Run("events stream to the owner until shutdown", func(t *testing.T) {
		srv := httptest.NewServer(h.h)
		defer srv.Close()
		req, err := http.NewRequest("GET", srv.URL+"/v1/events", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close() //nolint:errcheck // test
		lines := bufio.NewScanner(resp.Body)
		next := func() string {
			for lines.Scan() {
				if s, ok := strings.CutPrefix(lines.Text(), "data: "); ok {
					return s
				}
			}
			return "end"
		}
		if got := next(); resp.StatusCode != 200 || got != "{}" {
			t.Fatalf("open: %d %s", resp.StatusCode, got)
		}
		b, err := proto.Marshal(&eventsv1.ClipChanged{ClipId: "c1", OwnerId: clips.created.OwnerId, Status: clipv1.ClipStatus_CLIP_STATUS_READY, Version: 3})
		if err != nil {
			t.Fatal(err)
		}
		if err := hub.Apply(context.Background(), b); err != nil {
			t.Fatal(err)
		}
		if got := next(); got != `{"clip_id":"c1","status":"ready","version":3}` {
			t.Fatalf("update: %s", got)
		}
		close(closing)
		if got := next(); got != "end" {
			t.Fatalf("after shutdown: %s", got)
		}
	})

	t.Run("downstream errors", func(t *testing.T) {
		for code, want := range map[codes.Code]int{
			codes.NotFound: 404, codes.Unavailable: 503, codes.DeadlineExceeded: 504, codes.Internal: 500,
		} {
			clips.err = status.Error(code, "secret detail")
			w := h.do("GET", "/v1/clips/x", "")
			h.want(w, want)
			if want >= 500 && strings.Contains(w.Body.String(), "secret") {
				t.Errorf("leaked detail: %s", w.Body)
			}
		}
	})

	t.Run("request limits and IDs", func(t *testing.T) {
		h.want(h.do("POST", "/v1/auth/login", `{"email":"`+strings.Repeat("a", maxBody)+`"}`), 413)
		w := h.do("GET", "/healthz", "", "X-Request-ID", "client-id-123")
		if got := w.Header().Get("X-Request-ID"); got != "client-id-123" {
			t.Errorf("request ID %q", got)
		}
		h.want(h.do("GET", "/readyz", ""), 200)
	})

	// Last, because nothing can use the database afterwards.
	t.Run("the feed survives without Postgres", func(t *testing.T) {
		pool.Close()
		feed.items = []*feedv1.FeedItem{{Clip: &clipv1.Clip{Id: "c1", OwnerId: clips.created.OwnerId}, Views: 7}}
		w := h.do("GET", "/v1/feed/trending", "")
		h.want(w, 200)
		if !strings.Contains(w.Body.String(), `"views":7`) {
			t.Errorf("no clip in %s", w.Body)
		}
	})
}
