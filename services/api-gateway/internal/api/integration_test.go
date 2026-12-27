//go:build integration

package api

import (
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

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	"github.com/harry2611/clipforge/pkg/testpg"
	"github.com/harry2611/clipforge/services/api-gateway/internal/auth"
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
	clips := &fakeClips{}
	h := harness{t, (&API{Auth: svc, Clips: clips, Ready: pool.Ping, Log: slog.New(slog.DiscardHandler)}).Routes(), clips}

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

	t.Run("refresh rotates and reuse revokes the family", func(t *testing.T) {
		first := cookie(h.do("POST", "/v1/auth/login", creds))
		w := h.do("POST", "/v1/auth/refresh", "", "Cookie", first)
		h.want(w, 200)
		second := cookie(w)
		if second == first {
			t.Fatal("token was not rotated")
		}
		h.want(h.do("POST", "/v1/auth/refresh", "", "Cookie", first), 401)
		h.want(h.do("POST", "/v1/auth/refresh", "", "Cookie", second), 401)
	})

	t.Run("concurrent refresh succeeds once", func(t *testing.T) {
		c := cookie(h.do("POST", "/v1/auth/login", creds))
		var wg sync.WaitGroup
		got := make([]int, 10)
		for i := range got {
			wg.Go(func() { got[i] = h.do("POST", "/v1/auth/refresh", "", "Cookie", c).Code })
		}
		wg.Wait()
		ok := 0
		for _, code := range got {
			if code == 200 {
				ok++
			} else if code != 401 {
				t.Errorf("unexpected status %d", code)
			}
		}
		if ok != 1 {
			t.Fatalf("%d refreshes succeeded, want 1", ok)
		}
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
}
