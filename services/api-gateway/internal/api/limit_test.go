package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/harry2611/clipforge/pkg/ratelimit"
)

type fakeLimiter struct {
	mu  sync.Mutex // guards key
	res ratelimit.Result
	err error
	key string
}

func (f *fakeLimiter) Allow(_ context.Context, _ ratelimit.Policy, key string) (ratelimit.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.key = key
	return f.res, f.err
}

func TestLimit(t *testing.T) {
	ok := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	for name, tc := range map[string]struct {
		limiter *fakeLimiter
		code    int
		retry   string
	}{
		"allowed":               {&fakeLimiter{res: ratelimit.Result{Allowed: true}}, 200, ""},
		"refused":               {&fakeLimiter{res: ratelimit.Result{RetryAfter: 1200 * time.Millisecond}}, 429, "2"},
		"redis down lets it in": {&fakeLimiter{err: errors.New("down")}, 200, ""},
	} {
		t.Run(name, func(t *testing.T) {
			a := &API{Limiter: tc.limiter, Log: slog.New(slog.DiscardHandler)}
			w := httptest.NewRecorder()
			a.limit(apiLimit)(ok).ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
			if w.Code != tc.code || w.Header().Get("Retry-After") != tc.retry {
				t.Fatalf("got %d, Retry-After %q", w.Code, w.Header().Get("Retry-After"))
			}
			if tc.limiter.key != "ip:192.0.2.1" {
				t.Fatalf("key %q", tc.limiter.key)
			}
		})
	}
}

func TestClientIP(t *testing.T) {
	for _, tc := range []struct{ trusted, header, remote, want string }{
		{"", "9.9.9.9", "1.2.3.4:5", "1.2.3.4"}, // an untrusted header is ignored
		{"X-Real-IP", "9.9.9.9", "1.2.3.4:5", "9.9.9.9"},
		{"X-Real-IP", "", "1.2.3.4:5", "1.2.3.4"},
		{"", "", "[2001:db8:1:2:3:4:5:6]:7", "2001:db8:1:2::/64"},
		{"", "", "[::ffff:1.2.3.4]:5", "1.2.3.4"},
		{"X-Real-IP", "junk", "1.2.3.4:5", "unknown"},
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = tc.remote
		if tc.header != "" {
			r.Header.Set("X-Real-IP", tc.header)
		}
		if got := (&API{ClientIPHeader: tc.trusted}).clientIP(r); got != tc.want {
			t.Errorf("%+v: got %q", tc, got)
		}
	}
}
