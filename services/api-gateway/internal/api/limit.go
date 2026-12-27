package api

import (
	"context"
	"math"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"time"

	"github.com/harry2611/clipforge/pkg/ratelimit"
)

// Limiter is implemented by ratelimit.Limiter.
type Limiter interface {
	Allow(ctx context.Context, p ratelimit.Policy, key string) (ratelimit.Result, error)
}

var (
	// credentialLimit slows down password guessing and mass signups.
	credentialLimit = ratelimit.Policy{Name: "credentials", Rate: 10.0 / 60, Burst: 10}
	apiLimit        = ratelimit.Policy{Name: "api", Rate: 20, Burst: 60}
)

// limiterTimeout bounds what a slow Redis can add to each request.
const limiterTimeout = 100 * time.Millisecond

// limit applies p per user, or per client address for anonymous requests. It
// must run after identify. If Redis is down requests are let through: losing
// the limit for a while is better than losing the whole API.
func (a *API) limit(p ratelimit.Policy) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := "user:" + userID(r)
			if userID(r) == "" {
				key = "ip:" + a.clientIP(r)
			}
			ctx, cancel := context.WithTimeout(r.Context(), limiterTimeout)
			res, err := a.Limiter.Allow(ctx, p, key)
			cancel()
			if err != nil {
				if r.Context().Err() == nil {
					limiterErrors.Inc()
					a.Log.WarnContext(r.Context(), "rate limiter unavailable, allowing request", "error", err)
				}
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Set("X-RateLimit-Limit", strconv.Itoa(p.Burst))
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(res.Remaining))
			if !res.Allowed {
				w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(res.RetryAfter.Seconds()))))
				writeError(w, r, http.StatusTooManyRequests, "rate_limited", "too many requests; slow down")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// clientIP reads the configured proxy header, if any. Clients can send any
// header they like, so it must be one that our own proxy always overwrites.
func (a *API) clientIP(r *http.Request) string {
	raw := ""
	if a.ClientIPHeader != "" {
		raw = r.Header.Get(a.ClientIPHeader)
	}
	if raw == "" {
		raw, _, _ = net.SplitHostPort(r.RemoteAddr)
	}
	ip, err := netip.ParseAddr(raw)
	if err != nil {
		return "unknown"
	}
	ip = ip.Unmap()
	if ip.Is6() {
		// One IPv6 customer usually controls a whole /64.
		if p, err := ip.WithZone("").Prefix(64); err == nil {
			return p.String()
		}
	}
	return ip.String()
}
