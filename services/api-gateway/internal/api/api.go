// Package api serves the public REST API.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	feedv1 "github.com/harry2611/clipforge/gen/feed/v1"
	uploadv1 "github.com/harry2611/clipforge/gen/upload/v1"
	"github.com/harry2611/clipforge/pkg/reqid"
	"github.com/harry2611/clipforge/pkg/telemetry"
	"github.com/harry2611/clipforge/services/api-gateway/internal/auth"
	"github.com/harry2611/clipforge/services/api-gateway/internal/live"
)

const (
	maxBody        = 64 << 10
	requestTimeout = 10 * time.Second
)

var (
	httpSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_request_duration_seconds", Help: "Time to answer API requests.",
		Buckets: []float64{.005, .01, .025, .05, .1, .2, .3, .5, 1, 2.5, 5, 10},
	}, []string{"method", "route", "code"})
	openStreams = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "live_streams_open", Help: "Browsers connected to /v1/events.",
	})
	limiterErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "rate_limiter_errors_total", Help: "Requests let through because the limiter could not be asked.",
	})
)

type API struct {
	Auth         *auth.Service
	Clips        clipv1.ClipServiceClient
	Uploads      uploadv1.UploadServiceClient
	Feed         feedv1.FeedServiceClient
	Limiter      Limiter
	Live         *live.Hub
	Closing      <-chan struct{} // closed at shutdown, to end open streams
	Ready        func(context.Context) error
	Log          *slog.Logger
	SecureCookie bool
	MediaBaseURL string // where browsers fetch finished clips, without a trailing slash
	ViewerKey    []byte // keys the hash that identifies viewers
	// ClientIPHeader names the header in which a trusted proxy puts the client's
	// address. Empty means clients connect directly.
	ClientIPHeader string
}

func (a *API) Routes() http.Handler {
	r := chi.NewRouter()
	r.Use(a.observe)
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusNotFound, "not_found", "no such route")
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
	})

	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	r.Get("/readyz", a.ready)

	// Outside the group below, whose time limit would cut the stream off.
	r.With(a.identify(true), a.limit(apiLimit)).Get("/v1/events", a.events)

	r.Route("/v1", func(r chi.Router) {
		r.Use(limitRequest)
		r.Group(func(r chi.Router) {
			r.Use(a.limit(credentialLimit))
			r.Post("/auth/signup", a.signup)
			r.Post("/auth/login", a.login)
		})
		r.Group(func(r chi.Router) {
			r.Use(a.identify(false), a.limit(apiLimit))
			r.Post("/auth/refresh", a.refresh)
			r.Post("/auth/logout", a.logout)
			r.Get("/clips/{id}", a.getClip)
			r.Post("/clips/{id}/views", a.recordView)
			r.Get("/feed/trending", a.trending)
			r.Get("/feed/recent", a.recent)
		})
		r.Group(func(r chi.Router) {
			r.Use(a.identify(true), a.limit(apiLimit))
			r.Get("/me", a.me)
			r.Post("/clips", a.createClip)
			r.Get("/clips", a.listClips)
			r.Patch("/clips/{id}", a.updateClip)
			r.Delete("/clips/{id}", a.deleteClip)

			r.Post("/uploads", a.createUpload)
			r.Get("/uploads/{id}", a.getUpload)
			r.Post("/uploads/{id}/parts", a.presignParts)
			r.Post("/uploads/{id}/complete", a.completeUpload)
			r.Get("/uploads/{id}/source", a.uploadSource)
			r.Delete("/uploads/{id}", a.abortUpload)
		})
	})
	return r
}

func (a *API) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.Ready(ctx); err != nil {
		a.Log.WarnContext(ctx, "not ready", "error", err)
		writeError(w, r, http.StatusServiceUnavailable, "unavailable", "not ready")
		return
	}
	w.WriteHeader(http.StatusOK)
}

// observe assigns the request ID, logs the outcome and recovers panics.
func (a *API) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := reqid.Ensure(r.Header.Get(reqid.Header))
		r = r.WithContext(reqid.With(r.Context(), id))
		w.Header().Set(reqid.Header, id)
		traced := strings.HasPrefix(r.URL.Path, "/v1/") && r.URL.Path != "/v1/events"
		var span trace.Span
		if traced { // a new trace: what outsiders send in traceparent is not trusted
			ctx, s := telemetry.Span(r.Context(), r.Method, trace.WithSpanKind(trace.SpanKindServer), trace.WithNewRoot())
			r, span = r.WithContext(ctx), s
		}
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		defer func() {
			if p := recover(); p != nil {
				if p == http.ErrAbortHandler {
					panic(p)
				}
				a.Log.ErrorContext(r.Context(), "panic", "panic", p, "stack", string(debug.Stack()))
				if ww.Status() == 0 {
					writeError(ww, r, http.StatusInternalServerError, "internal", "internal error")
				}
			}
			// The route pattern, not the path, to keep cardinality low.
			route, took := chi.RouteContext(r.Context()).RoutePattern(), time.Since(start)
			a.Log.InfoContext(r.Context(), "http", "method", r.Method, "route", route,
				"status", ww.Status(), "duration_ms", took.Milliseconds())
			if !traced {
				return // probes and long streams would distort the figures
			}
			if route == "" || strings.HasSuffix(route, "*") {
				route = "unmatched"
			}
			httpSeconds.WithLabelValues(knownMethod(r.Method), route, strconv.Itoa(ww.Status())).Observe(took.Seconds())
			span.SetName(r.Method + " " + route)
			span.SetAttributes(attribute.String("request.id", id), attribute.Int("http.response.status_code", ww.Status()))
			if ww.Status() >= 500 {
				span.SetStatus(otelcodes.Error, "")
			}
			span.End()
		}()
		next.ServeHTTP(ww, r)
	})
}

// knownMethod keeps made-up methods from creating new time series.
func knownMethod(m string) string {
	switch m {
	case http.MethodGet, http.MethodPost, http.MethodPatch, http.MethodDelete:
		return m
	}
	return "other"
}

func limitRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
		defer cancel()
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

type userKey struct{}

// identify reads the bearer token. A bad token is always rejected; a missing
// one only when required.
func (a *API) identify(required bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h := r.Header.Get("Authorization")
			if h == "" && !required {
				next.ServeHTTP(w, r)
				return
			}
			scheme, token, _ := strings.Cut(h, " ")
			id, err := a.Auth.Verify(token)
			if !strings.EqualFold(scheme, "Bearer") || err != nil {
				w.Header().Set("WWW-Authenticate", "Bearer")
				writeError(w, r, http.StatusUnauthorized, "unauthenticated", "missing or invalid access token")
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey{}, id)))
		})
	}
}

// userID returns the caller's ID, or "" when anonymous.
func userID(r *http.Request) string {
	if id, ok := r.Context().Value(userKey{}).(uuid.UUID); ok {
		return id.String()
	}
	return ""
}

func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	err := d.Decode(dst)
	if err == nil && !errors.Is(d.Decode(&struct{}{}), io.EOF) {
		err = errors.New("trailing data")
	}
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, r, http.StatusRequestEntityTooLarge, "too_large", "request body is too large")
		} else {
			writeError(w, r, http.StatusBadRequest, "invalid_json", "request body is not valid JSON for this endpoint")
		}
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v) // the client has gone; nothing to do
}

func writeError(w http.ResponseWriter, r *http.Request, httpCode int, code, msg string) {
	writeJSON(w, httpCode, map[string]any{"error": map[string]string{
		"code": code, "message": msg, "request_id": reqid.From(r.Context()),
	}})
}

// fail maps service errors to HTTP and hides anything unexpected.
func (a *API) fail(w http.ResponseWriter, r *http.Request, err error) {
	var invalid auth.ValidationError
	switch {
	case errors.As(err, &invalid):
		writeError(w, r, http.StatusBadRequest, "invalid_argument", invalid.Error())
		return
	case errors.Is(err, auth.ErrEmailTaken):
		writeError(w, r, http.StatusConflict, "email_taken", err.Error())
		return
	case errors.Is(err, auth.ErrInvalidCredentials):
		writeError(w, r, http.StatusUnauthorized, "invalid_credentials", err.Error())
		return
	case errors.Is(err, auth.ErrInvalidRefresh):
		writeError(w, r, http.StatusUnauthorized, "invalid_refresh_token", err.Error())
		return
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, r, http.StatusGatewayTimeout, "timeout", "request timed out")
		return
	}
	if s, ok := status.FromError(err); ok {
		switch s.Code() {
		case codes.InvalidArgument:
			writeError(w, r, http.StatusBadRequest, "invalid_argument", s.Message())
			return
		case codes.NotFound:
			writeError(w, r, http.StatusNotFound, "not_found", s.Message())
			return
		case codes.AlreadyExists:
			writeError(w, r, http.StatusConflict, "conflict", s.Message())
			return
		case codes.FailedPrecondition:
			writeError(w, r, http.StatusConflict, "failed_precondition", s.Message())
			return
		case codes.Unavailable:
			a.Log.ErrorContext(r.Context(), "downstream unavailable", "error", err)
			writeError(w, r, http.StatusServiceUnavailable, "unavailable", "try again shortly")
			return
		case codes.DeadlineExceeded:
			writeError(w, r, http.StatusGatewayTimeout, "timeout", "request timed out")
			return
		}
	}
	a.Log.ErrorContext(r.Context(), "request failed", "error", err)
	writeError(w, r, http.StatusInternalServerError, "internal", "internal error")
}
