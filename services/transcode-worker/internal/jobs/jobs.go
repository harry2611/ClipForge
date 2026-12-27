// Package jobs is a Postgres-backed queue in which workers hold jobs by lease.
package jobs

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	"github.com/harry2611/clipforge/pkg/kafka"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/pkg/telemetry"
)

//go:embed migrations/*.sql
var embedded embed.FS

// Migrations holds the goose migration files at its root.
var Migrations = func() fs.FS {
	sub, err := fs.Sub(embedded, "migrations")
	if err != nil {
		panic(err) // impossible: the directory is compiled in
	}
	return sub
}()

var (
	attempts = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "transcode_attempts_total", Help: "Finished attempts by result.",
	}, []string{"result"})
	readySeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "transcode_ready_seconds", Help: "Time from queueing a clip to its being ready, including waits and retries.",
		Buckets: []float64{2, 5, 10, 20, 30, 60, 120, 300, 600, 1800},
	})
)

func init() {
	// Start at zero: Prometheus cannot see an increase in a series it has
	// never seen, so an alert would miss the first one.
	for _, r := range []string{"done", "retry", "rejected", "dead", "lease_lost"} {
		attempts.WithLabelValues(r)
	}
}

// NewGauges reports the state of the queue. A job counts as waiting once it may
// run, so jobs in backoff are left out and jobs of dead workers are included.
func NewGauges(pool *pgxpool.Pool) *pg.Gauges {
	return pg.NewGauges(pool, `
		SELECT count(*) FILTER (WHERE due <= now())::float8,
		       count(*) FILTER (WHERE state = 'running' AND due > now())::float8,
		       greatest(extract(epoch FROM now() - min(due)), 0)::float8
		FROM (SELECT state, coalesce(lease_until, run_at) AS due FROM jobs WHERE state IN ('queued', 'running')) j`,
		[2]string{"transcode_jobs_waiting", "Jobs that could run now but are not running."},
		[2]string{"transcode_jobs_running", "Jobs held under a valid lease."},
		[2]string{"transcode_oldest_waiting_seconds", "How long the job at the front of the queue has waited."})
}

// ErrLeaseLost means another worker owns the job now, or it already ended. The
// caller must stop working on it and throw its output away.
var ErrLeaseLost = errors.New("job lease lost")

// PermanentError is a failure that retrying cannot fix.
type PermanentError struct {
	Reason string // safe to show to the user
	Err    error
}

func (e *PermanentError) Error() string { return fmt.Sprintf("%s: %v", e.Reason, e.Err) }
func (e *PermanentError) Unwrap() error { return e.Err }

// Job is one claimed attempt. ClipID and Attempt together identify the claim.
type Job struct {
	ClipID  uuid.UUID
	Attempt int
	Request *eventsv1.ClipRequested
	// Traceparent links the work to the request that asked for it.
	Traceparent string
}

type Store struct {
	Pool        *pgxpool.Pool
	WorkerID    string
	LeaseFor    time.Duration
	MaxAttempts int
	BackoffBase time.Duration
	BackoffMax  time.Duration
}

// Add queues a job for a ClipRequested payload. Adding a clip again does nothing.
func (s *Store) Add(ctx context.Context, payload []byte) error {
	var r eventsv1.ClipRequested
	if err := proto.Unmarshal(payload, &r); err != nil {
		return fmt.Errorf("%w: %w", kafka.ErrPoison, err)
	}
	id, err := uuid.Parse(r.GetClipId())
	if err != nil || r.GetSourceKey() == "" || r.GetStartMs() < 0 || r.GetEndMs() <= r.GetStartMs() {
		return fmt.Errorf("%w: invalid request for clip %q", kafka.ErrPoison, r.GetClipId())
	}
	_, err = s.Pool.Exec(ctx, `INSERT INTO jobs (clip_id, request, traceparent) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		id, payload, telemetry.Traceparent(ctx))
	if err != nil {
		return fmt.Errorf("add job: %w", err)
	}
	return nil
}

// statusEvent announces a change to clip-service. Versions rise with each
// attempt, and within one attempt the outcome outranks "processing".
func statusEvent(clipID uuid.UUID, attempt int, st clipv1.ClipStatus, outputPrefix, failureReason string) (outbox.Event, error) {
	version := int64(attempt) * 2
	if st != clipv1.ClipStatus_CLIP_STATUS_PROCESSING {
		version++
	}
	b, err := proto.Marshal(&eventsv1.ClipStatusChanged{
		ClipId: clipID.String(), Status: st, Version: version, OutputPrefix: outputPrefix, FailureReason: failureReason,
	})
	if err != nil {
		return outbox.Event{}, err
	}
	return newEvent(kafka.TopicClipStatus, clipID, b)
}

// deadLetterEvent copies the original request to the dead-letter topic.
func deadLetterEvent(clipID uuid.UUID, request []byte) (outbox.Event, error) {
	return newEvent(kafka.DeadLetter(kafka.TopicClipRequested), clipID, request)
}

func newEvent(topic string, clipID uuid.UUID, payload []byte) (outbox.Event, error) {
	id, err := uuid.NewV7()
	return outbox.Event{ID: id, Topic: topic, Key: clipID.String(), Payload: payload}, err
}
