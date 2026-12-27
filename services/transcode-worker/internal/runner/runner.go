// Package runner works through leased jobs with a pool of goroutines.
package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/harry2611/clipforge/pkg/telemetry"
	"github.com/harry2611/clipforge/services/transcode-worker/internal/jobs"
)

type Queue interface {
	Claim(context.Context) (*jobs.Job, error)
	Heartbeat(context.Context, *jobs.Job) error
	Complete(ctx context.Context, j *jobs.Job, outputPrefix string) error
	Fail(ctx context.Context, j *jobs.Job, cause error) error
	FailExhausted(context.Context) (int, error)
}

type Worker interface {
	// Work produces the clip and returns where it is stored.
	Work(context.Context, *jobs.Job) (outputPrefix string, err error)
	// Discard removes the output of an attempt that lost its lease.
	Discard(context.Context, *jobs.Job) error
}

type Runner struct {
	Queue       Queue
	Worker      Worker
	Log         *slog.Logger
	Concurrency int
	LeaseFor    time.Duration // must match the queue's
	Poll        time.Duration // how often to look for work when idle
	JobTimeout  time.Duration
	Grace       time.Duration // how long running jobs may take to finish at shutdown
}

var errShutdown = errors.New("worker is shutting down")

// Run works until ctx is done, then takes no new jobs and waits up to Grace for
// running ones. Any still unfinished are cancelled and queued to run again.
func (r *Runner) Run(ctx context.Context) {
	jobCtx, cancelJobs := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelJobs(nil)
	stopWatching := context.AfterFunc(ctx, func() {
		select {
		case <-time.After(r.Grace):
			cancelJobs(errShutdown)
		case <-jobCtx.Done():
		}
	})
	defer stopWatching()

	var wg sync.WaitGroup
	for range r.Concurrency {
		wg.Go(func() { r.loop(ctx, jobCtx) })
	}
	wg.Go(func() { r.reap(ctx) })
	wg.Wait()
}

func (r *Runner) loop(ctx, jobCtx context.Context) {
	for ctx.Err() == nil {
		// Noted before claiming, so our idea of the lease ends before the real one.
		claimed := time.Now()
		j, err := r.Queue.Claim(ctx)
		if err != nil && ctx.Err() == nil {
			r.Log.ErrorContext(ctx, "claim", "error", err)
		}
		if j != nil {
			r.handle(jobCtx, j, claimed)
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(r.Poll/2 + rand.N(r.Poll)): // jitter spreads replicas out
		}
	}
}

func (r *Runner) reap(ctx context.Context) {
	t := time.NewTicker(r.LeaseFor)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if n, err := r.Queue.FailExhausted(ctx); err != nil && ctx.Err() == nil {
			r.Log.ErrorContext(ctx, "fail exhausted jobs", "error", err)
		} else if n > 0 {
			r.Log.WarnContext(ctx, "jobs ran out of attempts", "count", n)
		}
	}
}

func (r *Runner) handle(parent context.Context, j *jobs.Job, claimed time.Time) {
	parent, span := telemetry.Span(telemetry.WithTraceparent(parent, j.Traceparent), "transcode",
		trace.WithAttributes(attribute.String("clip.id", j.ClipID.String()), attribute.Int("attempt", j.Attempt)))
	defer span.End()
	log := r.Log.With("clip_id", j.ClipID, "attempt", j.Attempt)
	start := time.Now()
	log.InfoContext(parent, "job started")

	// The heartbeat outlives the work, so the lease also covers reporting.
	ctx, cancel := context.WithCancelCause(parent)
	hbCtx, stopHeartbeat := context.WithCancel(context.WithoutCancel(parent))
	var hb sync.WaitGroup
	hb.Go(func() { r.heartbeat(hbCtx, j, claimed, cancel, log) })
	defer func() {
		stopHeartbeat()
		hb.Wait()
		cancel(nil)
	}()

	prefix, err := r.work(ctx, j)
	if cause := context.Cause(ctx); err != nil && cause != nil {
		err = cause // more useful than "signal: killed"
	}
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "attempt failed")
	}
	if !errors.Is(err, jobs.ErrLeaseLost) {
		workErr := err
		err = r.report(hbCtx, func(ctx context.Context) error {
			if workErr != nil {
				return r.Queue.Fail(ctx, j, workErr)
			}
			return r.Queue.Complete(ctx, j, prefix)
		})
		if err == nil {
			if workErr != nil {
				log.WarnContext(parent, "job failed", "error", workErr, "duration_ms", time.Since(start).Milliseconds())
			} else {
				log.InfoContext(parent, "job done", "duration_ms", time.Since(start).Milliseconds())
			}
			return
		}
	}
	if !errors.Is(err, jobs.ErrLeaseLost) {
		// We cannot tell whether the report was saved, so the output must stay.
		log.ErrorContext(parent, "could not report result; the lease will expire", "error", err)
		return
	}
	log.WarnContext(parent, "lease lost; discarding output")
	dctx, dcancel := context.WithTimeout(hbCtx, 30*time.Second)
	defer dcancel()
	if err := r.Worker.Discard(dctx, j); err != nil {
		log.WarnContext(parent, "discard output", "error", err)
	}
}

func (r *Runner) work(ctx context.Context, j *jobs.Job) (prefix string, err error) {
	ctx, cancel := context.WithTimeout(ctx, r.JobTimeout)
	defer cancel()
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v\n%s", p, debug.Stack())
		}
	}()
	return r.Worker.Work(ctx, j)
}

// report retries briefly, so a short database outage does not waste the work.
func (r *Runner) report(ctx context.Context, f func(context.Context) error) error {
	var err error
	for i := range 4 {
		if i > 0 {
			time.Sleep(r.LeaseFor / 20)
		}
		attempt, cancel := context.WithTimeout(ctx, r.LeaseFor/3)
		err = f(attempt)
		cancel()
		if err == nil || errors.Is(err, jobs.ErrLeaseLost) {
			return err
		}
	}
	return err
}

// heartbeat renews the lease and cancels the work if the lease is lost. If the
// queue is unreachable it gives up when the lease must have expired, because
// another worker may have the job by then.
func (r *Runner) heartbeat(ctx context.Context, j *jobs.Job, renewed time.Time, cancel context.CancelCauseFunc, log *slog.Logger) {
	t := time.NewTicker(r.LeaseFor / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		sent := time.Now()
		call, done := context.WithTimeout(ctx, r.LeaseFor/3)
		err := r.Queue.Heartbeat(call, j)
		done()
		switch {
		case err == nil:
			renewed = sent
		case ctx.Err() != nil:
			return
		case errors.Is(err, jobs.ErrLeaseLost) || time.Since(renewed) >= r.LeaseFor:
			cancel(jobs.ErrLeaseLost)
			return
		default:
			log.Warn("heartbeat", "error", err)
		}
	}
}
