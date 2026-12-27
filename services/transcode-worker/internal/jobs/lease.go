package jobs

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	"github.com/harry2611/clipforge/pkg/outbox"
	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/pkg/telemetry"
)

// genericReason is what users see for failures that are not their file's fault.
const genericReason = "processing failed"

// Claim leases the next runnable job for LeaseFor and announces PROCESSING. A
// job is runnable if it is queued and run_at has passed, or if it is running
// and its lease has expired, provided it has attempts left. Claim returns nil,
// nil when there is none.
func (s *Store) Claim(ctx context.Context) (*Job, error) {
	var claimed *Job
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		// SKIP LOCKED lets workers claim different jobs at once instead of
		// queueing for the same row. Jobs are independent, so unlike in the
		// outbox, order does not matter. The job due the longest goes first.
		j := Job{Request: &eventsv1.ClipRequested{}}
		var request []byte
		err := tx.QueryRow(ctx, `
			UPDATE jobs
			SET state = 'running', attempt = attempt + 1, worker_id = $1, lease_until = now() + $2::interval
			WHERE clip_id = (
				SELECT clip_id FROM jobs
				WHERE attempt < $3
				  AND ((state = 'queued' AND run_at <= now()) OR (state = 'running' AND lease_until < now()))
				ORDER BY coalesce(lease_until, run_at)
				LIMIT 1
				FOR UPDATE SKIP LOCKED)
			RETURNING clip_id, attempt, request, traceparent`,
			s.WorkerID, s.LeaseFor, s.MaxAttempts).Scan(&j.ClipID, &j.Attempt, &request, &j.Traceparent)
		if pg.IsNoRows(err) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := proto.Unmarshal(request, j.Request); err != nil {
			return fmt.Errorf("stored request for clip %s: %w", j.ClipID, err)
		}
		if err := announce(telemetry.WithTraceparent(ctx, j.Traceparent), tx, j.ClipID, j.Attempt, clipv1.ClipStatus_CLIP_STATUS_PROCESSING, "", ""); err != nil {
			return err
		}
		claimed = &j
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("claim job: %w", err) // the commit may have failed, so nothing is claimed
	}
	return claimed, nil
}

// Every update below matches on attempt, the fencing token. A worker whose job
// was reclaimed holds an old attempt, so its update matches no row. Checking
// worker_id instead would miss a worker that reclaimed its own expired job.

// Heartbeat extends the lease by LeaseFor from now, or returns ErrLeaseLost. A
// lease that expired but was not reclaimed can still be renewed: nobody else has
// started the job, so stopping would only waste the work done so far.
func (s *Store) Heartbeat(ctx context.Context, j *Job) error {
	tag, err := s.Pool.Exec(ctx, `
		UPDATE jobs SET lease_until = now() + $3::interval
		WHERE clip_id = $1 AND attempt = $2 AND state = 'running'`, j.ClipID, j.Attempt, s.LeaseFor)
	if err != nil {
		return fmt.Errorf("heartbeat: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Complete finishes the job and announces READY, or returns ErrLeaseLost.
func (s *Store) Complete(ctx context.Context, j *Job, outputPrefix string) error {
	var took float64
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			UPDATE jobs SET state = 'done', lease_until = NULL, output_prefix = $3, finished_at = now()
			WHERE clip_id = $1 AND attempt = $2 AND state = 'running'
			RETURNING extract(epoch FROM now() - created_at)::float8`, j.ClipID, j.Attempt, outputPrefix).Scan(&took)
		if pg.IsNoRows(err) {
			return ErrLeaseLost
		}
		if err != nil {
			return fmt.Errorf("complete job: %w", err)
		}
		return announce(ctx, tx, j.ClipID, j.Attempt, clipv1.ClipStatus_CLIP_STATUS_READY, outputPrefix, "")
	})
	if err == nil {
		readySeconds.Observe(took)
	}
	return count("done", err)
}

// Fail queues the job to run again after a backoff. If cause is a
// *PermanentError, or no attempts are left, the job goes dead instead: that
// announces FAILED and sends the request to the dead-letter topic. Fail returns
// ErrLeaseLost if the job is no longer ours.
func (s *Store) Fail(ctx context.Context, j *Job, cause error) error {
	permanent, isPermanent := errors.AsType[*PermanentError](cause)
	if !isPermanent && j.Attempt < s.MaxAttempts {
		tag, err := s.Pool.Exec(ctx, `
			UPDATE jobs SET state = 'queued', lease_until = NULL, last_error = $3, run_at = now() + $4::interval
			WHERE clip_id = $1 AND attempt = $2 AND state = 'running'`,
			j.ClipID, j.Attempt, cause.Error(), backoff(j.Attempt, s.BackoffBase, s.BackoffMax))
		if err != nil {
			return fmt.Errorf("requeue job: %w", err)
		}
		if tag.RowsAffected() == 0 {
			err = ErrLeaseLost
		}
		return count("retry", err)
	}

	result, reason := "dead", genericReason // the cause may hold internal details, so it stays in last_error
	if isPermanent {
		result, reason = "rejected", permanent.Reason // the file is at fault, not us
	}
	return count(result, pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		var request []byte
		err := tx.QueryRow(ctx, `
			UPDATE jobs SET state = 'dead', lease_until = NULL, last_error = $3, finished_at = now()
			WHERE clip_id = $1 AND attempt = $2 AND state = 'running'
			RETURNING request`, j.ClipID, j.Attempt, cause.Error()).Scan(&request)
		if pg.IsNoRows(err) {
			return ErrLeaseLost
		}
		if err != nil {
			return fmt.Errorf("fail job: %w", err)
		}
		return announceDead(ctx, tx, j.ClipID, j.Attempt, request, reason)
	}))
}

// FailExhausted makes dead every job whose lease expired on its last attempt,
// and reports how many. Without it, a job that crashes its worker every time
// would stay "running" forever.
func (s *Store) FailExhausted(ctx context.Context) (int, error) {
	type job struct {
		ClipID      uuid.UUID
		Attempt     int
		Request     []byte
		Traceparent string
	}
	var dead []job
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			UPDATE jobs
			SET state = 'dead', lease_until = NULL, last_error = 'lease expired on the last attempt', finished_at = now()
			WHERE state = 'running' AND lease_until < now() AND attempt >= $1
			RETURNING clip_id, attempt, request, traceparent`, s.MaxAttempts)
		if err != nil {
			return err
		}
		if dead, err = pgx.CollectRows(rows, pgx.RowToStructByPos[job]); err != nil {
			return err
		}
		for _, j := range dead {
			if err := announceDead(telemetry.WithTraceparent(ctx, j.Traceparent), tx, j.ClipID, j.Attempt, j.Request, genericReason); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("fail exhausted jobs: %w", err)
	}
	attempts.WithLabelValues("dead").Add(float64(len(dead)))
	return len(dead), nil
}

// count records how an attempt ended, if the outcome was saved.
func count(result string, err error) error {
	switch {
	case err == nil:
		attempts.WithLabelValues(result).Inc()
	case errors.Is(err, ErrLeaseLost):
		attempts.WithLabelValues("lease_lost").Inc()
	}
	return err
}

func announce(ctx context.Context, tx pgx.Tx, clipID uuid.UUID, attempt int, st clipv1.ClipStatus, outputPrefix, reason string) error {
	e, err := statusEvent(clipID, attempt, st, outputPrefix, reason)
	if err != nil {
		return err
	}
	return outbox.Enqueue(ctx, tx, e)
}

func announceDead(ctx context.Context, tx pgx.Tx, clipID uuid.UUID, attempt int, request []byte, reason string) error {
	if err := announce(ctx, tx, clipID, attempt, clipv1.ClipStatus_CLIP_STATUS_FAILED, "", reason); err != nil {
		return err
	}
	e, err := deadLetterEvent(clipID, request)
	if err != nil {
		return err
	}
	return outbox.Enqueue(ctx, tx, e)
}

// backoff returns how long to wait after the given attempt (1 or more) failed.
// The ceiling doubles from base each time, up to limit, and the result is
// random between half the ceiling and the ceiling. The randomness keeps jobs
// that failed together from all retrying at the same moment.
func backoff(attempt int, base, limit time.Duration) time.Duration {
	ceiling := base
	for i := 1; i < attempt && ceiling < limit; i++ { // stopping at limit avoids overflow
		ceiling *= 2
	}
	ceiling = min(ceiling, limit)
	return ceiling/2 + rand.N(ceiling/2+1)
}
