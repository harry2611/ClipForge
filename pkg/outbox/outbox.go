// Package outbox publishes events reliably alongside database changes.
//
// Enqueue stores an event in the same transaction as the change it describes,
// and a Relay publishes stored events afterwards. See README.md.
package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/harry2611/clipforge/pkg/pg"
	"github.com/harry2611/clipforge/pkg/telemetry"
)

// relayLock is the advisory lock that a working relay holds. Advisory locks are
// scoped to one database, so each service's relays only compete with each other.
const relayLock = 0x6f7574626f78 // "outbox"

type Event struct {
	ID      uuid.UUID // lets consumers recognize repeats
	Topic   string
	Key     string // events with the same key must stay in order
	Payload []byte
	// Traceparent links the consumer's spans to the change. Enqueue sets it.
	Traceparent string
}

// Publisher sends events to the broker. It returns nil only once every event
// is durably stored there. After an error, any subset may have been sent.
type Publisher interface {
	Publish(ctx context.Context, events []Event) error
}

// Enqueue stores e as part of tx. It takes a transaction rather than a pool so
// that the event commits or rolls back together with the change it describes.
func Enqueue(ctx context.Context, tx pgx.Tx, e Event) error {
	_, err := tx.Exec(ctx, `INSERT INTO outbox (id, topic, key, payload, traceparent) VALUES ($1, $2, $3, $4, $5)`,
		e.ID, e.Topic, e.Key, e.Payload, telemetry.Traceparent(ctx))
	if err != nil {
		return fmt.Errorf("enqueue event: %w", err)
	}
	return nil
}

// NewGauges reports events that are waiting to be published. If the oldest keeps
// getting older, the relay or the broker is in trouble.
func NewGauges(pool *pgxpool.Pool) *pg.Gauges {
	return pg.NewGauges(pool, `
		SELECT count(*)::float8, coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
		FROM outbox WHERE published_at IS NULL`,
		[2]string{"outbox_pending", "Events waiting to be published."},
		[2]string{"outbox_oldest_pending_seconds", "Age of the oldest event waiting to be published."})
}

type Relay struct {
	Pool      *pgxpool.Pool
	Publisher Publisher
	Log       *slog.Logger
	BatchSize int
	Interval  time.Duration // how long to wait when there is nothing to send
}

// RunOnce publishes up to BatchSize pending events, oldest first, and reports
// how many it published. Several relays may call it at the same time: one works
// and the others return 0.
//
// Delivery is at least once. If the process dies after Publish but before the
// commit, the rows are still pending and are sent again with the same IDs.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	var published int
	err := pgx.BeginFunc(ctx, r.Pool, func(tx pgx.Tx) error {
		// One relay at a time keeps events in order. FOR UPDATE SKIP LOCKED
		// would let a second relay send later events before this one finishes.
		// Postgres frees this lock when the transaction ends, even if we crash.
		var locked bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, int64(relayLock)).Scan(&locked); err != nil {
			return fmt.Errorf("take relay lock: %w", err)
		}
		if !locked {
			return nil
		}

		seqs, events, err := r.pending(ctx, tx)
		if err != nil {
			return fmt.Errorf("read pending events: %w", err)
		}
		if len(events) == 0 {
			return nil
		}
		// Returning an error rolls back, which leaves the rows pending.
		if err := r.Publisher.Publish(ctx, events); err != nil {
			return fmt.Errorf("publish: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE seq = ANY($1)`, seqs); err != nil {
			return fmt.Errorf("mark published: %w", err)
		}
		published = len(events)
		return nil
	})
	if err != nil {
		return 0, err // the commit itself may have failed
	}
	return published, nil
}

// pending reads the whole batch before returning, because a transaction has a
// single connection and cannot run another query while rows are open.
func (r *Relay) pending(ctx context.Context, tx pgx.Tx) (seqs []int64, events []Event, err error) {
	rows, err := tx.Query(ctx, `
		SELECT seq, id, topic, key, payload, traceparent FROM outbox
		WHERE published_at IS NULL ORDER BY seq LIMIT $1`, r.BatchSize)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var seq int64
		var e Event
		if err := rows.Scan(&seq, &e.ID, &e.Topic, &e.Key, &e.Payload, &e.Traceparent); err != nil {
			return nil, nil, err
		}
		seqs, events = append(seqs, seq), append(events, e)
	}
	return seqs, events, rows.Err()
}

// Run calls RunOnce until ctx is done, then returns nil. Errors are logged and
// retried; they never stop the loop.
func (r *Relay) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		n, err := r.RunOnce(ctx)
		if err != nil && ctx.Err() == nil {
			r.Log.ErrorContext(ctx, "outbox relay", "error", err)
		}
		if err == nil && n == r.BatchSize {
			continue // a full batch suggests more are waiting
		}
		select {
		case <-ctx.Done(): // unlike time.Sleep, this ends the wait at once
		case <-time.After(r.Interval):
		}
	}
	return nil
}
