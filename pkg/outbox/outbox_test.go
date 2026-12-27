//go:build integration

package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/harry2611/clipforge/pkg/testpg"
)

// recorder remembers what it sent; hook runs first and may fail or delay a call.
type recorder struct {
	mu   sync.Mutex
	sent []Event
	hook func(call int) error
	call int
}

func (p *recorder) Publish(_ context.Context, events []Event) error {
	p.mu.Lock()
	p.call++
	call := p.call
	p.mu.Unlock()
	if p.hook != nil {
		if err := p.hook(call); err != nil {
			return err
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sent = append(p.sent, events...)
	return nil
}

func (p *recorder) keys() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, e := range p.sent {
		out = append(out, e.Key)
	}
	return out
}

func enqueue(t *testing.T, pool *pgxpool.Pool, from, to int) {
	t.Helper()
	err := pgx.BeginFunc(context.Background(), pool, func(tx pgx.Tx) error {
		for i := from; i < to; i++ {
			e := Event{ID: uuid.New(), Topic: "t", Key: fmt.Sprintf("%03d", i), Payload: []byte{byte(i)}}
			if err := Enqueue(context.Background(), tx, e); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestOutbox(t *testing.T) {
	pool := testpg.New(t, os.DirFS("testdata"))
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	relay := func(p Publisher, batch int) *Relay {
		return &Relay{Pool: pool, Publisher: p, Log: slog.New(slog.DiscardHandler), BatchSize: batch, Interval: 10 * time.Millisecond}
	}
	reset := func(t *testing.T) {
		t.Helper()
		if _, err := pool.Exec(ctx, "TRUNCATE outbox"); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("a rolled back transaction leaves no event", func(t *testing.T) {
		reset(t)
		boom := errors.New("boom")
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if err := Enqueue(ctx, tx, Event{ID: uuid.New(), Topic: "t", Key: "k", Payload: []byte("x")}); err != nil {
				return err
			}
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatal(err)
		}
		var n int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox").Scan(&n); err != nil || n != 0 {
			t.Fatalf("%d events, %v", n, err)
		}
	})

	t.Run("publishes in order, in batches, once", func(t *testing.T) {
		reset(t)
		enqueue(t, pool, 0, 5)
		p := &recorder{}
		for _, want := range []int{2, 2, 1, 0} {
			if n, err := relay(p, 2).RunOnce(ctx); err != nil || n != want {
				t.Fatalf("got %d, %v; want %d", n, err, want)
			}
		}
		if got := p.keys(); !slices.Equal(got, []string{"000", "001", "002", "003", "004"}) {
			t.Fatalf("sent %v", got)
		}
		if e := p.sent[3]; e.Topic != "t" || e.ID == uuid.Nil || !slices.Equal(e.Payload, []byte{3}) {
			t.Fatalf("event changed in transit: %+v", e)
		}
	})

	t.Run("a failed publish is retried", func(t *testing.T) {
		reset(t)
		enqueue(t, pool, 0, 3)
		p := &recorder{hook: func(call int) error {
			if call == 1 {
				return errors.New("broker down")
			}
			return nil
		}}
		if n, err := relay(p, 10).RunOnce(ctx); err == nil || n != 0 {
			t.Fatalf("got %d, %v; want the publish error", n, err)
		}
		if n, err := relay(p, 10).RunOnce(ctx); err != nil || n != 3 {
			t.Fatalf("retry: %d, %v", n, err)
		}
	})

	t.Run("a crash after publishing repeats the event, never loses it", func(t *testing.T) {
		reset(t)
		enqueue(t, pool, 0, 1)
		crash, die := context.WithCancel(ctx)
		defer die()
		p := &recorder{hook: func(call int) error {
			if call == 1 {
				die()
			}
			return nil
		}}
		if _, err := relay(p, 10).RunOnce(crash); err == nil {
			t.Fatal("want an error: the event could not be marked as published")
		}
		if n, err := relay(p, 10).RunOnce(ctx); err != nil || n != 1 {
			t.Fatalf("after restart: %d, %v", n, err)
		}
		if len(p.sent) != 2 || p.sent[0].ID != p.sent[1].ID {
			t.Fatalf("want the same event twice, got %v", p.sent)
		}
	})

	t.Run("concurrent relays neither duplicate nor reorder", func(t *testing.T) {
		reset(t)
		const total = 60
		enqueue(t, pool, 0, total)
		// The first batch is slow, so any relay allowed past it overtakes it.
		p := &recorder{hook: func(call int) error {
			if call == 1 {
				time.Sleep(200 * time.Millisecond)
			}
			return nil
		}}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for len(p.keys()) < total && ctx.Err() == nil {
					if _, err := relay(p, 7).RunOnce(ctx); err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		wg.Wait()
		got := p.keys()
		if len(got) != total {
			t.Fatalf("sent %d events, want %d", len(got), total)
		}
		if !slices.IsSorted(got) {
			t.Fatalf("out of order: %v", got)
		}
	})

	t.Run("Run survives errors and stops cleanly", func(t *testing.T) {
		reset(t)
		p := &recorder{hook: func(call int) error {
			if call <= 2 {
				return errors.New("broker down")
			}
			return nil
		}}
		rctx, stop := context.WithCancel(ctx)
		defer stop()
		done := make(chan error, 1)
		go func() { done <- relay(p, 10).Run(rctx) }()
		enqueue(t, pool, 0, 1)
		deadline := time.Now().Add(5 * time.Second)
		for pending := 1; pending > 0; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("event was never published")
			}
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE published_at IS NULL").Scan(&pending); err != nil {
				t.Fatal(err)
			}
		}
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Run returned %v after a clean stop", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not stop")
		}
	})
}
