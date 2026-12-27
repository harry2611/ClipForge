//go:build integration

package jobs

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
	eventsv1 "github.com/harry2611/clipforge/gen/events/v1"
	"github.com/harry2611/clipforge/pkg/telemetry"
	"github.com/harry2611/clipforge/pkg/testpg"
)

func TestBackoff(t *testing.T) {
	const base, limit = 100 * time.Millisecond, 2 * time.Second
	for attempt, ceiling := range map[int]time.Duration{1: base, 2: 2 * base, 4: 8 * base, 6: limit, 1000: limit} {
		seen := map[time.Duration]bool{}
		for range 200 {
			d := backoff(attempt, base, limit)
			if d < ceiling/2 || d > ceiling {
				t.Fatalf("attempt %d: %v is outside [%v, %v]", attempt, d, ceiling/2, ceiling)
			}
			seen[d] = true
		}
		if len(seen) < 10 {
			t.Errorf("attempt %d: no jitter", attempt)
		}
	}
}

func TestLeases(t *testing.T) {
	pool := testpg.New(t, Migrations)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	const lease = 400 * time.Millisecond
	worker := func(id string) *Store {
		return &Store{Pool: pool, WorkerID: id, LeaseFor: lease, MaxAttempts: 2, BackoffBase: 200 * time.Millisecond, BackoffMax: time.Second}
	}
	a, b := worker("a"), worker("b")

	add := func(t *testing.T) uuid.UUID {
		t.Helper()
		if _, err := pool.Exec(ctx, "TRUNCATE jobs, outbox"); err != nil {
			t.Fatal(err)
		}
		id := uuid.New()
		p, err := proto.Marshal(&eventsv1.ClipRequested{ClipId: id.String(), SourceKey: "s", EndMs: 5000})
		if err != nil {
			t.Fatal(err)
		}
		for range 2 { // the repeat must be ignored
			if err := a.Add(ctx, p); err != nil {
				t.Fatal(err)
			}
		}
		return id
	}
	claim := func(t *testing.T, s *Store) *Job {
		t.Helper()
		j, err := s.Claim(ctx)
		if err != nil || j == nil {
			t.Fatalf("claim: %v, %v", j, err)
		}
		return j
	}
	none := func(t *testing.T, s *Store) {
		t.Helper()
		if j, err := s.Claim(ctx); err != nil || j != nil {
			t.Fatalf("want nothing to claim, got %v, %v", j, err)
		}
	}
	// events returns the statuses announced so far and the number of dead letters.
	events := func(t *testing.T) (statuses []*eventsv1.ClipStatusChanged, dead int) {
		t.Helper()
		rows, err := pool.Query(ctx, "SELECT topic, payload FROM outbox ORDER BY seq")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var topic string
			var payload []byte
			if err := rows.Scan(&topic, &payload); err != nil {
				t.Fatal(err)
			}
			if topic == "clip.requested.dlq" {
				dead++
				continue
			}
			var e eventsv1.ClipStatusChanged
			if err := proto.Unmarshal(payload, &e); err != nil {
				t.Fatal(err)
			}
			statuses = append(statuses, &e)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return statuses, dead
	}
	last := func(t *testing.T, want clipv1.ClipStatus, wantDead int) *eventsv1.ClipStatusChanged {
		t.Helper()
		st, dead := events(t)
		if len(st) == 0 || st[len(st)-1].Status != want || dead != wantDead {
			t.Fatalf("events %v with %d dead letters; want last %v and %d", st, dead, want, wantDead)
		}
		return st[len(st)-1]
	}

	t.Run("only one worker gets a job", func(t *testing.T) {
		id := add(t)
		// Long enough that no lease can expire here, however slow the machine.
		// Any second claim is therefore a bug, not a reclaim.
		s := worker("a")
		s.LeaseFor = time.Minute
		var mu sync.Mutex
		var got []*Job
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				j, err := s.Claim(ctx)
				if err != nil {
					t.Error(err)
				}
				if j != nil {
					mu.Lock()
					got = append(got, j)
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		if len(got) != 1 || got[0].ClipID != id || got[0].Attempt != 1 || got[0].Request.GetSourceKey() != "s" {
			t.Fatalf("claims: %v", got)
		}
		last(t, clipv1.ClipStatus_CLIP_STATUS_PROCESSING, 0)
	})

	t.Run("completing announces READY once and ends the job", func(t *testing.T) {
		add(t)
		j := claim(t, a)
		if err := a.Complete(ctx, j, "out/1"); err != nil {
			t.Fatal(err)
		}
		if e := last(t, clipv1.ClipStatus_CLIP_STATUS_READY, 0); e.OutputPrefix != "out/1" {
			t.Fatalf("event %v", e)
		}
		if err := a.Complete(ctx, j, "out/1"); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("second complete: %v", err)
		}
		time.Sleep(lease + 100*time.Millisecond)
		none(t, b)
		if st, _ := events(t); len(st) != 2 {
			t.Fatalf("events %v", st)
		}
	})

	t.Run("heartbeats keep the lease", func(t *testing.T) {
		add(t)
		j := claim(t, a)
		for range 5 {
			time.Sleep(lease / 3)
			if err := a.Heartbeat(ctx, j); err != nil {
				t.Fatal(err)
			}
			none(t, b)
		}
	})

	t.Run("a crashed worker's job is reclaimed and its late calls are refused", func(t *testing.T) {
		add(t)
		old := claim(t, a)
		none(t, b)
		time.Sleep(lease + 100*time.Millisecond)
		current := claim(t, b)
		if current.Attempt != 2 {
			t.Fatalf("attempt %d", current.Attempt)
		}
		for name, err := range map[string]error{
			"heartbeat": a.Heartbeat(ctx, old), "complete": a.Complete(ctx, old, "out/1"), "fail": a.Fail(ctx, old, errors.New("x")),
		} {
			if !errors.Is(err, ErrLeaseLost) {
				t.Errorf("stale %s: %v", name, err)
			}
		}
		if err := b.Complete(ctx, current, "out/2"); err != nil {
			t.Fatal(err)
		}
		if e := last(t, clipv1.ClipStatus_CLIP_STATUS_READY, 0); e.OutputPrefix != "out/2" {
			t.Fatalf("event %v", e)
		}
	})

	t.Run("the attempt is the fence, even for the same worker", func(t *testing.T) {
		add(t)
		old := claim(t, a)
		time.Sleep(lease + 100*time.Millisecond)
		claim(t, a)
		if err := a.Complete(ctx, old, "out/1"); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("stale complete: %v", err)
		}
	})

	t.Run("failures back off, then go dead", func(t *testing.T) {
		add(t)
		if err := a.Fail(ctx, claim(t, a), errors.New("storage down")); err != nil {
			t.Fatal(err)
		}
		none(t, a) // still backing off
		last(t, clipv1.ClipStatus_CLIP_STATUS_PROCESSING, 0)
		time.Sleep(300 * time.Millisecond)
		if err := a.Fail(ctx, claim(t, a), errors.New("secret detail")); err != nil {
			t.Fatal(err)
		}
		if e := last(t, clipv1.ClipStatus_CLIP_STATUS_FAILED, 1); e.FailureReason == "" || e.FailureReason == "secret detail" {
			t.Fatalf("reason %q: say something, but do not leak internals", e.FailureReason)
		}
		time.Sleep(lease)
		none(t, a)
	})

	t.Run("a permanent failure is not retried", func(t *testing.T) {
		add(t)
		if err := a.Fail(ctx, claim(t, a), &PermanentError{Reason: "no video in the file", Err: errors.New("probe")}); err != nil {
			t.Fatal(err)
		}
		if e := last(t, clipv1.ClipStatus_CLIP_STATUS_FAILED, 1); e.FailureReason != "no video in the file" {
			t.Fatalf("reason %q", e.FailureReason)
		}
	})

	t.Run("a job that keeps killing its worker goes dead", func(t *testing.T) {
		add(t)
		claim(t, a)
		time.Sleep(lease + 100*time.Millisecond)
		if n, err := a.FailExhausted(ctx); err != nil || n != 0 {
			t.Fatalf("one attempt is left: %d, %v", n, err)
		}
		claim(t, a)
		if n, err := a.FailExhausted(ctx); err != nil || n != 0 {
			t.Fatalf("the last attempt is still running: %d, %v", n, err)
		}
		time.Sleep(lease + 100*time.Millisecond)
		none(t, a)
		if n, err := a.FailExhausted(ctx); err != nil || n != 1 {
			t.Fatalf("got %d, %v", n, err)
		}
		last(t, clipv1.ClipStatus_CLIP_STATUS_FAILED, 1)
	})

	t.Run("the trace of the request is kept", func(t *testing.T) {
		add(t)
		const parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
		id := uuid.New()
		p, err := proto.Marshal(&eventsv1.ClipRequested{ClipId: id.String(), SourceKey: "s", EndMs: 5000})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, "TRUNCATE jobs"); err != nil {
			t.Fatal(err)
		}
		if err := a.Add(telemetry.WithTraceparent(ctx, parent), p); err != nil {
			t.Fatal(err)
		}
		j := claim(t, a)
		var event string
		if err := pool.QueryRow(ctx, "SELECT traceparent FROM outbox").Scan(&event); err != nil {
			t.Fatal(err)
		}
		if j.Traceparent != parent || event != parent {
			t.Fatalf("job has %q and event has %q", j.Traceparent, event)
		}
	})

	t.Run("gauges", func(t *testing.T) {
		add(t)
		check := func(name string, want float64) {
			t.Helper()
			reg := prometheus.NewPedanticRegistry()
			reg.MustRegister(NewGauges(pool))
			families, err := reg.Gather()
			if err != nil || len(families) != 3 {
				t.Fatalf("got %d metrics, %v", len(families), err)
			}
			for _, f := range families {
				if got := f.GetMetric()[0].GetGauge().GetValue(); f.GetName() == name && got != want {
					t.Errorf("%s is %v, want %v", name, got, want)
				}
			}
		}
		check("transcode_jobs_waiting", 1)
		claim(t, a)
		check("transcode_jobs_waiting", 0)
		check("transcode_jobs_running", 1)
		time.Sleep(lease + 100*time.Millisecond) // the worker died
		check("transcode_jobs_waiting", 1)
		check("transcode_jobs_running", 0)
	})
}
