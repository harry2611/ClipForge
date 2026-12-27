package runner

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"github.com/harry2611/clipforge/services/transcode-worker/internal/jobs"
)

// fake is an in-memory queue and worker.
type fake struct {
	mu        sync.Mutex
	queued    int
	running   int
	peak      int
	completed int
	discarded int
	failures  []error

	heartbeat   func() error
	completeErr []error
	work        func(context.Context) error
}

func (f *fake) Claim(context.Context) (*jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.queued == 0 {
		return nil, nil
	}
	f.queued--
	return &jobs.Job{ClipID: uuid.New(), Attempt: 1}, nil
}

func (f *fake) Heartbeat(context.Context, *jobs.Job) error {
	if f.heartbeat != nil {
		return f.heartbeat()
	}
	return nil
}

func (f *fake) Complete(context.Context, *jobs.Job, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.completeErr) > 0 {
		err := f.completeErr[0]
		f.completeErr = f.completeErr[1:]
		return err
	}
	f.completed++
	return nil
}

func (f *fake) Fail(_ context.Context, _ *jobs.Job, cause error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures = append(f.failures, cause)
	return nil
}

func (f *fake) FailExhausted(context.Context) (int, error) { return 0, nil }

func (f *fake) Work(ctx context.Context, _ *jobs.Job) (string, error) {
	f.mu.Lock()
	f.running++
	f.peak = max(f.peak, f.running)
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		f.running--
		f.mu.Unlock()
	}()
	return "out", f.work(ctx)
}

func (f *fake) Discard(context.Context, *jobs.Job) error { f.discarded++; return nil }

func takes(d time.Duration) func(context.Context) error {
	return func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
			return nil
		}
	}
}

// run stops the runner after d and returns how long it took in total. The
// clock is synctest's, so waiting costs no real time.
func run(f *fake, d time.Duration) time.Duration {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	start := time.Now()
	(&Runner{
		Queue: f, Worker: f, Log: slog.New(slog.DiscardHandler), Concurrency: 3,
		LeaseFor: 30 * time.Second, Poll: time.Second, JobTimeout: 10 * time.Minute, Grace: time.Minute,
	}).Run(ctx)
	return time.Since(start)
}

func TestConcurrencyIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{queued: 10, work: takes(5 * time.Second)}
		run(f, time.Minute)
		if f.completed != 10 || f.peak != 3 {
			t.Fatalf("completed %d, peak %d", f.completed, f.peak)
		}
	})
}

func TestShutdownFinishesRunningJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{queued: 10, work: takes(40 * time.Second)}
		run(f, time.Second)
		if f.completed != 3 || f.queued != 7 {
			t.Fatalf("completed %d, still queued %d", f.completed, f.queued)
		}
	})
}

func TestShutdownRequeuesJobsAfterGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{queued: 1, work: takes(time.Hour)}
		if d := run(f, time.Second); d > 62*time.Second {
			t.Errorf("shutdown took %v", d)
		}
		if len(f.failures) != 1 || !errors.Is(f.failures[0], errShutdown) {
			t.Fatalf("failures %v", f.failures)
		}
	})
}

func TestLostLeaseStopsWorkAndDiscards(t *testing.T) {
	for name, err := range map[string]error{"taken over": jobs.ErrLeaseLost, "queue unreachable": errors.New("down")} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var ran time.Duration
				f := &fake{queued: 1, heartbeat: func() error { return err }}
				f.work = func(ctx context.Context) error {
					start := time.Now()
					<-ctx.Done()
					ran = time.Since(start)
					return ctx.Err()
				}
				run(f, 2*time.Minute)
				if f.discarded != 1 || f.completed != 0 || len(f.failures) != 0 {
					t.Fatalf("discarded %d, completed %d, failures %v", f.discarded, f.completed, f.failures)
				}
				if ran > 30*time.Second {
					t.Errorf("worked for %v, past the lease", ran)
				}
			})
		})
	}
}

func TestReporting(t *testing.T) {
	down := errors.New("down")
	for name, tc := range map[string]struct {
		errs                 []error
		completed, discarded int
	}{
		"brief outage":                    {[]error{down, down}, 1, 0},
		"lost at the last moment":         {[]error{jobs.ErrLeaseLost}, 0, 1},
		"unknown outcome keeps the files": {[]error{down, down, down, down}, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &fake{queued: 1, work: takes(time.Second), completeErr: tc.errs}
				run(f, time.Minute)
				if f.completed != tc.completed || f.discarded != tc.discarded {
					t.Fatalf("completed %d, discarded %d", f.completed, f.discarded)
				}
			})
		})
	}
}

func TestPanicIsAFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{queued: 1, work: func(context.Context) error { panic("boom") }}
		run(f, time.Minute)
		if len(f.failures) != 1 {
			t.Fatalf("failures %v", f.failures)
		}
	})
}
