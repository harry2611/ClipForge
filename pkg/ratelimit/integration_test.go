//go:build integration

package ratelimit

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/harry2611/clipforge/pkg/testredis"
)

func TestLimiter(t *testing.T) {
	rdb := testredis.New(t)
	ctx := context.Background()
	l := &Limiter{Redis: rdb}
	allow := func(t *testing.T, p Policy, key string) Result {
		t.Helper()
		r, err := l.Allow(ctx, p, key)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}

	t.Run("concurrent callers never exceed the burst", func(t *testing.T) {
		p := Policy{Name: "burst", Rate: 0.01, Burst: 50}
		var allowed atomic.Int32
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				for range 20 {
					if r, err := l.Allow(ctx, p, "k"); err != nil {
						t.Error(err)
					} else if r.Allowed {
						allowed.Add(1)
					}
				}
			})
		}
		wg.Wait()
		if n := allowed.Load(); n != 50 {
			t.Fatalf("allowed %d of 400, want 50", n)
		}
	})

	t.Run("waiting RetryAfter is enough, and no more than one token accrues", func(t *testing.T) {
		p := Policy{Name: "refill", Rate: 5, Burst: 1}
		if r := allow(t, p, "k"); !r.Allowed || r.Remaining != 0 {
			t.Fatalf("first: %+v", r)
		}
		r := allow(t, p, "k")
		if r.Allowed || r.RetryAfter <= 0 || r.RetryAfter > 200*time.Millisecond {
			t.Fatalf("second: %+v", r)
		}
		time.Sleep(r.RetryAfter + 5*time.Millisecond)
		if r := allow(t, p, "k"); !r.Allowed {
			t.Fatalf("after waiting: %+v", r)
		}
		time.Sleep(600 * time.Millisecond) // time for three tokens, but the bucket holds one
		allow(t, p, "k")
		if r := allow(t, p, "k"); r.Allowed {
			t.Fatal("saved up more than the burst")
		}
	})

	t.Run("a slow trickle of refused calls does not stop refilling", func(t *testing.T) {
		p := Policy{Name: "trickle", Rate: 2, Burst: 1}
		allow(t, p, "k")
		for range 20 { // each gap earns a tenth of a token
			time.Sleep(50 * time.Millisecond)
			if allow(t, p, "k").Allowed {
				return
			}
		}
		t.Fatal("never refilled")
	})

	t.Run("keys and policies are independent, and idle buckets expire", func(t *testing.T) {
		p := Policy{Name: "a", Rate: 1, Burst: 1}
		allow(t, p, "x")
		if !allow(t, p, "y").Allowed || !allow(t, Policy{Name: "b", Rate: 1, Burst: 1}, "x").Allowed {
			t.Fatal("buckets are shared")
		}
		if ttl := rdb.PTTL(ctx, "ratelimit:a:x").Val(); ttl <= 0 || ttl > 2*time.Second {
			t.Fatalf("ttl %v", ttl)
		}
	})

	t.Run("a Redis failure is reported", func(t *testing.T) {
		done, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := l.Allow(done, Policy{Name: "a", Rate: 1, Burst: 1}, "x"); err == nil {
			t.Fatal("want an error")
		}
	})
}
