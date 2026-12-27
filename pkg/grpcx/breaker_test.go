package grpcx

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var testCfg = BreakerConfig{Window: 10 * time.Second, MinCalls: 4, Ratio: 0.5, OpenFor: 5 * time.Second}

// caller returns a function that makes one call whose result is err, and
// reports whether the call was sent.
func caller(cfg BreakerConfig) func(method string, err error) (sent bool) {
	b := CircuitBreaker(cfg)
	return func(method string, err error) (sent bool) {
		got := b(context.Background(), method, nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			sent = true
			return err
		})
		if sent && !errors.Is(got, err) || !sent && status.Code(got) != codes.Unavailable {
			panic(got)
		}
		return sent
	}
}

var (
	errDown     = status.Error(codes.Unavailable, "down")
	errNotFound = status.Error(codes.NotFound, "no such clip")
)

func TestBreakerOpensThenRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		call := caller(testCfg)
		for range 4 {
			if !call("/a", errDown) {
				t.Fatal("refused before there was enough evidence")
			}
		}
		if call("/a", nil) {
			t.Fatal("still sending calls after 4 failures")
		}
		if !call("/b", nil) {
			t.Fatal("one method's failures blocked another")
		}

		time.Sleep(testCfg.OpenFor)
		if !call("/a", errDown) {
			t.Fatal("no trial call")
		}
		if call("/a", nil) {
			t.Fatal("a failed trial must keep the circuit open")
		}
		time.Sleep(testCfg.OpenFor)
		for range 2 {
			if !call("/a", nil) {
				t.Fatal("a successful trial must close the circuit")
			}
		}
	})
}

func TestBreakerStaysClosed(t *testing.T) {
	for name, calls := range map[string][]error{
		"answers that are errors": {errNotFound, errNotFound, errNotFound, errNotFound, errNotFound},
		"mostly working":          {nil, nil, nil, errDown, nil, errDown, nil},
		"too few calls":           {errDown, errDown, errDown},
	} {
		t.Run(name, func(t *testing.T) {
			call := caller(testCfg)
			for _, err := range calls {
				call("/a", err)
			}
			if !call("/a", nil) {
				t.Fatal("circuit opened")
			}
		})
	}
	t.Run("failures long ago", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			call := caller(testCfg)
			for range 3 {
				call("/a", errDown)
			}
			time.Sleep(testCfg.Window)
			call("/a", errDown)
			if !call("/a", nil) {
				t.Fatal("circuit opened")
			}
		})
	})
}

func TestBreakerSendsOneTrial(t *testing.T) {
	now := time.Now()
	c := &circuit{cfg: testCfg, onChange: func(bool) {}}
	stale, _ := c.allow(now)
	for range 4 {
		era, _ := c.allow(now)
		c.done(now, era, failure)
	}
	now = now.Add(testCfg.OpenFor)
	trial, ok := c.allow(now)
	if !ok {
		t.Fatal("no trial")
	}
	if _, ok := c.allow(now); ok {
		t.Fatal("two trials at once")
	}
	c.done(now, stale, success)
	if _, ok := c.allow(now); ok {
		t.Fatal("a call from before the circuit opened closed it")
	}
	c.done(now, trial, unknown)
	if _, ok := c.allow(now); !ok {
		t.Fatal("a cancelled trial must make room for another")
	}
}
