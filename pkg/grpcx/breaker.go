package grpcx

import (
	"context"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	breakerOpen = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "circuit_breaker_open", Help: "1 while calls to a method are being refused.",
	}, []string{"method"})
	breakerRejected = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "circuit_breaker_rejected_total", Help: "Calls refused without being sent.",
	}, []string{"method"})
)

// BreakerConfig says when to stop calling a method that keeps failing.
type BreakerConfig struct {
	Window   time.Duration // failures are counted over this long
	MinCalls int           // fewer calls than this in a window prove nothing
	Ratio    float64       // share of failures that opens the circuit
	OpenFor  time.Duration // how long to refuse calls before trying one
}

var defaultBreaker = BreakerConfig{Window: 10 * time.Second, MinCalls: 10, Ratio: 0.5, OpenFor: 5 * time.Second}

// CircuitBreaker refuses calls to a method that has mostly been failing, so
// that callers get an answer at once and the other side can recover. After
// OpenFor one call is let through, and its outcome decides what happens next.
//
// Each method has its own circuit. One may fail because of something only it
// needs, such as Kafka, and must not take working methods down with it.
func CircuitBreaker(cfg BreakerConfig) grpc.UnaryClientInterceptor {
	var mu sync.Mutex
	circuits := map[string]*circuit{}
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		mu.Lock()
		c := circuits[method]
		if c == nil {
			c = &circuit{cfg: cfg, onChange: func(open bool) {
				v := 0.0
				if open {
					v = 1
				}
				breakerOpen.WithLabelValues(method).Set(v)
			}}
			c.onChange(false)
			circuits[method] = c
		}
		mu.Unlock()

		era, ok := c.allow(time.Now())
		if !ok {
			breakerRejected.WithLabelValues(method).Inc()
			return status.Errorf(codes.Unavailable, "circuit open for %s", method)
		}
		err := invoke(ctx, method, req, reply, cc, opts...)
		c.done(time.Now(), era, outcomeOf(ctx, err))
		return err
	}
}

type outcome int

const (
	success outcome = iota
	failure
	unknown // the caller gave up, which says nothing about the other side
)

func outcomeOf(ctx context.Context, err error) outcome {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded:
		return failure
	case codes.Canceled:
		if ctx.Err() != nil {
			return unknown
		}
	}
	return success // including errors such as NotFound: the service answered
}

type circuit struct {
	cfg      BreakerConfig
	onChange func(open bool)

	mu          sync.Mutex
	era         int // rises whenever the circuit opens or closes
	open        bool
	trying      bool // a trial call is under way
	retryAt     time.Time
	windowStart time.Time
	calls, bad  int
}

func (c *circuit) allow(now time.Time) (era int, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.open {
		if c.trying || now.Before(c.retryAt) {
			return 0, false
		}
		c.trying = true
	}
	return c.era, true
}

func (c *circuit) done(now time.Time, era int, o outcome) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if era != c.era {
		return // sent before the circuit last changed, so out of date
	}
	if c.open { // this was the trial
		c.trying = false
		switch o {
		case success:
			c.set(false)
		case failure:
			c.retryAt = now.Add(c.cfg.OpenFor)
		}
		return
	}
	if o == unknown {
		return
	}
	if now.Sub(c.windowStart) >= c.cfg.Window {
		c.windowStart, c.calls, c.bad = now, 0, 0
	}
	c.calls++
	if o == failure {
		c.bad++
	}
	if c.calls >= c.cfg.MinCalls && float64(c.bad) >= c.cfg.Ratio*float64(c.calls) {
		c.retryAt = now.Add(c.cfg.OpenFor)
		c.set(true)
	}
}

func (c *circuit) set(open bool) {
	c.era++
	c.open, c.calls, c.bad = open, 0, 0
	c.onChange(open)
}
