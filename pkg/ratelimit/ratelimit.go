// Package ratelimit is a token bucket shared by all replicas through Redis.
//
// A bucket holds up to Burst tokens and refills at Rate per second. A request
// takes one token, or is refused if there is none. So short bursts are fine,
// while the long-run average stays at Rate.
package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

type Policy struct {
	Name  string  // separates the buckets of different policies
	Rate  float64 // tokens added per second
	Burst int     // most tokens a bucket can hold
}

type Result struct {
	Allowed    bool
	Remaining  int
	RetryAfter time.Duration // when refused, how long until a token is available
}

type Limiter struct{ Redis redis.Scripter }

// take runs inside Redis because reading the bucket and writing it back must be
// one step. As separate commands, two gateways could both read the last token
// and both spend it.
//
// Nothing refills buckets in the background. Each call works out how many tokens
// have accrued since the last one, so an idle bucket costs nothing. The time
// comes from Redis, because the gateways' clocks may disagree.
//
// The number of tokens is kept as a string: Lua numbers returned to Redis are
// cut down to integers, which would lose fractions of a token.
var take = redis.NewScript(`
local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'at')
local tokens = tonumber(bucket[1]) or burst
local at = tonumber(bucket[2]) or now
-- max() guards against the clock stepping back after a failover.
tokens = math.min(burst, tokens + math.max(0, now - at) * rate / 1000)

local allowed, retry = 0, 0
if tokens >= 1 then
  allowed, tokens = 1, tokens - 1
else
  retry = math.ceil((1 - tokens) * 1000 / rate)
end

redis.call('HSET', KEYS[1], 'tokens', string.format('%.6f', tokens), 'at', math.max(now, at))
-- Once it would be full again, a bucket is the same as no bucket at all.
redis.call('PEXPIRE', KEYS[1], math.ceil(burst * 1000 / rate) + 1000)
return {allowed, math.floor(tokens), retry}
`)

// Allow takes a token from key's bucket. When Redis fails it returns an error
// and leaves the choice of letting the request through to the caller.
func (l *Limiter) Allow(ctx context.Context, p Policy, key string) (Result, error) {
	if p.Rate <= 0 || p.Burst < 1 {
		return Result{}, errors.New("ratelimit: policy needs a positive rate and burst")
	}
	v, err := take.Run(ctx, l.Redis, []string{"ratelimit:" + p.Name + ":" + key}, p.Rate, p.Burst).Int64Slice()
	if err != nil {
		return Result{}, fmt.Errorf("ratelimit: %w", err)
	}
	if len(v) != 3 {
		return Result{}, fmt.Errorf("ratelimit: unexpected reply %v", v)
	}
	return Result{Allowed: v[0] == 1, Remaining: int(v[1]), RetryAfter: time.Duration(v[2]) * time.Millisecond}, nil
}
