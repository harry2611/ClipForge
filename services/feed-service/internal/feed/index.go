// Package feed ranks clips in Redis.
package feed

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	recentKey   = "feed:recent"   // clip ID by the time it became ready, in ms
	trendingKey = "feed:trending" // clip ID by score, see Index
	viewsKey    = "feed:views"    // clip ID to total views

	snapshotSize  = 500 // how deep the trending feed goes
	snapshotEvery = 30 * time.Second
	snapshotTTL   = 15 * time.Minute // how long someone can keep paging one snapshot
	seenTTL       = 24 * time.Hour
	versionTTL    = 10 * time.Minute // must outlast cacheTTL
)

// Index keeps the rankings.
//
// A view's weight halves every HalfLife. Rewriting every score as time passes
// would be costly, so scores use forward decay: rather than old views shrinking,
// new ones count for more. A view at time t weighs 2^(t/HalfLife). All scores
// age alike, so the order is right at any moment without touching idle clips.
//
// Those weights soon overflow a float, so the stored score is the base-2
// logarithm of their sum.
type Index struct {
	Redis    *redis.Client
	HalfLife time.Duration
}

func (x *Index) weight(t time.Time) string {
	return strconv.FormatFloat(float64(t.UnixMilli())/float64(x.HalfLife.Milliseconds()), 'g', -1, 64)
}

// KEYS: recent, trending, cached clip, latest version
// ARGV: clip ID, listed, ready time, weight, version, version TTL
var setListed = redis.NewScript(`
if ARGV[2] == '1' then
  redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
  -- A new clip starts as if it had one view, so it gets a chance to be seen. NX
  -- keeps the score of a clip that is already ranked.
  redis.call('ZADD', KEYS[2], 'NX', ARGV[4], ARGV[1])
else
  redis.call('ZREM', KEYS[1], ARGV[1])
  redis.call('ZREM', KEYS[2], ARGV[1])
end
redis.call('DEL', KEYS[3])
local latest = tonumber(redis.call('GET', KEYS[4])) or 0
redis.call('SET', KEYS[4], math.max(latest, tonumber(ARGV[5])), 'PX', ARGV[6])
`)

// SetListed adds a clip to the feeds or removes it, and drops its cached copy.
func (x *Index) SetListed(ctx context.Context, clipID string, version int64, listed bool, readyAt time.Time) error {
	flag := 0
	if listed {
		flag = 1
	}
	return ignoreNil(setListed.Run(ctx, x.Redis, []string{recentKey, trendingKey, cacheKey(clipID), versionKey(clipID)},
		clipID, flag, readyAt.UnixMilli(), x.weight(readyAt), version, versionTTL.Milliseconds()).Err())
}

// KEYS: trending, views, marker for this event
// ARGV: clip ID, weight, marker TTL
var addView = redis.NewScript(`
if not redis.call('SET', KEYS[3], 1, 'NX', 'PX', ARGV[3]) then return 0 end
local score = tonumber(redis.call('ZSCORE', KEYS[1], ARGV[1]) or nil)
if not score then return 0 end -- unlisted or deleted
local w = tonumber(ARGV[2])
local hi, lo = math.max(score, w), math.min(score, w)
-- log2(2^hi + 2^lo), arranged so that it cannot overflow
score = hi + math.log(1 + 2 ^ (lo - hi)) / math.log(2)
redis.call('ZADD', KEYS[1], string.format('%.17g', score), ARGV[1])
redis.call('HINCRBY', KEYS[2], ARGV[1], 1)
return 1
`)

// AddView counts one view. Events are delivered at least once, so the marker for
// eventID and the count change together: a repeated event does nothing.
func (x *Index) AddView(ctx context.Context, eventID, clipID string, at time.Time) error {
	return addView.Run(ctx, x.Redis, []string{trendingKey, viewsKey, "feed:seen:" + eventID},
		clipID, x.weight(at), seenTTL.Milliseconds()).Err()
}

// Views returns the total for each clip.
func (x *Index) Views(ctx context.Context, ids []string) (map[string]int64, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	vals, err := x.Redis.HMGet(ctx, viewsKey, ids...).Result()
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(ids))
	for i, v := range vals {
		if s, ok := v.(string); ok {
			if out[ids[i]], err = strconv.ParseInt(s, 10, 64); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// Recent returns a page of clip IDs, newest first, and the next cursor.
func (x *Index) Recent(ctx context.Context, cursor string, size int) ([]string, string, error) {
	c, err := parseCursor(cursor)
	if err != nil {
		return nil, "", err
	}
	return x.page(ctx, recentKey, c, size)
}

var snapshot = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) == 0 then
  redis.call('ZRANGESTORE', KEYS[2], KEYS[1], 0, ARGV[1], 'REV')
  redis.call('PEXPIRE', KEYS[2], ARGV[2])
end
`)

// Trending returns a page of clip IDs, best first, and the next cursor. Scores
// move all the time, so paging the live ranking would repeat and skip clips. The
// first page picks a snapshot, and its cursor keeps later pages on it.
func (x *Index) Trending(ctx context.Context, cursor string, size int) ([]string, string, error) {
	c, err := parseCursor(cursor)
	if err != nil {
		return nil, "", err
	}
	now := time.Now().UnixMilli() / snapshotEvery.Milliseconds()
	if age := now - c.snapshot; c.snapshot == 0 || age < 0 || age > int64(snapshotTTL/snapshotEvery) {
		// The first page, or a snapshot that has expired. In the second case,
		// carrying on from the same score in a new one is close enough.
		c.snapshot = now
	}
	key := fmt.Sprintf("%s:%d", trendingKey, c.snapshot)
	err = ignoreNil(snapshot.Run(ctx, x.Redis, []string{trendingKey, key}, snapshotSize-1, snapshotTTL.Milliseconds()).Err())
	if err != nil {
		return nil, "", err
	}
	return x.page(ctx, key, c, size)
}

// page reads size members after c, by descending score and then member.
func (x *Index) page(ctx context.Context, key string, c position, size int) ([]string, string, error) {
	var found []redis.Z
	top := "+inf"
	if c.member != "" {
		// Finish the members that share the last score seen; then go below it.
		score := formatScore(c.score)
		ties, err := x.Redis.ZRangeByScoreWithScores(ctx, key, &redis.ZRangeBy{Min: score, Max: score}).Result()
		if err != nil {
			return nil, "", err
		}
		slices.Reverse(ties)
		for _, z := range ties {
			if z.Member.(string) < c.member {
				found = append(found, z)
			}
		}
		top = "(" + score
	}
	// One extra shows whether another page exists.
	if need := size + 1 - len(found); need > 0 {
		rest, err := x.Redis.ZRevRangeByScoreWithScores(ctx, key, &redis.ZRangeBy{Min: "-inf", Max: top, Count: int64(need)}).Result()
		if err != nil {
			return nil, "", err
		}
		found = append(found, rest...)
	}
	next := ""
	if len(found) > size {
		found = found[:size]
		last := found[size-1]
		next = position{snapshot: c.snapshot, score: last.Score, member: last.Member.(string)}.String()
	}
	ids := make([]string, len(found))
	for i, z := range found {
		ids[i] = z.Member.(string)
	}
	return ids, next, nil
}

// position is where a page ended.
type position struct {
	snapshot int64 // trending only
	score    float64
	member   string
}

func (p position) String() string {
	return base64.RawURLEncoding.EncodeToString(fmt.Appendf(nil, "%d|%s|%s", p.snapshot, formatScore(p.score), p.member))
}

var errCursor = errors.New("invalid page token")

func parseCursor(s string) (position, error) {
	if s == "" {
		return position{}, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	f := strings.Split(string(b), "|")
	if err != nil || len(f) != 3 || len(f[2]) != 36 {
		return position{}, errCursor
	}
	snap, err1 := strconv.ParseInt(f[0], 10, 64)
	score, err2 := strconv.ParseFloat(f[1], 64)
	if err1 != nil || err2 != nil || math.IsNaN(score) || math.IsInf(score, 0) {
		return position{}, errCursor
	}
	return position{snap, score, f[2]}, nil
}

func formatScore(f float64) string { return strconv.FormatFloat(f, 'g', -1, 64) }

// ignoreNil hides the "nil reply" of scripts that return nothing.
func ignoreNil(err error) error {
	if errors.Is(err, redis.Nil) {
		return nil
	}
	return err
}
