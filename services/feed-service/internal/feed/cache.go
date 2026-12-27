package feed

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	clipv1 "github.com/harry2611/clipforge/gen/clip/v1"
)

const cacheTTL = 5 * time.Minute

func cacheKey(clipID string) string   { return "feed:clip:" + clipID }
func versionKey(clipID string) string { return "feed:clipver:" + clipID }

// Cache is a cache-aside store of clip details: look in Redis, ask clip-service
// for what is missing, and save the answer. SetListed removes a clip's entry
// when it changes; the TTL is only a backstop.
type Cache struct {
	Redis *redis.Client
	Clips clipv1.ClipServiceClient
	Log   *slog.Logger
}

// store refuses a copy older than the latest change we know of. Without that, a
// reader could fetch a clip just before a change and save it just after the
// invalidation, which would leave the old version cached.
var store = redis.NewScript(`
local latest = tonumber(redis.call('GET', KEYS[2])) or 0
if tonumber(ARGV[2]) >= latest then redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3]) end
`)

// Get returns the clips that exist, by ID. If Redis fails it still answers, from
// clip-service.
func (c *Cache) Get(ctx context.Context, ids []string) (map[string]*clipv1.Clip, error) {
	out := make(map[string]*clipv1.Clip, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = cacheKey(id)
	}
	cached, err := c.Redis.MGet(ctx, keys...).Result()
	if err != nil {
		c.Log.WarnContext(ctx, "read clip cache", "error", err)
		cached = make([]any, len(ids))
	}
	var missing []string
	for i, v := range cached {
		clip := &clipv1.Clip{}
		if s, ok := v.(string); ok && proto.Unmarshal([]byte(s), clip) == nil {
			out[ids[i]] = clip
		} else {
			missing = append(missing, ids[i])
		}
	}
	if len(missing) == 0 {
		return out, nil
	}
	resp, err := c.Clips.BatchGetClips(ctx, &clipv1.BatchGetClipsRequest{Ids: missing})
	if err != nil {
		return nil, fmt.Errorf("get clips: %w", err)
	}
	pipe := c.Redis.Pipeline()
	for _, clip := range resp.GetClips() {
		out[clip.GetId()] = clip
		b, err := proto.Marshal(clip)
		if err != nil {
			return nil, err
		}
		// Eval, because a pipeline cannot fall back from a missing EVALSHA.
		store.Eval(ctx, pipe, []string{cacheKey(clip.GetId()), versionKey(clip.GetId())}, b, clip.GetVersion(), cacheTTL.Milliseconds())
	}
	if len(resp.GetClips()) > 0 {
		if _, err := pipe.Exec(ctx); ignoreNil(err) != nil {
			c.Log.WarnContext(ctx, "write clip cache", "error", err)
		}
	}
	return out, nil
}
