// Package cachelayer puts up to two caches in front of a slow source: the
// memory of the process (L1) and Redis (L2). What neither has is loaded from
// the source (L3) once, however many goroutines ask for it at the same time.
//
// The hard part of such a stack is getting rid of old values. The rule here is
// that a value which was read before an invalidation is never stored after it,
// neither in the memory of any process nor in Redis. See the README for how
// this works and where it ends.
package cachelayer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/redis/go-redis/v9"
)

// ErrNotFound is returned by Get when no tier has the key. A loader returns it
// (or an error wrapping it) to say that the source has no such key.
var ErrNotFound = errors.New("cachelayer: not found")

// Loader fetches a value from the source. Its context has the values of the
// context of the first caller, and is cancelled when no caller waits any more.
type Loader func(ctx context.Context, key string) (any, error)

// Codec turns values into bytes and back. The cache keeps the slice that Marshal
// returns, so it must not be part of the value; Unmarshal must not keep the slice.
type Codec interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

type jsonCodec struct{}

func (jsonCodec) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (jsonCodec) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }

// Cache is a stack of tiers. Create it with New; it is safe for concurrent use.
type Cache struct {
	memory  *memory
	redis   *redisTier // nil without WithRedis
	load    Loader     // nil without WithLoader
	codec   Codec
	onError func(error)
	metrics metrics

	memoryTTL   time.Duration
	notFoundTTL time.Duration
}

type config struct {
	Cache
	capacity int
	client   *redis.Client
	prefix   string
	quiet    time.Duration // see redisTier.listen
	register func(*Cache)
}

// Option configures a Cache.
type Option func(*config)

// WithMemory keeps up to n values in this process and drops the least recently
// used one when there are more.
func WithMemory(n int) Option { return func(c *config) { c.capacity = n } }

// WithMemoryTTL limits how long a value stays in memory, whatever its own TTL.
// This bounds how old a value can get while the connection to Redis is broken
// and invalidations by other processes do not arrive. The default is a minute
// with Redis and no limit without; 0 means no limit.
func WithMemoryTTL(d time.Duration) Option { return func(c *config) { c.memoryTTL = d } }

// WithRedis shares values through Redis. The client stays the property of the
// caller.
func WithRedis(client *redis.Client) Option { return func(c *config) { c.client = client } }

// WithPrefix sets the first part of all keys in Redis; the default is "cache".
// Caches with the same prefix share their values and invalidate each other.
func WithPrefix(prefix string) Option { return func(c *config) { c.prefix = prefix } }

// WithLoader sets the source of values that are in no cache.
func WithLoader(load Loader) Option { return func(c *config) { c.load = load } }

// WithNotFoundTTL also remembers for a while that the source does not have a
// key, so that asking for it again and again does not reach the source.
func WithNotFoundTTL(d time.Duration) Option { return func(c *config) { c.notFoundTTL = d } }

// WithCodec replaces JSON as the format in which values are kept.
func WithCodec(codec Codec) Option { return func(c *config) { c.codec = codec } }

// WithErrorHandler sets a function that is told about Redis errors during Get.
// They do not make Get fail as long as there is a loader.
func WithErrorHandler(f func(error)) Option { return func(c *config) { c.onError = f } }

// New creates a cache. It does not wait for Redis. Call Close when done.
func New(opts ...Option) *Cache {
	cfg := config{Cache: Cache{codec: jsonCodec{}, onError: func(error) {}, memoryTTL: -1}, prefix: "cache", quiet: 5 * time.Second}
	for _, o := range opts {
		o(&cfg)
	}
	c := &cfg.Cache
	c.memory = newMemory(max(cfg.capacity, 0))
	if c.memoryTTL < 0 {
		c.memoryTTL = 0
		if cfg.client != nil {
			c.memoryTTL = time.Minute
		}
	}
	if cfg.register != nil {
		cfg.register(c)
	}
	if cfg.client != nil {
		c.redis = newRedisTier(cfg.client, cfg.prefix)
		// Also without a memory tier: Gets must not join a load that began
		// before another process invalidated the key.
		if cfg.capacity > 0 || cfg.load != nil {
			c.redis.listen(c.memory, cfg.quiet)
		}
	}
	return c
}

// Close stops listening for invalidations and empties the memory tier for good,
// because it must not be used without them. It does not close the Redis client.
func (c *Cache) Close() {
	c.memory.disable()
	if c.redis != nil {
		c.redis.close()
	}
}

// Get returns the value of a key from the first tier that has it, and fills
// the tiers above. The options apply to a value that had to be loaded.
//
// Every value goes through the codec, including one that was loaded just now.
// So a caller owns what it gets, and the first and the second Get of a key
// return the same.
func Get[T any](ctx context.Context, c *Cache, key string, opts ...SetOption) (T, error) {
	var value T
	data, err := c.get(ctx, key, opts)
	if err != nil {
		return value, err
	}
	err = c.codec.Unmarshal(data, &value)
	if err != nil && c.load != nil {
		// Probably written by a version of the program with another idea of T.
		// Replace it instead of failing until it expires.
		if c.Delete(ctx, key) == nil {
			if data, err = c.get(ctx, key, opts); err != nil {
				return *new(T), err
			}
			value = *new(T)
			err = c.codec.Unmarshal(data, &value)
		}
	}
	if err != nil {
		return *new(T), fmt.Errorf("cachelayer: decode %q as %T: %w", key, value, err)
	}
	return value, nil
}

// Set stores a value in all tiers. It does not write to the source.
//
// With Redis, the memory tier only forgets its old value and gets the new one
// with the next Get: of two concurrent Sets, Redis alone knows which was last.
func Set[T any](ctx context.Context, c *Cache, key string, value T, opts ...SetOption) error {
	p, err := newPolicy(opts)
	if err != nil {
		return err
	}
	data, err := c.codec.Marshal(value)
	if err != nil {
		return fmt.Errorf("cachelayer: encode %q: %w", key, err)
	}
	e := entry{key: key, data: data, tags: p.tags}
	if c.redis == nil {
		c.memory.set(c.expiring(e, p))
		return nil
	}
	defer c.memory.invalidate(key)
	defer c.metrics.time(tierL2, "set")()
	return c.redis.set(ctx, e, p)
}

// Delete removes a key from all tiers of all processes.
//
// When it returns an error, Redis could not be reached: other processes may
// still have the value.
func (c *Cache) Delete(ctx context.Context, key string) error {
	defer c.memory.invalidate(key) // after Redis, or it could be refilled from there
	if c.redis == nil {
		return nil
	}
	defer c.metrics.time(tierL2, "delete")()
	return c.redis.delete(ctx, key)
}

// DeleteByTag removes all keys with the tag, in the way Delete does. In Redis
// this takes the same small step whatever the number of keys; their values stay
// there, unusable, until they expire.
func (c *Cache) DeleteByTag(ctx context.Context, tag string) error {
	defer c.memory.invalidateTag(tag)
	if c.redis == nil {
		return nil
	}
	defer c.metrics.time(tierL2, "delete")()
	return c.redis.deleteTag(ctx, tag)
}

// Flush removes everything. That takes effect at once, but to free the memory of
// Redis it then looks through all keys of the database for those with the
// prefix, so it is not for everyday use.
func (c *Cache) Flush(ctx context.Context) error {
	defer c.memory.clear()
	if c.redis == nil {
		return nil
	}
	return c.redis.flush(ctx)
}

func (c *Cache) get(ctx context.Context, key string, opts []SetOption) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e, f, first := c.memory.getOrJoin(ctx, key)
	switch {
	case f == nil:
		c.metrics.hits[tierL1].Add(1)
		return c.answer(e)
	case first:
		go c.fly(f, key, opts)
	default:
		c.metrics.shared.Add(1)
	}
	if c.memory.enabled() {
		c.metrics.misses[tierL1].Add(1)
	}

	select {
	case <-f.done:
		if f.err != nil {
			return nil, f.err
		}
		return c.answer(f.entry)
	case <-ctx.Done():
		c.memory.leave(f)
		return nil, ctx.Err()
	}
}

func (c *Cache) answer(e entry) ([]byte, error) {
	if e.missing {
		c.metrics.notFound.Add(1)
		return nil, ErrNotFound
	}
	return e.data, nil
}

// fly does the work of a flight and lets those who wait for it go on.
func (c *Cache) fly(f *flight, key string, opts []SetOption) {
	var e entry
	keep := false
	err := errors.New("cachelayer: loader called runtime.Goexit")
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("cachelayer: loader panicked: %v\n%s", v, debug.Stack())
		}
		c.memory.land(f, e, err, keep)
	}()
	e, keep, err = c.fetch(f.ctx, key, opts)
}

// fetch asks Redis and then the source. keep tells whether the entry may go
// into the memory tier.
func (c *Cache) fetch(ctx context.Context, key string, opts []SetOption) (e entry, keep bool, err error) {
	p, err := newPolicy(opts)
	if err != nil {
		return e, false, err
	}

	var lease *lease
	if c.redis != nil {
		asked := time.Now()
		stop := c.metrics.time(tierL2, "get")
		found, err := c.redis.get(ctx, key, p.tags, c.load != nil)
		stop()
		switch {
		case ctx.Err() != nil:
			return e, false, ctx.Err()
		case err != nil && c.load == nil:
			c.redisFailed(err)
			return e, false, err
		case err != nil:
			c.redisFailed(err) // slower without Redis, but not broken
		case found.hit:
			c.metrics.hits[tierL2].Add(1)
			e = entry{key: key, data: found.data, missing: found.missing, tags: found.tags}
			return c.expiring(e, policy{ttl: found.ttl}, asked), !found.sliding, nil
		default:
			c.metrics.misses[tierL2].Add(1)
			lease = found.lease
		}
	}

	if c.load == nil {
		return entry{missing: true}, false, nil
	}
	stop := c.metrics.time(tierL3, "load")
	value, err := c.load(ctx, key)
	stop()
	e = entry{key: key, tags: p.tags}
	switch {
	case errors.Is(err, ErrNotFound):
		c.metrics.misses[tierL3].Add(1)
		e.missing = true
		if c.notFoundTTL <= 0 {
			return e, false, nil
		}
		p = policy{ttl: c.notFoundTTL, tags: p.tags}
	case err != nil:
		c.metrics.errors[tierL3].Add(1)
		return e, false, err
	default:
		c.metrics.hits[tierL3].Add(1)
		if e.data, err = c.codec.Marshal(value); err != nil {
			return e, false, fmt.Errorf("cachelayer: encode %q: %w", key, err)
		}
	}

	keep = true
	if lease != nil {
		stop := c.metrics.time(tierL2, "set")
		stored, err := c.redis.store(ctx, e, p, lease)
		stop()
		switch {
		case ctx.Err() != nil:
			return e, false, ctx.Err() // nobody waits any more; not a fault of Redis
		case err != nil:
			c.redisFailed(err)
		default:
			keep = stored
		}
	}
	// Reads of a sliding entry must be seen by all processes, so with Redis it
	// lives only there.
	keep = keep && (c.redis == nil || p.idle == 0)
	return c.expiring(e, p), keep, nil
}

func (c *Cache) redisFailed(err error) {
	c.metrics.errors[tierL2].Add(1)
	c.onError(err)
}

// expiring sets the times of an entry for the memory tier, counted from now or
// from a given time.
func (c *Cache) expiring(e entry, p policy, from ...time.Time) entry {
	now := time.Now()
	if len(from) > 0 {
		now = from[0]
	}
	e.idle = p.idle
	life := p.ttl
	if p.idle > 0 {
		life = p.limit
	}
	if c.memoryTTL > 0 && (life == 0 || life > c.memoryTTL) {
		life = c.memoryTTL
	}
	if life > 0 {
		e.deadline = now.Add(life)
	}
	e.touch(now)
	return e
}
