# go-cache-layer

Read-through caching for Go in two tiers: the memory of the process, then Redis,
then your loader. The point of this package is not the lookup, which is easy, but
getting rid of old values, which is not.

```
Get(key) ── L1 memory ── L2 Redis ── L3 loader (once, for all who wait)
```

## The race it is about

```
instance A   miss ── reads old row ─────────────────────── stores old row
instance B               writes new row ── deletes key
```

With a plain `GET`/`SET`, the old row is now cached, and nothing will remove it
until it expires. Here a miss hands out a *lease*. Deleting a key, a tag or
everything voids the leases concerned, and Redis refuses to store a value without
a valid one. So:

- a value read before an invalidation is never stored in Redis after it;
- once `Delete`, `DeleteByTag`, `Flush` or `Set` has returned without an error,
  the same `Cache` never returns an older value;
- other instances are told over pub/sub. Until the message arrives they may still
  answer from their memory or from a load that was already running.

Write to the source first and invalidate afterwards.

## Install

Needs Go 1.26 or newer. The Redis tier was tested with Redis 8.2.

```bash
go get github.com/kasidit-wansudon/go-cache-layer
```

## Quick start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	cachelayer "github.com/kasidit-wansudon/go-cache-layer"
	"github.com/redis/go-redis/v9"
)

type User struct{ Name string }

func main() {
	cache := cachelayer.New(
		cachelayer.WithMemory(1000), // values
		cachelayer.WithRedis(redis.NewClient(&redis.Options{Addr: "localhost:6379"})),
		cachelayer.WithLoader(func(ctx context.Context, key string) (any, error) {
			return User{Name: "Ann"}, nil // ask your database here
		}),
	)
	defer cache.Close()
	ctx := context.Background()

	user, err := cachelayer.Get[User](ctx, cache, "user:123",
		cachelayer.TTL(5*time.Minute), cachelayer.WithTags("users"))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(user.Name)

	// After changing the row:
	if err := cache.Delete(ctx, "user:123"); err != nil {
		log.Fatal(err)
	}
	// Or everything with a tag:
	if err := cache.DeleteByTag(ctx, "users"); err != nil {
		log.Fatal(err)
	}
}
```

Every tier is optional. To watch two instances share and invalidate values, no
Redis needed:

```bash
go run ./examples/basic
```

## Expiry

| option of `Get` and `Set` | the value goes |
|---|---|
| `TTL(5*time.Minute)` | after 5 minutes |
| `TTLWithJitter(5*time.Minute, 0.2)` | after 4 to 6 minutes, so that not everything expires together |
| `SlidingTTL(5*time.Minute, time.Hour)` | when nobody read it for 5 minutes, after an hour at the latest |
| none | when it is invalidated or pushed out |

With Redis, values with a sliding expiry are not kept in process memory: reads
there would not prolong them for the others.

A loader reports a missing row with `cachelayer.ErrNotFound`. Such answers are
only cached with `WithNotFoundTTL`.

## How it works

**Leases and versions.** Each tag has a random version string in Redis, and each
value remembers the versions of its tags. `DeleteByTag` deletes one version, and
all values that carry it are void, whether there are ten or a million. A version
that Redis evicts for lack of memory has the same effect, so losing one is safe.
Checking and storing happen in one Lua script.

**One load.** Concurrent `Get`s of a key in one process share a load. It goes on
as long as somebody waits for it, and its context is cancelled when the last
caller has given up. Several instances may each load a key at the same time.

**When Redis is down,** `Get` uses memory and the loader, and reports the failure
to `WithErrorHandler`. `Delete`, `DeleteByTag`, `Flush` and `Set` return an error,
because other instances may still have the old value. Without a connection no
invalidations arrive, so an instance clears its memory when it is connected
again, and until then keeps no value for longer than `WithMemoryTTL` (default: a
minute). Set short timeouts on the Redis client; `Get` waits for them.

## Metrics

`cache.Stats()` returns the counters. `WithMetrics(prometheus.DefaultRegisterer)`
exports them:

| | labels |
|---|---|
| `cache_hits_total`, `cache_misses_total` | `tier`: l1, l2, l3 |
| `cache_errors_total` | `tier`: l2, l3 |
| `cache_evictions_total` | `tier`: l1 |
| `cache_shared_total`, `cache_entries` | |
| `cache_latency_seconds` | `tier`: l2, l3; `operation` |

## Limits

- One Redis server. Not Redis Cluster: the scripts use keys that would lie on
  different nodes. A failover to a replica (not tested) can lose the last writes,
  and with them an invalidation.
- `Set` stores what you give it. If you read a row yourself and then `Set` it, you
  have the race from above again; let the loader do it.
- With Redis, a load that takes longer than five minutes is not stored.
- Values are kept encoded (JSON, or your `WithCodec`), also in memory. Each caller
  gets its own copy, and pays for decoding it.
- Memory is limited by the number of values, not by their size.
- Values voided by a tag use memory in Redis until they expire or are read, so
  give tagged values a TTL.

## Tests

```bash
go test -race ./...
REDIS_ADDR=127.0.0.1:6379 go test -race ./...   # against a real Redis
```

By default the tests start [miniredis](https://github.com/alicebob/miniredis), an
in-memory server that speaks the Redis protocol. Tests of expiry, outage and
reconnection always use it. The rest was also run against Redis 8.2. One of them
lets several caches write, invalidate and read concurrently, and fails when an
old value shows up where the promises above rule it out; others lose the message
or the connection on purpose.

## License

[MIT](LICENSE)
