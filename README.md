# go-cache-layer

Multi-tier cache abstraction for Go. L1 (in-memory) → L2 (Redis) → L3 (DB loader) with singleflight stampede protection and Prometheus metrics.

[![Go Version](https://img.shields.io/badge/Go-1.21+-blue)](https://golang.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## Features

- Multi-tier: L1 memory → L2 Redis → L3 DB fallback
- Read-through and write-through patterns
- TTL strategies: fixed, sliding, random jitter
- Cache stampede protection via singleflight
- Tag-based invalidation
- Prometheus metrics: hit/miss ratio, eviction count
- Generics: typed `Get[T]` / `Set[T]`

## Architecture

```
Get(key)
  ├── L1 (memory) → HIT → return
  ├── L2 (Redis)  → HIT → populate L1 → return
  └── L3 (loader) → load from DB → populate L1+L2 → return
```

## Installation

```bash
go get github.com/kasidit-wansudon/go-cache-layer
```

## Quick Start

```go
cache := cachelayer.New(
    cachelayer.WithMemory(1000),
    cachelayer.WithRedis(redisClient),
    cachelayer.WithLoader(func(ctx context.Context, key string) (any, error) {
        return db.FindUser(ctx, key)
    }),
)

// Get (auto-fills from loader on miss)
user, err := cachelayer.Get[User](ctx, cache, "user:123",
    cachelayer.TTL(5*time.Minute),
)

// Set manually
cachelayer.Set(ctx, cache, "user:123", user, cachelayer.TTL(5*time.Minute))

// Delete
cache.Delete(ctx, "user:123")

// Delete by tag
cache.DeleteByTag(ctx, "user")
```

## TTL Strategies

```go
cachelayer.TTL(5 * time.Minute)                    // Fixed
cachelayer.SlidingTTL(5*time.Minute, 30*time.Minute) // Sliding (reset on access)
cachelayer.TTLWithJitter(5*time.Minute, 0.2)        // ±20% jitter
```

## API Reference

| Method | Description |
|--------|-------------|
| `Get[T](ctx, cache, key, ...opts)` | Get with type assertion |
| `Set(ctx, cache, key, val, ...opts)` | Set value |
| `Delete(ctx, key)` | Invalidate key |
| `DeleteByTag(ctx, tag)` | Invalidate all keys with tag |
| `Stats()` | Get hit/miss counters |
| `Flush(ctx)` | Clear all tiers |

## Prometheus Metrics

| Metric | Type | Labels |
|--------|------|--------|
| `cache_hits_total` | Counter | tier (l1/l2/l3) |
| `cache_misses_total` | Counter | tier |
| `cache_evictions_total` | Counter | tier |
| `cache_latency_seconds` | Histogram | tier, operation |

## Project Structure

```
go-cache-layer/
├── cache.go            # Cache interface + New()
├── memory.go           # L1: sync.Map + ristretto option
├── redis.go            # L2: Redis adapter
├── loader.go           # L3: loader function wrapper
├── singleflight.go     # Stampede protection
├── ttl.go              # TTL strategy implementations
├── tags.go             # Tag-based invalidation
├── metrics.go          # Prometheus integration
└── generics.go         # Typed Get[T]/Set[T]
```

## Related Projects

- [llm-gateway](https://github.com/kasidit-wansudon/llm-gateway) — response caching
- [go-config-vault](https://github.com/kasidit-wansudon/go-config-vault) — config caching

## License

MIT
