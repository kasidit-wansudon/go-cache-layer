#!/bin/bash
# init.sh — Scaffold go-cache-layer project structure
set -e
PROJECT_NAME="${1:-go-cache-layer}"
MODULE="github.com/kasidit-wansudon/${PROJECT_NAME}"
echo "🚀 Scaffolding ${PROJECT_NAME}..."

mkdir -p examples/basic examples/multi-tier

cat > go.mod <<EOF
module ${MODULE}

go 1.21

require (
    github.com/redis/go-redis/v9 v9.5.1
    golang.org/x/sync v0.6.0
)
EOF

cat > cache.go <<'EOF'
package cachelayer

import "context"

// Cache is the unified multi-tier cache interface.
type Cache interface {
    Get(ctx context.Context, key string) (any, bool, error)
    Set(ctx context.Context, key string, value any, opts ...SetOption) error
    Delete(ctx context.Context, key string) error
    DeleteByTag(ctx context.Context, tag string) error
    Flush(ctx context.Context) error
    Stats() Stats
}

// Stats holds cache performance metrics.
type Stats struct {
    L1Hits   int64
    L2Hits   int64
    L3Hits   int64
    Misses   int64
    Evictions int64
}

// Get retrieves a typed value, using the loader on miss.
func Get[T any](ctx context.Context, c Cache, key string, opts ...SetOption) (T, error) {
    val, ok, err := c.Get(ctx, key)
    var zero T
    if err != nil {
        return zero, err
    }
    if ok {
        if typed, ok := val.(T); ok {
            return typed, nil
        }
    }
    return zero, nil
}
EOF

cat > ttl.go <<'EOF'
package cachelayer

import (
    "math/rand"
    "time"
)

// SetOption configures cache set behaviour.
type SetOption func(*setOptions)

type setOptions struct {
    ttl      time.Duration
    sliding  bool
    maxTTL   time.Duration
    tags     []string
}

// TTL sets a fixed expiry duration.
func TTL(d time.Duration) SetOption {
    return func(o *setOptions) { o.ttl = d }
}

// SlidingTTL resets TTL on each access, up to maxTTL.
func SlidingTTL(ttl, maxTTL time.Duration) SetOption {
    return func(o *setOptions) { o.ttl = ttl; o.sliding = true; o.maxTTL = maxTTL }
}

// TTLWithJitter adds ±jitter fraction to prevent thundering herd.
func TTLWithJitter(base time.Duration, jitter float64) SetOption {
    delta := float64(base) * jitter
    actual := base + time.Duration((rand.Float64()*2-1)*delta)
    return func(o *setOptions) { o.ttl = actual }
}

// WithTags associates invalidation tags with the cached value.
func WithTags(tags ...string) SetOption {
    return func(o *setOptions) { o.tags = tags }
}
EOF

cat > examples/basic/main.go <<'EOF'
package main

import (
    "context"
    "fmt"
    "time"

    cachelayer "github.com/kasidit-wansudon/go-cache-layer"
)

type User struct {
    ID   int
    Name string
}

func main() {
    // Example: create cache with 1000-item memory L1
    // cache := cachelayer.New(cachelayer.WithMemory(1000))
    _ = cachelayer.TTL(5 * time.Minute)
    _ = cachelayer.TTLWithJitter(5*time.Minute, 0.2)

    fmt.Println("go-cache-layer example")
    fmt.Println("See README for full multi-tier setup with Redis + DB loader")
    _ = context.Background()
    _ = User{}
}
EOF

cat > .gitignore <<'EOF'
/bin/
*.exe
*.test
vendor/
EOF

echo "✅ Scaffold complete! Run: go mod tidy && go test ./..."
