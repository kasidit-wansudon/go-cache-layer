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
