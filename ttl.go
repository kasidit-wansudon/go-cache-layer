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
