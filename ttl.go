package cachelayer

import (
	"errors"
	"math/rand/v2"
	"slices"
	"time"
)

// SetOption says how long a value is kept and how it can be invalidated. Get
// uses the options for a value that it had to load.
type SetOption func(*policy)

// policy is the sum of the options of one call.
type policy struct {
	ttl    time.Duration // 0 keeps the value until it is evicted or deleted
	jitter float64
	idle   time.Duration // for sliding expiry: time without access
	limit  time.Duration // for sliding expiry: total time, 0 for no limit
	tags   []string
}

// TTL keeps a value for a fixed time. Without any TTL option, and with TTL(0),
// a value does not expire.
func TTL(d time.Duration) SetOption {
	return func(p *policy) { p.ttl, p.jitter, p.idle, p.limit = d, 0, 0, 0 }
}

// SlidingTTL keeps a value until it has not been read for ttl, but no longer
// than maxTTL altogether. With a maxTTL of 0 there is no such limit.
func SlidingTTL(ttl, maxTTL time.Duration) SetOption {
	return func(p *policy) { p.ttl, p.jitter, p.idle, p.limit = 0, 0, max(ttl, 1), maxTTL }
}

// TTLWithJitter varies the TTL of each value by up to ±jitter, a fraction
// between 0 and 1, so that values stored together do not expire together.
func TTLWithJitter(base time.Duration, jitter float64) SetOption {
	return func(p *policy) { p.ttl, p.jitter, p.idle, p.limit = base, jitter, 0, 0 }
}

// WithTags adds tags by which DeleteByTag can find the value.
func WithTags(tags ...string) SetOption {
	return func(p *policy) { p.tags = append(p.tags, tags...) }
}

func newPolicy(opts []SetOption) (policy, error) {
	var p policy
	for _, o := range opts {
		o(&p)
	}
	if p.ttl < 0 || p.limit < 0 {
		return p, errors.New("cachelayer: negative TTL")
	}
	if !(p.jitter >= 0 && p.jitter < 1) {
		return p, errors.New("cachelayer: jitter must be at least 0 and less than 1")
	}
	if p.jitter > 0 && p.ttl > 0 {
		// At least 1, because 0 would mean for ever.
		p.ttl = max(time.Duration(float64(p.ttl)*(1+p.jitter*(2*rand.Float64()-1))), 1)
	}
	if p.idle > 0 && p.limit > 0 {
		p.idle = min(p.idle, p.limit)
	}
	slices.Sort(p.tags)
	p.tags = slices.Compact(p.tags)
	return p, nil
}
