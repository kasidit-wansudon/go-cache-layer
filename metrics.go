package cachelayer

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	tierL1 = iota // memory
	tierL2        // Redis
	tierL3        // loader
)

var tierNames = [...]string{"l1", "l2", "l3"}

type metrics struct {
	hits, misses, errors [len(tierNames)]atomic.Int64
	shared, notFound     atomic.Int64
	latency              *prometheus.HistogramVec // nil without WithMetrics
}

// time starts a clock; the returned function stops it.
func (m *metrics) time(tier int, operation string) func() {
	if m.latency == nil {
		return func() {}
	}
	start := time.Now()
	return func() {
		m.latency.WithLabelValues(tierNames[tier], operation).Observe(time.Since(start).Seconds())
	}
}

// Stats are the counters since New.
type Stats struct {
	L1Hits, L1Misses int64
	L2Hits, L2Misses int64
	L3Hits, L3Misses int64 // values the loader returned, and ErrNotFound
	Shared           int64 // Gets that joined a fetch already going on
	NotFound         int64 // Gets answered with ErrNotFound
	Errors           int64 // failed Redis operations of Get, and failed loads
	Evictions        int64 // values pushed out of memory by others
	Entries          int   // values in memory now
}

// Stats returns the counters of this process.
func (c *Cache) Stats() Stats {
	m := &c.metrics
	return Stats{
		L1Hits: m.hits[tierL1].Load(), L1Misses: m.misses[tierL1].Load(),
		L2Hits: m.hits[tierL2].Load(), L2Misses: m.misses[tierL2].Load(),
		L3Hits: m.hits[tierL3].Load(), L3Misses: m.misses[tierL3].Load(),
		Shared:    m.shared.Load(),
		NotFound:  m.notFound.Load(),
		Errors:    m.errors[tierL2].Load() + m.errors[tierL3].Load(),
		Evictions: c.memory.evictions.Load(),
		Entries:   c.memory.size(),
	}
}

// WithMetrics registers the counters and a latency histogram with Prometheus.
// New panics if they are registered already; to have several caches in one
// registry, give each a label with prometheus.WrapRegistererWith.
func WithMetrics(reg prometheus.Registerer) Option {
	return func(c *config) {
		c.register = func(c *Cache) {
			c.metrics.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
				Name:    "cache_latency_seconds",
				Help:    "Duration of operations on Redis (l2) and of the loader (l3).",
				Buckets: prometheus.ExponentialBuckets(0.0001, 4, 10), // 0.1ms to 26s
			}, []string{"tier", "operation"})
			reg.MustRegister(c.metrics.latency, collector{c})
		}
	}
}

var (
	tierLabel     = []string{"tier"}
	hitsDesc      = prometheus.NewDesc("cache_hits_total", "Values found, by tier.", tierLabel, nil)
	missesDesc    = prometheus.NewDesc("cache_misses_total", "Values not found, by tier.", tierLabel, nil)
	errorsDesc    = prometheus.NewDesc("cache_errors_total", "Failed operations of Get, by tier.", tierLabel, nil)
	evictionsDesc = prometheus.NewDesc("cache_evictions_total", "Values pushed out of memory by others.", tierLabel, nil)
	sharedDesc    = prometheus.NewDesc("cache_shared_total", "Gets that joined a fetch already going on.", nil, nil)
	entriesDesc   = prometheus.NewDesc("cache_entries", "Values in memory.", nil, nil)
)

// collector reads the counters when Prometheus asks for them.
type collector struct{ cache *Cache }

func (collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{hitsDesc, missesDesc, errorsDesc, evictionsDesc, sharedDesc, entriesDesc} {
		ch <- d
	}
}

func (c collector) Collect(ch chan<- prometheus.Metric) {
	m := &c.cache.metrics
	count := func(d *prometheus.Desc, n int64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, float64(n), labels...)
	}
	for tier, name := range tierNames {
		count(hitsDesc, m.hits[tier].Load(), name)
		count(missesDesc, m.misses[tier].Load(), name)
		if tier != tierL1 {
			count(errorsDesc, m.errors[tier].Load(), name)
		}
	}
	count(evictionsDesc, c.cache.memory.evictions.Load(), tierNames[tierL1])
	count(sharedDesc, m.shared.Load())
	ch <- prometheus.MustNewConstMetric(entriesDesc, prometheus.GaugeValue, float64(c.cache.memory.size()))
}
