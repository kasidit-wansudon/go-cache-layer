package cachelayer

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
)

// Tests that only need a server use the one at REDIS_ADDR, if that is set, and
// else miniredis. Each test has its own prefix and removes what it has written;
// nothing else in that server is touched.

func dial(t *testing.T, addr string) *redis.Client {
	client := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	t.Cleanup(func() { client.Close() })
	return client
}

func server(t *testing.T) *redis.Client {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		return dial(t, miniredis.RunT(t).Addr())
	}
	client := dial(t, addr)
	t.Cleanup(func() {
		ctx := context.Background()
		for key := range client.Scan(ctx, 0, testPrefix(t)+"*", 1000).Iterator().Vals(ctx) {
			client.Del(ctx, key)
		}
	})
	return client
}

// process returns a cache as another process would have it. Those of one test
// share their prefix.
func process(t *testing.T, client *redis.Client, opts ...Option) *Cache {
	t.Helper()
	c := New(append([]Option{WithRedis(client), WithPrefix(testPrefix(t))}, opts...)...)
	t.Cleanup(c.Close)
	return c
}

func testPrefix(t *testing.T) string {
	return "cachelayer-test:" + strconv.Itoa(os.Getpid()) + ":" + strings.ReplaceAll(t.Name(), "/", ":")
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("never happened: ", what)
		}
	}
}

// connected waits until caches hear invalidations and are done with the first
// clearing of their memory.
func connected(t *testing.T, client *redis.Client, caches ...*Cache) {
	t.Helper()
	channel := testPrefix(t) + ":invalidate"
	eventually(t, "subscription", func() bool {
		return client.PubSubNumSub(t.Context(), channel).Val()[channel] == int64(len(caches))
	})
	for _, c := range caches {
		c.memory.set(entry{key: "probe"})
	}
	must(t, client.Publish(t.Context(), channel, msgKey+"probe").Err())
	eventually(t, "invalidation of the probe", func() bool {
		for _, c := range caches {
			if c.memory.size() > 0 {
				return false
			}
		}
		return true
	})
}

func TestValuesAreSharedThroughRedis(t *testing.T) {
	client, src := server(t), newSource("k", "v")
	a, b := process(t, client, WithLoader(src.load)), process(t, client, WithLoader(src.load), WithNotFoundTTL(time.Hour))
	want(t, a, "k", "v")
	want(t, b, "k", "v")
	wantMissing(t, b, "x")
	wantMissing(t, a, "x") // that it is missing is shared, too
	if src.count("k") != 1 || src.count("x") != 1 {
		t.Errorf("loads = %v, want one each", src.loads)
	}
	if s := b.Stats(); s.L2Hits != 1 || s.L2Misses != 1 || s.L3Hits != 0 || s.L3Misses != 1 {
		t.Errorf("stats = %+v", s)
	}
}

func TestInvalidationReachesTheMemoryOfOthers(t *testing.T) {
	client, src := server(t), newSource("k", "0")
	a := process(t, client, WithMemory(10), WithLoader(src.load))
	b := process(t, client, WithMemory(10), WithLoader(src.load))
	connected(t, client, a, b)
	version := 0
	for name, invalidate := range map[string]func(value string) error{
		"delete": func(string) error { return a.Delete(t.Context(), "k") },
		"tag":    func(string) error { return a.DeleteByTag(t.Context(), "tag") },
		"flush":  func(string) error { return a.Flush(t.Context()) },
		"set":    func(v string) error { return Set(t.Context(), a, "k", v, WithTags("tag")) },
	} {
		old := strconv.Itoa(version)
		hits := b.Stats().L1Hits
		eventually(t, "value in the memory of b", func() bool {
			want(t, b, "k", old, WithTags("tag"))
			return b.Stats().L1Hits > hits
		})
		version++
		src.write("k", strconv.Itoa(version))
		must(t, invalidate(strconv.Itoa(version)))
		want(t, a, "k", strconv.Itoa(version), WithTags("tag")) // at once
		eventually(t, name+" arriving at b", func() bool {
			v, err := Get[string](t.Context(), b, "k", WithTags("tag"))
			must(t, err)
			return v == strconv.Itoa(version)
		})
	}
}

// As TestInvalidationBeatsRunningLoad, with the load and the invalidation in
// different processes. Only Redis can prevent the damage here.
func TestInvalidationBeatsLoadInAnotherProcess(t *testing.T) {
	for name, invalidate := range map[string]func(context.Context, *Cache) error{
		"delete": func(ctx context.Context, c *Cache) error { return c.Delete(ctx, "k") },
		"tag":    func(ctx context.Context, c *Cache) error { return c.DeleteByTag(ctx, "tag") },
		"flush":  func(ctx context.Context, c *Cache) error { return c.Flush(ctx) },
		"set":    func(ctx context.Context, c *Cache) error { return Set(ctx, c, "k", "new") },
		// The first step of a flush has to be enough: a value stored while it
		// searches Redis may escape the search.
		"epoch": func(ctx context.Context, c *Cache) error {
			return c.redis.drop(ctx, msgAll, c.redis.prefix+"epoch")
		},
	} {
		t.Run(name, func(t *testing.T) {
			client, src := server(t), newSource("k", "old")
			hasRead, goOn := make(chan struct{}), make(chan struct{})
			a := process(t, client, WithMemory(10), WithLoader(func(ctx context.Context, key string) (any, error) {
				v, err := src.load(ctx, key)
				if v == "old" {
					close(hasRead)
					<-goOn
				}
				return v, err
			}))
			b := process(t, client, WithLoader(src.load))
			connected(t, client, a, b)

			early := make(chan string)
			go func() {
				v, _ := Get[string](t.Context(), a, "k", WithTags("tag"))
				early <- v
			}()
			<-hasRead
			src.write("k", "new")
			must(t, invalidate(t.Context(), b))
			close(goOn)
			if v := <-early; v != "old" {
				t.Errorf("the early caller got %q", v)
			}
			want(t, b, "k", "new", WithTags("tag"))
			want(t, a, "k", "new", WithTags("tag"))
		})
	}
}

// A model check with real concurrency: the source counts up, and an older number
// must not be seen again after an invalidation: in Redis and in the process that
// invalidated not at all, elsewhere not for long.
func TestNoStaleReadAfterInvalidation(t *testing.T) {
	client := server(t)
	var row atomic.Int64
	load := func(context.Context, string) (any, error) {
		n := row.Load()
		time.Sleep(time.Duration(rand.IntN(300)) * time.Microsecond)
		return n, nil
	}
	caches := []*Cache{
		process(t, client, WithLoader(load)),
		process(t, client, WithMemory(10), WithLoader(load)),
		process(t, client, WithMemory(10), WithLoader(load)),
	}
	ctx, tags := t.Context(), WithTags("tag")
	var writers, readers sync.WaitGroup
	stop := make(chan struct{})
	for _, c := range caches {
		for range 3 {
			readers.Go(func() { // provides loads that are under way
				for {
					select {
					case <-stop:
						return
					default:
						if _, err := Get[int64](ctx, c, "k", tags); err != nil {
							t.Error(err)
							return
						}
					}
				}
			})
		}
		inRedis := process(t, client) // sees what is stored there and nothing else
		writers.Go(func() {
			for i := range 150 {
				floor := row.Add(1)
				var err error
				if i%2 == 0 {
					err = c.Delete(ctx, "k")
				} else {
					err = c.DeleteByTag(ctx, "tag")
				}
				if err != nil {
					t.Error(err)
				}
				if got, err := Get[int64](ctx, inRedis, "k"); err == nil && got < floor || err != nil && !errors.Is(err, ErrNotFound) {
					t.Errorf("Redis has %d, %v after %d was written and the key invalidated", got, err, floor)
				}
				if got, err := Get[int64](ctx, c, "k", tags); err != nil || got < floor {
					t.Errorf("read %d, %v after %d was written and the key invalidated", got, err, floor)
				}
			}
		})
	}
	writers.Wait()
	close(stop)
	readers.Wait()
	for i, c := range caches {
		eventually(t, fmt.Sprintf("cache %d with the last value", i), func() bool {
			got, err := Get[int64](ctx, c, "k", tags)
			return err == nil && got == row.Load()
		})
	}
}

// The load runs in a, which has no memory tier. Once a has heard of the
// invalidation by b, new callers must not join it.
func TestOldLoadIsNotJoinedAfterInvalidationElsewhere(t *testing.T) {
	client, src := server(t), newSource("k", "old")
	hasRead, goOn := make(chan struct{}), make(chan struct{})
	a := process(t, client, WithLoader(func(ctx context.Context, key string) (any, error) {
		v, err := src.load(ctx, key)
		if v == "old" {
			close(hasRead)
			<-goOn
		}
		return v, err
	}))
	connected(t, client, a)
	early := make(chan string)
	go func() {
		v, _ := Get[string](t.Context(), a, "k")
		early <- v
	}()
	<-hasRead
	src.write("k", "new")
	must(t, process(t, client).Delete(t.Context(), "k"))
	eventually(t, "a load of the new value", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		v, err := Get[string](ctx, a, "k")
		return err == nil && v == "new"
	})
	close(goOn)
	if v := <-early; v != "old" {
		t.Errorf("the early caller got %q", v)
	}
}

// When the message about an invalidation does not arrive, Redis still refuses the
// value, and that has to count for the memory tier as well.
func TestValueRefusedByRedisIsNotKeptInMemory(t *testing.T) {
	client, src := server(t), newSource("k", "old")
	b := process(t, client)
	a := process(t, client, WithMemory(10), WithLoader(func(ctx context.Context, key string) (any, error) {
		v, err := src.load(ctx, key)
		if v == "old" {
			src.write(key, "new")
			if err := b.Delete(ctx, key); err != nil {
				t.Error(err)
			}
		}
		return v, err
	}))
	connected(t, client, a)
	a.redis.close()
	connected(t, client) // nobody
	want(t, a, "k", "old")
	want(t, a, "k", "new")
}

func TestExpiryInRedis(t *testing.T) {
	s := miniredis.RunT(t)
	now := time.Now()
	s.SetTime(now)
	pass := func(d time.Duration) {
		now = now.Add(d)
		s.SetTime(now)
		s.FastForward(d)
	}
	c := process(t, dial(t, s.Addr()))
	ctx := t.Context()

	must(t, Set(ctx, c, "fixed", "v", TTL(10*time.Second), WithTags("tag")))
	must(t, Set(ctx, c, "tiny", "v", TTL(1))) // must not become "for ever"
	must(t, Set(ctx, c, "sliding", "v", SlidingTTL(10*time.Second, 25*time.Second)))
	must(t, Set(ctx, c, "tagged for ever", "v", WithTags("tag")))
	must(t, Set(ctx, c, "tagged shortly", "v", TTL(time.Second), WithTags("tag")))
	must(t, Set(ctx, c, "tag2 shortly", "v", TTL(time.Second), WithTags("tag2")))
	must(t, Set(ctx, c, "tag2 longer", "v", TTL(9*time.Second), WithTags("tag2")))
	pass(8 * time.Second)
	want(t, c, "tag2 longer", "v") // tags must not go before the last value
	want(t, c, "fixed", "v")
	want(t, c, "sliding", "v")
	wantMissing(t, c, "tiny")
	pass(8 * time.Second)
	wantMissing(t, c, "fixed")
	want(t, c, "sliding", "v")
	pass(8 * time.Second)
	want(t, c, "sliding", "v") // at 24s
	pass(time.Second)
	wantMissing(t, c, "sliding") // 1s after the last read, but over the limit
	pass(1000 * time.Hour)
	want(t, c, "tagged for ever", "v") // its tag must live as long as it does
	must(t, c.DeleteByTag(ctx, "tag"))
	wantMissing(t, c, "tagged for ever")
}

// A tag nobody uses any more must not stay in Redis.
func TestTagsExpireWithTheirValues(t *testing.T) {
	s := miniredis.RunT(t)
	src := newSource("k", "v")
	c := process(t, dial(t, s.Addr()), WithLoader(src.load))
	want(t, c, "k", "v", TTL(time.Hour), WithTags("a", "b"))
	s.FastForward(time.Hour)
	for _, key := range s.Keys() {
		if !strings.HasSuffix(key, ":epoch") {
			t.Errorf("%s is still there", key)
		}
	}
}

func TestSlidingValueIsNotKeptInMemory(t *testing.T) {
	client := server(t)
	c := process(t, client, WithMemory(10), WithLoader(newSource("k", "v").load))
	connected(t, client, c)
	for range 3 {
		want(t, c, "k", "v", SlidingTTL(time.Minute, time.Hour))
	}
	if s := c.Stats(); s.L1Hits != 0 || s.L2Hits != 2 {
		t.Errorf("stats = %+v; reads from memory do not prolong the value for others", s)
	}
}

// Redis may evict any key when it runs out of memory. Forgetting a version must
// not bring back values that it had made invalid.
func TestLostVersionInvalidatesValues(t *testing.T) {
	for _, version := range []string{"t:tag", "epoch"} {
		client, src := server(t), newSource("k", "old")
		c := process(t, client, WithLoader(src.load))
		want(t, c, "k", "old", WithTags("tag"))
		src.write("k", "new")
		if n := client.Del(t.Context(), testPrefix(t)+":"+version).Val(); n != 1 {
			t.Fatalf("no %s in Redis", version)
		}
		want(t, c, "k", "new", WithTags("tag"))
		must(t, c.Delete(t.Context(), "k"))
	}
}

func TestReadingAVoidedValueFreesItsMemory(t *testing.T) {
	client := server(t)
	c := process(t, client)
	must(t, Set(t.Context(), c, "k", "v", WithTags("tag")))
	must(t, c.DeleteByTag(t.Context(), "tag"))
	wantMissing(t, c, "k")
	if n := client.Exists(t.Context(), testPrefix(t)+":v:k").Val(); n != 0 {
		t.Error("the voided value is still in Redis")
	}
}

type gobCodec struct{}

func (gobCodec) Marshal(v any) ([]byte, error) {
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(v)
	return b.Bytes(), err
}
func (gobCodec) Unmarshal(data []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(data)).Decode(v)
}

func TestOwnCodec(t *testing.T) {
	type point struct{ X, Y int }
	c := process(t, server(t), WithCodec(gobCodec{}))
	in := map[point]string{{1, 2}: "a"} // JSON cannot do this
	must(t, Set(t.Context(), c, "k", in))
	out, err := Get[map[point]string](t.Context(), c, "k")
	if err != nil || out[point{1, 2}] != "a" {
		t.Errorf("Get = %v, %v", out, err)
	}
}

func TestFlushOnlyTouchesItsOwnPrefix(t *testing.T) {
	client := server(t)
	base := testPrefix(t)
	mine := New(WithRedis(client), WithPrefix(base+"[a]*"))
	other := New(WithRedis(client), WithPrefix(base+"abc"))
	must(t, Set(t.Context(), other, "k", "v"))
	for i := range 1200 { // more than one batch
		must(t, Set(t.Context(), mine, strconv.Itoa(i), "v", TTL(time.Hour)))
	}
	must(t, mine.Flush(t.Context()))
	wantMissing(t, mine, "7")
	want(t, other, "k", "v")
	left := 0
	for key := range client.Scan(t.Context(), 0, "*", 1000).Iterator().Vals(t.Context()) {
		if strings.HasPrefix(key, base+"[a]*:v:") {
			left++
		}
	}
	if left != 0 {
		t.Errorf("%d values still use memory", left)
	}
}

func TestValueOfAnOldProgramVersionIsReplaced(t *testing.T) {
	client := server(t)
	old := process(t, client)
	c := process(t, client, WithLoader(func(context.Context, string) (any, error) { return user{Name: "Ann"}, nil }))
	must(t, Set(t.Context(), old, "k", "Ann"))
	for range 2 {
		if u, err := Get[user](t.Context(), c, "k"); err != nil || u.Name != "Ann" {
			t.Errorf("Get = %+v, %v", u, err)
		}
	}
	if _, err := Get[int](t.Context(), old, "k"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("err = %v; without a loader the mismatch must be reported", err)
	}
}

func TestRedisOutage(t *testing.T) {
	s := miniredis.RunT(t)
	client, src := dial(t, s.Addr()), newSource("k", "1", "other", "1")
	var reported atomic.Int32
	c := process(t, client, WithMemory(10), WithMemoryTTL(0), WithLoader(src.load),
		WithErrorHandler(func(error) { reported.Add(1) }))
	bare := process(t, client)
	connected(t, client, c)
	want(t, c, "k", "1")

	s.Close()
	want(t, c, "k", "1") // from memory
	want(t, c, "other", "1")
	if reported.Load() == 0 {
		t.Error("nobody was told that Redis is down")
	}
	if err := c.Delete(t.Context(), "k"); err == nil {
		t.Error("Delete succeeded although other processes cannot know")
	}
	if _, err := Get[string](t.Context(), bare, "k"); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("Get = %v; \"cannot say\" is not \"not found\"", err)
	}

	// Somebody else changes and invalidates "other" before c hears again.
	want(t, c, "other", "1")
	src.write("other", "2")
	s.FlushAll()
	must(t, s.Restart())
	eventually(t, "forgetting what may have been invalidated meanwhile", func() bool {
		v, err := Get[string](t.Context(), c, "other")
		return err == nil && v == "2"
	})
}

// A loader that ignores its context comes back when the caller has long gone. That
// must not look like an outage of Redis.
func TestImpatientCallerIsNotARedisError(t *testing.T) {
	var reported atomic.Int32
	returned := make(chan struct{})
	c := process(t, server(t), WithErrorHandler(func(error) { reported.Add(1) }),
		WithLoader(func(ctx context.Context, _ string) (any, error) {
			<-ctx.Done()
			defer close(returned)
			return "v", nil
		}))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := Get[string](ctx, c, "k"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Get = %v", err)
	}
	<-returned
	time.Sleep(50 * time.Millisecond) // for the attempt to store it
	if s := c.Stats(); s.Errors != 0 || reported.Load() != 0 {
		t.Errorf("%d errors reported, stats = %+v", reported.Load(), s)
	}
}

// A connection can die without a sound, for example in a firewall.
func TestSilentConnectionIsReplaced(t *testing.T) {
	const quiet = 50 * time.Millisecond
	s := miniredis.RunT(t)
	proxy := newProxy(t, s.Addr())
	client := dial(t, s.Addr())
	src := newSource("k", "1")
	far := redis.NewClient(&redis.Options{Addr: proxy.addr(), MaxRetries: -1, ReadTimeout: 100 * time.Millisecond})
	defer far.Close()
	c := process(t, far, WithMemory(10), WithMemoryTTL(0), WithLoader(src.load),
		func(c *config) { c.quiet = quiet })
	connected(t, client, c)
	time.Sleep(5 * quiet)
	if n := proxy.accepted.Load(); n > 1 {
		t.Fatalf("%d connections: an idle one was given up although it works", n)
	}
	want(t, c, "k", "1")

	proxy.freeze() // the connections so far; new ones work
	src.write("k", "2")
	must(t, process(t, client).Delete(t.Context(), "k"))
	eventually(t, "a new connection", func() bool {
		v, err := Get[string](t.Context(), c, "k")
		return err == nil && v == "2"
	})
}

type proxy struct {
	net.Listener
	accepted atomic.Int32
	mu       sync.Mutex
	frozen   *atomic.Bool
}

func newProxy(t *testing.T, target string) *proxy {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	t.Cleanup(func() { l.Close() })
	p := &proxy{Listener: l, frozen: new(atomic.Bool)}
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			p.accepted.Add(1)
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			p.mu.Lock()
			frozen := p.frozen
			p.mu.Unlock()
			go pump(in, out, frozen)
			go pump(out, in, frozen)
		}
	}()
	return p
}

func (p *proxy) addr() string { return p.Addr().String() }

func (p *proxy) freeze() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.frozen.Store(true)
	p.frozen = new(atomic.Bool)
}

func pump(from, to net.Conn, frozen *atomic.Bool) {
	defer from.Close()
	defer to.Close()
	buf := make([]byte, 4096)
	for {
		n, err := from.Read(buf)
		if err != nil {
			return
		}
		if frozen.Load() {
			io.Copy(io.Discard, from)
			return
		}
		if _, err := to.Write(buf[:n]); err != nil {
			return
		}
	}
}

func TestNewAndCloseDoNotWaitForRedis(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0") // accepts and never answers
	must(t, err)
	defer l.Close()
	start := time.Now()
	c := New(WithRedis(dial(t, l.Addr().String())), WithMemory(10))
	time.Sleep(20 * time.Millisecond)
	c.Close()
	if d := time.Since(start); d > time.Second {
		t.Errorf("took %v", d)
	}
}

func TestPrometheus(t *testing.T) {
	reg := prometheus.NewRegistry()
	named := func(name string) prometheus.Registerer {
		return prometheus.WrapRegistererWith(prometheus.Labels{"cache": name}, reg)
	}
	client, src := server(t), newSource("a", "1", "b", "1")
	c := process(t, client, WithMemory(1), WithLoader(src.load), WithMetrics(named("users")))
	connected(t, client, c)
	New(WithMetrics(named("orders"))) // a second cache in the same registry
	want(t, c, "a", "1")
	want(t, c, "a", "1")
	want(t, c, "b", "1") // pushes a out
	want(t, c, "a", "1")

	err := testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP cache_evictions_total Values pushed out of memory by others.
# TYPE cache_evictions_total counter
cache_evictions_total{cache="orders",tier="l1"} 0
cache_evictions_total{cache="users",tier="l1"} 2
# HELP cache_hits_total Values found, by tier.
# TYPE cache_hits_total counter
cache_hits_total{cache="orders",tier="l1"} 0
cache_hits_total{cache="orders",tier="l2"} 0
cache_hits_total{cache="orders",tier="l3"} 0
cache_hits_total{cache="users",tier="l1"} 1
cache_hits_total{cache="users",tier="l2"} 1
cache_hits_total{cache="users",tier="l3"} 2
`), "cache_evictions_total", "cache_hits_total")
	if err != nil {
		t.Error(err)
	}
	if n := testutil.CollectAndCount(c.metrics.latency); n != 3 { // l2 get, l2 set, l3 load
		t.Errorf("%d latency series, want 3", n)
	}
	if problems, err := testutil.GatherAndLint(reg); err != nil || len(problems) > 0 {
		t.Errorf("lint: %v %v", problems, err)
	}
}
