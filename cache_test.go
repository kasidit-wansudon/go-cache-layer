package cachelayer

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The tests in this file need no Redis. Those that depend on time run in a
// synctest bubble, where time is simulated and a goroutine left behind is a
// failure.

type user struct {
	Name  string
	Roles []string
}

// source stands for the database. It counts how often it is asked.
type source struct {
	mu    sync.Mutex
	rows  map[string]string
	loads map[string]int
}

func newSource(pairs ...string) *source {
	s := &source{rows: map[string]string{}, loads: map[string]int{}}
	for i := 0; i < len(pairs); i += 2 {
		s.rows[pairs[i]] = pairs[i+1]
	}
	return s
}

func (s *source) load(_ context.Context, key string) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loads[key]++
	v, ok := s.rows[key]
	if !ok {
		return nil, fmt.Errorf("row %s: %w", key, ErrNotFound)
	}
	return v, nil
}

func (s *source) write(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows[key] = value
}

func (s *source) count(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loads[key]
}

func want(t *testing.T, c *Cache, key, value string, opts ...SetOption) {
	t.Helper()
	got, err := Get[string](t.Context(), c, key, opts...)
	if err != nil || got != value {
		t.Errorf("Get(%s) = %q, %v; want %q", key, got, err, value)
	}
}

func wantMissing(t *testing.T, c *Cache, key string) {
	t.Helper()
	if got, err := Get[string](t.Context(), c, key); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get(%s) = %q, %v; want ErrNotFound", key, got, err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestManyCallersOneLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var loads atomic.Int32
		// Also without a memory tier: sharing a load is not storing it.
		for _, capacity := range []int{0, 10} {
			loads.Store(0)
			c := New(WithMemory(capacity), WithLoader(func(context.Context, string) (any, error) {
				loads.Add(1)
				time.Sleep(time.Second)
				return "v", nil
			}))
			var wg sync.WaitGroup
			for range 100 {
				wg.Go(func() { want(t, c, "k", "v") })
			}
			wg.Wait()
			if loads.Load() != 1 {
				t.Errorf("capacity %d: %d loads for 100 callers", capacity, loads.Load())
			}
			if s := c.Stats(); s.Shared != 99 {
				t.Errorf("capacity %d: stats = %+v, want 99 shared", capacity, s)
			}
		}
	})
}

func TestCallerThatGivesUpDoesNotHurtTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type trace struct{}
		var cancelled, loads atomic.Int32
		c := New(WithMemory(10), WithLoader(func(ctx context.Context, _ string) (any, error) {
			if loads.Add(1); ctx.Value(trace{}) != "id" {
				t.Error("the loader does not see the values of the caller's context")
			}
			select {
			case <-time.After(10 * time.Second):
				return "v", nil
			case <-ctx.Done():
				cancelled.Add(1)
				return nil, ctx.Err()
			}
		}))
		ask := func(patience time.Duration) error {
			ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), trace{}, "id"), patience)
			defer cancel()
			_, err := Get[string](ctx, c, "k")
			return err
		}
		var wg sync.WaitGroup
		wg.Go(func() { // starts the load
			if err := ask(time.Second); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("impatient caller got %v", err)
			}
		})
		synctest.Wait()
		wg.Go(func() {
			if err := ask(time.Minute); err != nil {
				t.Errorf("patient caller got %v", err)
			}
		})
		wg.Wait()
		if loads.Load() != 1 || cancelled.Load() != 0 {
			t.Errorf("%d loads, %d cancelled; want the first to go on", loads.Load(), cancelled.Load())
		}

		// When nobody is left, the load is cancelled, and it is not in the way
		// of the next caller.
		must(t, c.Delete(t.Context(), "k"))
		if err := ask(time.Second); !errors.Is(err, context.DeadlineExceeded) {
			t.Error(err)
		}
		if err := ask(time.Minute); err != nil {
			t.Errorf("caller after an abandoned load got %v", err)
		}
		if cancelled.Load() != 1 {
			t.Errorf("%d loads cancelled, want 1", cancelled.Load())
		}
	})
}

// The classic race: a load has read the old row, the row changes and the key is
// invalidated, and only then the load stores what it has read.
func TestInvalidationBeatsRunningLoad(t *testing.T) {
	for name, invalidate := range map[string]func(context.Context, *Cache) error{
		"delete": func(ctx context.Context, c *Cache) error { return c.Delete(ctx, "k") },
		"tag":    func(ctx context.Context, c *Cache) error { return c.DeleteByTag(ctx, "tag") },
		"flush":  func(ctx context.Context, c *Cache) error { return c.Flush(ctx) },
		"set":    func(ctx context.Context, c *Cache) error { return Set(ctx, c, "k", "new") },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				src := newSource("k", "old")
				c := New(WithMemory(10), WithLoader(func(ctx context.Context, key string) (any, error) {
					v, err := src.load(ctx, key)
					time.Sleep(time.Second) // on the way back from the database
					return v, err
				}))
				early := make(chan string)
				go func() {
					v, _ := Get[string](t.Context(), c, "k", WithTags("tag"))
					early <- v
				}()
				synctest.Wait()
				src.write("k", "new")
				must(t, invalidate(t.Context(), c))
				go func() { // must not join the old load
					v, _ := Get[string](t.Context(), c, "k", WithTags("tag"))
					early <- v
				}()
				if first, second := <-early, <-early; first+second != "oldnew" && first+second != "newold" {
					t.Errorf("got %q and %q, want old for the early and new for the late caller", first, second)
				}
				want(t, c, "k", "new")
			})
		})
	}
}

func TestFixedAndSlidingExpiry(t *testing.T) {
	for name, tc := range map[string]struct {
		opts []SetOption
		read time.Duration // time between reads
		want time.Duration // time of the first read that does not find it
	}{
		"fixed":            {[]SetOption{TTL(5 * time.Second)}, time.Second, 5 * time.Second},
		"sliding, idle":    {[]SetOption{SlidingTTL(5*time.Second, time.Hour)}, 6 * time.Second, 6 * time.Second},
		"sliding, in use":  {[]SetOption{SlidingTTL(5*time.Second, 20*time.Second)}, 2 * time.Second, 20 * time.Second},
		"last option wins": {[]SetOption{SlidingTTL(1, 1), TTL(4 * time.Second)}, time.Second, 4 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := New(WithMemory(10))
				must(t, Set(t.Context(), c, "k", "v", tc.opts...))
				start := time.Now()
				for {
					time.Sleep(tc.read)
					if _, err := Get[string](t.Context(), c, "k"); err != nil {
						break
					}
				}
				if got := time.Since(start); got != tc.want {
					t.Errorf("gone after %v, want %v", got, tc.want)
				}
			})
		})
	}
}

func TestMemoryTTLLimitsEveryValue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := newSource("a", "1", "b", "1")
		c := New(WithMemory(10), WithMemoryTTL(time.Minute), WithLoader(src.load))
		want(t, c, "a", "1") // no TTL at all
		want(t, c, "b", "1", SlidingTTL(50*time.Second, 0))
		src.write("a", "2")
		src.write("b", "2")
		time.Sleep(40 * time.Second)
		want(t, c, "a", "1")
		want(t, c, "b", "1")
		time.Sleep(20 * time.Second)
		want(t, c, "a", "2")
		want(t, c, "b", "2")
	})
}

func TestJitterStaysInItsRange(t *testing.T) {
	low, high := time.Hour, time.Duration(0)
	for range 10000 {
		p, err := newPolicy([]SetOption{TTLWithJitter(time.Minute, 0.2)})
		must(t, err)
		low, high = min(low, p.ttl), max(high, p.ttl)
	}
	if low < 48*time.Second || low > 49*time.Second || high > 72*time.Second || high < 71*time.Second {
		t.Errorf("TTLs between %v and %v, want about 48s to 72s", low, high)
	}
	for range 100 {
		if p, _ := newPolicy([]SetOption{TTLWithJitter(1, 0.9)}); p.ttl < 1 {
			t.Fatal("a very short TTL became none at all")
		}
	}
	for _, bad := range []SetOption{TTL(-1), TTLWithJitter(1, 1), TTLWithJitter(1, -0.1), SlidingTTL(1, -1)} {
		if err := Set(t.Context(), New(WithMemory(1)), "k", 1, bad); err == nil {
			t.Error("a senseless TTL was accepted")
		}
	}
}

func TestLeastRecentlyUsedGoesFirst(t *testing.T) {
	c := New(WithMemory(3))
	for _, k := range []string{"a", "b", "c"} {
		must(t, Set(t.Context(), c, k, k, WithTags("all")))
	}
	want(t, c, "a", "a")
	must(t, Set(t.Context(), c, "c", "c2")) // replaces, evicts nothing
	must(t, Set(t.Context(), c, "d", "d"))
	wantMissing(t, c, "b")
	want(t, c, "a", "a")
	want(t, c, "c", "c2")
	if s := c.Stats(); s.Evictions != 1 || s.Entries != 3 {
		t.Errorf("stats = %+v, want 1 eviction, 3 entries", s)
	}
	must(t, c.DeleteByTag(t.Context(), "all"))
	wantMissing(t, c, "a")
	want(t, c, "c", "c2") // lost the tag when it was replaced
	c.memory.mu.Lock()
	defer c.memory.mu.Unlock()
	if len(c.memory.byTag) != 0 {
		t.Errorf("the index still has tags of values that are gone: %v", c.memory.byTag)
	}
}

func TestMissingKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := newSource()
		forgetful := New(WithMemory(10), WithLoader(src.load))
		wantMissing(t, forgetful, "x")
		wantMissing(t, forgetful, "x")
		if n := src.count("x"); n != 2 {
			t.Errorf("%d loads, want 2: misses are not kept by default", n)
		}

		c := New(WithMemory(10), WithLoader(src.load), WithNotFoundTTL(time.Second))
		wantMissing(t, c, "y")
		wantMissing(t, c, "y")
		if n := src.count("y"); n != 1 {
			t.Errorf("%d loads, want 1", n)
		}
		src.write("y", "born")
		wantMissing(t, c, "y")
		time.Sleep(time.Second)
		want(t, c, "y", "born")

		wantMissing(t, New(WithMemory(1)), "no loader")
	})
}

func TestLoaderFailures(t *testing.T) {
	down := errors.New("database down")
	behave := func() (any, error) { return nil, down }
	c := New(WithMemory(10), WithLoader(func(context.Context, string) (any, error) { return behave() }))
	get := func() error { _, err := Get[string](t.Context(), c, "k"); return err }

	if err := get(); !errors.Is(err, down) {
		t.Errorf("err = %v, want the loader's", err)
	}
	behave = func() (any, error) { panic("oops") }
	if err := get(); err == nil || !strings.Contains(err.Error(), "oops") || !strings.Contains(err.Error(), "cache_test.go") {
		t.Errorf("err = %v, want the panic with its stack", err)
	}
	behave = func() (any, error) { runtime.Goexit(); return nil, nil }
	if err := get(); err == nil {
		t.Error("a loader that never returned counts as success")
	}
	behave = func() (any, error) { return make(chan int), nil }
	if err := get(); err == nil {
		t.Error("a value that cannot be encoded was accepted")
	}
	behave = func() (any, error) { return 7, nil }
	if err := get(); err == nil {
		t.Error("a number was returned as a string")
	}
	behave = func() (any, error) { return "fine", nil }
	want(t, c, "k", "fine") // no failure was kept
}

func TestCallersCannotChangeTheCachedValue(t *testing.T) {
	original := user{"Ann", []string{"admin"}}
	c := New(WithMemory(10), WithLoader(func(context.Context, string) (any, error) { return original, nil }))
	for range 3 {
		u, err := Get[user](t.Context(), c, "k")
		must(t, err)
		if !slices.Equal(u.Roles, []string{"admin"}) {
			t.Fatalf("roles = %v, changed by an earlier caller", u.Roles)
		}
		u.Roles[0] = "nobody"
	}
}

func TestClosedCacheKeepsNothingInMemory(t *testing.T) {
	src := newSource("k", "v")
	c := New(WithMemory(10), WithLoader(src.load))
	want(t, c, "k", "v")
	c.Close()
	c.Close()
	want(t, c, "k", "v")
	want(t, c, "k", "v")
	if n := src.count("k"); n != 3 {
		t.Errorf("%d loads, want 3", n)
	}
}

func BenchmarkMemoryHit(b *testing.B) {
	c := New(WithMemory(10))
	if err := Set(b.Context(), c, "k", user{"Ann", []string{"admin"}}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := Get[user](context.Background(), c, "k"); err != nil {
				b.Error(err)
			}
		}
	})
}
