// Command basic runs two instances of a service, each with its own memory, on
// one Redis. Set REDIS_ADDR to use a real server; otherwise the example starts
// an in-memory stand-in.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	cachelayer "github.com/kasidit-wansudon/go-cache-layer"
)

type User struct {
	Name string
	Plan string
}

// database is slow and tells when it is asked.
type database struct{ rows sync.Map }

func (db *database) findUser(ctx context.Context, key string) (any, error) {
	fmt.Println("   database: reading", key)
	time.Sleep(50 * time.Millisecond)
	row, ok := db.rows.Load(key)
	if !ok {
		return nil, cachelayer.ErrNotFound
	}
	return row, nil
}

func main() {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		server, err := miniredis.Run()
		check(err)
		defer server.Close()
		addr = server.Addr()
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()

	db := &database{}
	db.rows.Store("user:123", User{"Ann", "free"})
	instance := func() *cachelayer.Cache {
		return cachelayer.New(
			cachelayer.WithMemory(1000),
			cachelayer.WithRedis(client),
			cachelayer.WithPrefix("cachelayer-example"),
			cachelayer.WithLoader(db.findUser),
			cachelayer.WithNotFoundTTL(10*time.Second),
		)
	}
	a, b := instance(), instance()
	defer a.Close()
	defer b.Close()
	ctx := context.Background()
	check(a.Flush(ctx))
	time.Sleep(100 * time.Millisecond) // until both listen; only to get the same output every time

	get := func(c *cachelayer.Cache, key string) User {
		user, err := cachelayer.Get[User](ctx, c, key,
			cachelayer.TTLWithJitter(5*time.Minute, 0.2), cachelayer.WithTags("users"))
		if !errors.Is(err, cachelayer.ErrNotFound) {
			check(err)
		}
		return user
	}

	fmt.Println("50 requests at once to instance a")
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() { get(a, "user:123") })
	}
	wg.Wait()

	fmt.Println("instance b:", get(b, "user:123"), "from Redis")
	fmt.Println("instance b:", get(b, "user:123"), "from its memory")

	fmt.Println("a user that does not exist, twice")
	get(a, "user:404")
	get(b, "user:404")

	fmt.Println("Ann upgrades; instance a invalidates all users")
	db.rows.Store("user:123", User{"Ann", "pro"}) // first the source, then the cache
	check(a.DeleteByTag(ctx, "users"))
	time.Sleep(50 * time.Millisecond) // the message to b is on its way
	fmt.Println("instance b:", get(b, "user:123"))

	fmt.Printf("a: %+v\nb: %+v\n", a.Stats(), b.Stats())
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
