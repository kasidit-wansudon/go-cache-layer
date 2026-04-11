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
