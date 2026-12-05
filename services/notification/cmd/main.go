package main

import (
	"context"
	"log"
	"sync"

	"github.com/msultan001/tbx-pattern/services/notification/internal/inbox"
	"github.com/redis/go-redis/v9"
)

func main() {
	var wg sync.WaitGroup
	redis := redis.NewClient(&redis.Options{
		Addr: "redis:6379",
	})

	consumer := inbox.NewConsumer(redis)
	wg.Add(1)
	go func() {
		if err := consumer.Listen(context.Background()); err != nil {
			log.Println("some error:", err)
			return
		}
	}()
	wg.Wait()

}
