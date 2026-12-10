package main

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/msultan001/tbx-pattern/services/common/db"
	"github.com/msultan001/tbx-pattern/services/common/queue"
	"github.com/msultan001/tbx-pattern/services/notification/internal/inbox"
	"github.com/msultan001/tbx-pattern/services/notification/internal/repository"
	"github.com/msultan001/tbx-pattern/services/notification/internal/service"
	"github.com/redis/go-redis/v9"
)

func main() {
	var wg sync.WaitGroup
	redis := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:6379",
	})
	defer redis.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := redis.Ping(ctx).Err(); err != nil {
		log.Println("Redis connection failed: ", err)
		return
	}
	if err := queue.NewRedis(redis).CreateGroup(ctx); err != nil {
		log.Println("Redis consumer group creation failed: ", err)
		return
	}
	pg, err := pgxpool.New(context.Background(), "postgres://test:1234@localhost:5432/tbx?sslmode=disable")
	if err != nil {
		log.Println(err)
		return
	}
	// db := db.NewDB(pg)
	consumer := inbox.NewConsumer(redis)
	txmanager := db.NewTx(pg)
	inboxRepo := repository.NewInBox(pg)
	notificationService := service.NewService(consumer, inboxRepo, txmanager)

	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Println("started polling")
		if err := notificationService.POllRedis(context.Background()); err != nil {
			log.Println(err)
			return
		}

	}()
	wg.Wait()

}
