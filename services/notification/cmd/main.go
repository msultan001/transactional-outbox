package main

import (
	"context"
	"errors"
	"log"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/msultan001/tbx-pattern/services/common/config"
	"github.com/msultan001/tbx-pattern/services/common/db"
	"github.com/msultan001/tbx-pattern/services/common/queue"
	"github.com/msultan001/tbx-pattern/services/notification/internal/inbox"
	"github.com/msultan001/tbx-pattern/services/notification/internal/repository"
	"github.com/msultan001/tbx-pattern/services/notification/internal/service"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg := config.LoadConfig()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	redisClient := redis.NewClient(&redis.Options{
		Addr: cfg.REDISUrl,
	})
	defer redisClient.Close()

	initCtx, cancelInit := context.WithTimeout(ctx, 5*time.Second)
	defer cancelInit()

	if err := redisClient.Ping(initCtx).Err(); err != nil {
		log.Println("Redis connection failed:", err)
		return
	}
	if err := queue.NewRedis(redisClient).CreateGroup(initCtx); err != nil {
		log.Println("Redis consumer group creation failed:", err)
		return
	}

	pg, err := pgxpool.New(ctx, cfg.DB_URL)
	if err != nil {
		log.Println("db error:", err)
		return
	}
	defer pg.Close()

	consumer := inbox.NewConsumer(redisClient)
	txmanager := db.NewTx(pg)
	inboxRepo := repository.NewInBox(pg)
	notificationService := service.NewService(consumer, inboxRepo, txmanager)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Println("started polling")
		if err := notificationService.POllRedis(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Println(err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Println("shutting down notification service...")
	wg.Wait()
	log.Println("notification service stopped")
}
