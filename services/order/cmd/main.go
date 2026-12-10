package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/msultan001/tbx-pattern/services/common/config"
	"github.com/msultan001/tbx-pattern/services/common/db"
	"github.com/msultan001/tbx-pattern/services/common/queue"
	"github.com/msultan001/tbx-pattern/services/order/internal/handler"
	"github.com/msultan001/tbx-pattern/services/order/internal/outbox"
	"github.com/msultan001/tbx-pattern/services/order/internal/repository"
	"github.com/msultan001/tbx-pattern/services/order/internal/service"
	"github.com/redis/go-redis/v9"
)

func main() {
	cfg := config.LoadConfig()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	client := redis.NewClient(&redis.Options{
		Addr: cfg.REDISUrl,
	})
	defer client.Close()

	initCtx, cancelInit := context.WithTimeout(ctx, 5*time.Second)
	defer cancelInit()

	if err := client.Ping(initCtx).Err(); err != nil {
		log.Println("redis connection failed:", err)
		return
	}
	redisClient := queue.NewRedis(client)

	if err := redisClient.CreateGroup(initCtx); err != nil {
		log.Println("error: creating the group", err)
		return
	}
	pg, err := pgxpool.New(ctx, cfg.DB_URL)
	if err != nil {
		log.Println("db error:", err)
		return
	}
	defer pg.Close()

	outboxRepo := repository.NewOutboxRepo(pg)
	orderRepo := repository.NewRepo(pg)
	txManager := db.NewTx(pg)
	relayService := outbox.NewOutboxRelay(outboxRepo, redisClient)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		relayService.PollRedis(ctx)
	}()

	orderService := service.NewOrderService(orderRepo, txManager, *relayService)
	orderHandler := handler.NewHandler(orderService)

	mux := http.NewServeMux()
	mux.HandleFunc("/orders", orderHandler.CreateOrder)

	sv := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: mux,
	}

	go func() {
		log.Println("started listening on", cfg.HTTPAddr)
		if err := sv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Println("http server error:", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Println("shutting down order service...")

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	if err := sv.Shutdown(shutdownCtx); err != nil {
		log.Println("http server shutdown error:", err)
	}

	wg.Wait()
	log.Println("order service stopped")
}
