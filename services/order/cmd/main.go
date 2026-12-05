package main

import (
	"context"
	"log"
	"net/http"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/msultan001/tbx-pattern/services/common/queue"
	"github.com/msultan001/tbx-pattern/services/order/internal/handler"
	"github.com/msultan001/tbx-pattern/services/order/internal/outbox"
	"github.com/msultan001/tbx-pattern/services/order/internal/repository"
	"github.com/msultan001/tbx-pattern/services/order/internal/service"
	"github.com/redis/go-redis/v9"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	defer client.Close()
	redisClient := queue.NewRedis(client)
	if err := redisClient.CreateGroup(ctx); err != nil {
		log.Println("error: creating the group", err)
		return
	}
	pg, err := pgxpool.New(ctx, "postgres://test:1234@localhost:5432/tbx?sslmode=disable")
	if err != nil {
		log.Println("db error: ", err)
		return
	}
	defer pg.Close()
	// db := db.NewDB(pg)
	outboxRepo := repository.NewOutboxRepo(pg)
	orderRepo := repository.NewRepo(pg)
	txNanager := repository.NewTx(pg)
	relayService := outbox.NewOutboxRelay(*outboxRepo, redisClient)
	go func() {
		relayService.PollRedis(ctx)
	}()
	service := service.NewOrderService(orderRepo, txNanager, *relayService)
	handler := handler.NewHandler(service)

	mux := http.NewServeMux()
	mux.HandleFunc("/orders", handler.CreateOrder)

	sv := &http.Server{
		Addr:    ":8000",
		Handler: mux,
	}
	log.Println("started listening on port 8000")
	if err := sv.ListenAndServe(); err != nil {
		log.Println("error: ", err)
		return
	}
}
