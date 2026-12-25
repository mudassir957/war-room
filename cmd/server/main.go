package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mudassir957/war-room/internal/api"
	"github.com/mudassir957/war-room/internal/hub"
	"github.com/mudassir957/war-room/internal/store"
)

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	stop, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	db, err := store.Open(stop, env("DATABASE_URL", "postgres://war:war@localhost:5432/war?sslmode=disable"))
	if err != nil {
		log.Fatal("database: ", err)
	}
	defer db.Close()

	rdb := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "localhost:6379")})
	defer rdb.Close()

	h := hub.New()
	go h.Run()

	s := &api.Server{Store: db, Redis: rdb, Hub: h, Stop: stop}
	go s.Subscribe()

	srv := &http.Server{Addr: env("ADDR", ":8080"), Handler: s.Routes(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Println("listening on", srv.Addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()

	<-stop.Done()
	log.Println("shutting down")
	ctx, done := context.WithTimeout(context.Background(), 10*time.Second)
	defer done()
	srv.Shutdown(ctx)
}