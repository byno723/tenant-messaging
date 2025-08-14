package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/example/multi-tenant-messaging-go/internal/config"
	"github.com/example/multi-tenant-messaging-go/internal/httpserver"
	"github.com/example/multi-tenant-messaging-go/internal/rabbit"
	"github.com/example/multi-tenant-messaging-go/internal/storage"
	"github.com/example/multi-tenant-messaging-go/internal/tenant"
)

func main() {
	cfg, err := config.Load("config.yaml")
	if err != nil {
		log.Fatal("load config:", err)
	}

	ctx := context.Background()

	store, err := storage.New(ctx, cfg.DB.URL)
	if err != nil {
		log.Fatal("db:", err)
	}
	defer store.Close()

	rmq, err := rabbit.Dial(cfg.Rabbit.URL)
	if err != nil {
		log.Fatal("rabbit:", err)
	}
	defer rmq.Close()

	mgr := tenant.NewManager(rmq, store, cfg.Workers)
	srv := httpserver.New(mgr, store, cfg.JWTSecret)

	httpSrv := &http.Server{
		Addr:    cfg.HTTP.Addr,
		Handler: srv.Handler(),
	}

	// start server
	go func() {
		log.Println("HTTP listening on", cfg.HTTP.Addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	// graceful shutdown
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	log.Println("Shutting down...")

	ctxTimeout, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(ctxTimeout); err != nil {
		fmt.Println("http shutdown:", err)
	}

	log.Println("Goodbye")
}
