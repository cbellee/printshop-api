package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/cbellee/printshop-api/internal/shop"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	role := os.Getenv("ROLE")
	if role == "" {
		role = "api"
	}
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	startCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	store, err := shop.OpenStore(startCtx, databaseURL, role)
	cancel()
	if err != nil {
		return err
	}
	defer store.Pool.Close()
	if len(os.Args) > 1 {
		if len(os.Args) != 2 || os.Args[1] != "replay" {
			return errors.New("usage: printshop [replay]")
		}
		projectionURL := os.Getenv("PROJECTION_DATABASE_URL")
		if projectionURL == "" {
			return errors.New("PROJECTION_DATABASE_URL is required for replay")
		}
		projection, err := shop.OpenStore(ctx, projectionURL, "projector")
		if err != nil {
			return err
		}
		defer projection.Pool.Close()
		if err := store.Replay(ctx, projection); err != nil {
			return err
		}
		slog.Info("projection replay completed")
		return nil
	}
	brokerURL := os.Getenv("AMQP_URL")
	if brokerURL == "" {
		return errors.New("AMQP_URL is required")
	}
	broker := &shop.Broker{URL: brokerURL, Store: store}
	brokerDone := make(chan struct{})
	go func() {
		defer close(brokerDone)
		broker.Run(ctx)
	}()
	defer func() { stop(); <-brokerDone }()
	address := os.Getenv("HTTP_ADDR")
	if address == "" {
		address = ":8080"
	}
	server := &http.Server{
		Addr: address, Handler: shop.Handler(store, broker),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second,
	}
	failures := make(chan error, 1)
	go func() { failures <- server.ListenAndServe() }()
	slog.Info("service starting", "role", role, "address", address)
	select {
	case err := <-failures:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return err
		}
	}
	return nil
}
