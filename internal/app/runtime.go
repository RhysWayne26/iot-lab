package app

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func Main(name string, run func(context.Context) error) {
	os.Exit(exitCode(name, run))
}

func exitCode(name string, run func(context.Context) error) int {
	var output io.Writer = os.Stdout
	if dir := os.Getenv("LOG_DIR"); dir != "" {
		file, err := os.OpenFile(filepath.Join(dir, name+".jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			slog.Error("open log file", "error", err)
			return 1
		}
		defer file.Close()
		output = io.MultiWriter(os.Stdout, file)
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(output, nil)).With("service", name))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && ctx.Err() == nil {
		slog.Error("service stopped", "error", err)
		return 1
	}
	return 0
}

func Env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func openMongo(ctx context.Context) (*mongo.Client, *mongo.Database, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(
		Env("MONGO_URI", "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true")))
	if err != nil {
		return nil, nil, fmt.Errorf("connect MongoDB: %w", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		closeMongo(client)
		return nil, nil, fmt.Errorf("ping MongoDB: %w", err)
	}
	return client, client.Database("iot"), nil
}

func closeMongo(client *mongo.Client) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Disconnect(ctx); err != nil {
		slog.Warn("disconnect MongoDB", "error", err)
	}
}

func runMetrics(ctx context.Context, address string) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	server := &http.Server{Addr: address, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
		}
	}()
	err := server.ListenAndServe()
	if err == http.ErrServerClosed {
		<-stopped
		return nil
	}
	return err
}

func retryBroker(ctx context.Context, run func() error) error {
	for ctx.Err() == nil {
		if err := run(); err != nil && ctx.Err() == nil {
			slog.Warn("broker worker interrupted, retrying", "error", err)
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return nil
}
