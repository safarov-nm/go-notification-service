package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/safarov-nm/go-notification-service/internal/handler"
	"github.com/safarov-nm/go-notification-service/internal/repository"
	"github.com/safarov-nm/go-notification-service/internal/service"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	dbURL := env("DATABASE_URL", "postgres://app:app@localhost:5434/notifications?sslmode=disable")
	port := env("PORT", "8080")
	workersCount := envInt("WORKERS_COUNT", 4)
	deliveryDelay := envDuration("DELIVERY_DELAY", 15*time.Second)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := connectPostgres(ctx, dbURL)
	if err != nil {
		logger.Error("postgres connection failed", "error", err)
		os.Exit(1)
	}
	defer db.Close()

	// Инициализация слоёв
	repo := repository.NewPostgresRepo(db)
	sender := &service.SimulatedSender{Delay: deliveryDelay}
	notifService := service.NewNotificationService(repo, sender, logger, workersCount, 100, 500*time.Millisecond)
	notifHandler := handler.NewNotificationHandler(notifService, logger)

	if err := notifService.Start(ctx); err != nil {
		logger.Error("failed to start notification workers", "error", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()
	notifHandler.Register(mux)

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		logger.Info("notification service started", "port", port, "workers", workersCount, "delay", deliveryDelay.String())
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down notification service gracefully...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http forced shutdown", "error", err)
	}
	notifService.Stop()
	logger.Info("notification service stopped")
}

func connectPostgres(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	var db *pgxpool.Pool
	var err error
	for i := 0; i < 30; i++ {
		db, err = pgxpool.New(ctx, dsn)
		if err == nil && db.Ping(ctx) == nil {
			return db, nil
		}
		if db != nil {
			db.Close()
		}
		time.Sleep(time.Second)
	}
	return nil, err
}

func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func envInt(k string, fallback int) int {
	if v := os.Getenv(k); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
			return parsed
		}
	}
	return fallback
}

func envDuration(k string, fallback time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if parsed, err := time.ParseDuration(v); err == nil {
			return parsed
		}
	}
	return fallback
}