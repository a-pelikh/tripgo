package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os/signal"
	"sync"
	"syscall"

	"github.com/a-pelikh/tripgo/internal/config"
	"github.com/a-pelikh/tripgo/internal/container"
)

func main() {
	cfg := config.MustLoad()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	app, err := container.New(ctx, cfg)
	if err != nil {
		slog.ErrorContext(ctx, "failed to initialize service", "error", err)
		return
	}
	var background sync.WaitGroup
	workerCtx, stopWorkers := context.WithCancel(context.Background())
	for range cfg.PositionWorkers {
		background.Go(func() { app.PositionWorker.Run(workerCtx) })
	}
	scanCtx, stopScanner := context.WithCancel(context.Background())
	background.Go(func() {
		app.PositionScanner.Run(scanCtx)
		app.PositionQueue.Close()
	})

	go func() {
		if err := app.Server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			app.Logger.Error("failed while serving http", "error", err)
		}
		stop()
	}()
	app.Logger.Info("service started")
	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	// Закрытие очереди даёт воркерам доработать задачи. Таймаут прерывает зависшие запросы.
	context.AfterFunc(shutdownCtx, stopWorkers)
	if err := app.Server.Shutdown(shutdownCtx); err != nil {
		app.Logger.Error("failed to shutdown http server", "error", err)
		_ = app.Server.Close()
	}
	stopScanner()
	background.Wait()
	if err := app.Close(shutdownCtx); err != nil {
		app.Logger.Error("failed to shutdown dependencies", "error", err)
	}
	app.Logger.Info("service stopped")
}
