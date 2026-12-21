package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os/signal"
	"sync"
	"syscall"

	"google.golang.org/grpc"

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
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.GRPCAddr)
	if err != nil {
		app.Logger.Error("failed to listen for gRPC", "error", err)
		_ = app.Close(ctx)
		return
	}

	// После сигнала остановки прекращаем приём работы, но даём текущим
	// командам, HTTP/RPC и воркерам завершиться в пределах общего таймаута.
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	var background sync.WaitGroup
	for range cfg.PositionWorkers {
		background.Go(func() { app.PositionWorker.Run(workCtx) })
	}
	background.Go(func() {
		app.PositionScanner.Run(ctx)
		app.PositionQueue.Close()
	})
	background.Go(func() { app.Consume(ctx, workCtx) })
	background.Go(func() { app.Outbox.Run(ctx, workCtx) })
	background.Go(func() {
		if err := app.Server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			app.Logger.Error("failed while serving HTTP", "error", err)
		}
		stop()
	})
	background.Go(func() {
		if err := app.GRPCServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			app.Logger.Error("failed while serving gRPC", "error", err)
		}
		stop()
	})
	app.Logger.Info("service started", "http", cfg.HTTP.Addr, "grpc", cfg.GRPCAddr)
	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	context.AfterFunc(shutdownCtx, cancelWork)
	app.Hub.Close()
	background.Go(func() {
		// Долгоживущие потоки health/reflection могут удерживать GracefulStop.
		stopTimer := context.AfterFunc(shutdownCtx, app.GRPCServer.Stop)
		defer stopTimer()
		app.GRPCServer.GracefulStop()
	})
	if err := app.Server.Shutdown(shutdownCtx); err != nil {
		app.Logger.Error("failed to shutdown HTTP server", "error", err)
		_ = app.Server.Close()
	}
	background.Wait()
	if err := app.Close(shutdownCtx); err != nil {
		app.Logger.Error("failed to shutdown dependencies", "error", err)
	}
	app.Logger.Info("service stopped")
}
