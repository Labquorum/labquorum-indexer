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

	"github.com/Labquorum/labquorum-indexer/internal/api"
	"github.com/Labquorum/labquorum-indexer/internal/config"
	"github.com/Labquorum/labquorum-indexer/internal/indexer"
	"github.com/Labquorum/labquorum-indexer/internal/soroban"
	"github.com/Labquorum/labquorum-indexer/internal/store"
	"github.com/Labquorum/labquorum-indexer/migrations"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.Load()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var st store.Store
	if cfg.DatabaseURL != "" {
		pg, err := store.NewPostgresStore(ctx, cfg.DatabaseURL)
		if err != nil {
			logger.Error("failed to connect postgres", "error", err)
			os.Exit(1)
		}
		defer pg.Close()

		if err := pg.Migrate(ctx, migrations.InitSQL); err != nil {
			logger.Error("migration failed", "error", err)
			os.Exit(1)
		}
		st = pg
		logger.Info("connected to PostgreSQL store")
	} else {
		st = store.NewMemoryStore()
		logger.Warn("DATABASE_URL not set; running with in-memory store")
	}

	rpc := soroban.NewRPCClient(cfg.SorobanRPCURL)
	idx := indexer.New(
		rpc,
		st,
		[]string{
			cfg.ReviewerRegistryContract,
			cfg.ReplicationRegistryContract,
			cfg.BountyEscrowContract,
		},
		cfg.StartLedger,
		cfg.PollInterval,
		logger,
	)
	idx.SetContracts(cfg.BountyEscrowContract, cfg.ReplicationRegistryContract)

	go idx.Run(ctx)

	srv := api.NewServer(cfg, st, logger)
	srv.SetMetrics(idx.Metrics())
	httpSrv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("labquorum-indexer listening", "port", cfg.Port)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
}
