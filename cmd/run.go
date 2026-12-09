package main

import (
	"context"
	"fmt"
	"log/slog"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/petretiandrea/outbox-go/internal/bootstrap"
	"github.com/petretiandrea/outbox-go/internal/config"
	"github.com/petretiandrea/outbox-go/internal/telemetry"
)

func newRunCommand() *cobra.Command {
	var configPath string
	var envPrefix string

	command := &cobra.Command{
		Use:   "run",
		Short: "Start the outbox forwarder service",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(config.LoadOptions{
				FilePath:  configPath,
				EnvPrefix: envPrefix,
			})
			if err != nil {
				return err
			}

			sources := bootstrap.NewDefaultSourceFactory()
			publishers := bootstrap.NewDefaultPublisherFactory()
			var metrics *telemetry.Metrics
			if cfg.Metrics.Address != "" {
				metrics = telemetry.New()
				sources = bootstrap.NewSourceFactoryWithMetrics(metrics)
				publishers = publishers.WithInstrumentation(metrics.Instrument)
			}

			runtime, err := bootstrap.NewRuntimeWithFactories(cfg, sources, publishers)
			if err != nil {
				return err
			}
			defer runtime.Close()

			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()

			if metrics != nil {
				serveCtx, cancelServe := context.WithCancel(ctx)
				defer cancelServe()
				go func() {
					if err := metrics.Serve(serveCtx, cfg.Metrics.Address); err != nil {
						slog.Error("metrics server stopped", "error", err)
					}
				}()
				fmt.Fprintf(cmd.OutOrStdout(), "serving metrics on %s\n", cfg.Metrics.Address)
			}

			fmt.Fprintf(cmd.OutOrStdout(), "starting outbox forwarder with %d channel publisher(s)\n", len(cfg.Channels))

			return runtime.Run(ctx)
		},
	}

	command.Flags().StringVar(&configPath, "config", "", "path to the service config file")
	command.Flags().StringVar(&envPrefix, "env-prefix", "", "environment variable prefix override")

	return command
}
