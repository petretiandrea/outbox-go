package main

import (
	"context"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/petretiandrea/outbox-go/internal/config"
	"github.com/petretiandrea/outbox-go/internal/infrastructure/postgres"
)

type dlqOptions struct {
	configPath string
	envPrefix  string
	ids        []string
	channel    string
	all        bool
	dryRun     bool
	limit      int
}

func (o *dlqOptions) filter() postgres.DeadLetterFilter {
	return postgres.DeadLetterFilter{IDs: o.ids, Channel: o.channel, All: o.all}
}

func newDLQCommand() *cobra.Command {
	command := &cobra.Command{
		Use:   "dlq",
		Short: "Inspect, replay and purge dead-lettered messages",
		Long: "Operate on the outbox_dead_letters table of the configured source database.\n" +
			"Replay and purge need an explicit selection (--id, --channel or --all); use --dry-run to preview.",
	}
	command.AddCommand(newDLQListCommand(), newDLQReplayCommand(), newDLQPurgeCommand())
	return command
}

func addDLQConnectionFlags(command *cobra.Command, o *dlqOptions) {
	command.Flags().StringVar(&o.configPath, "config", "", "path to the service config file")
	command.Flags().StringVar(&o.envPrefix, "env-prefix", "", "environment variable prefix override")
}

func addDLQSelectionFlags(command *cobra.Command, o *dlqOptions) {
	command.Flags().StringArrayVar(&o.ids, "id", nil, "message id (repeatable)")
	command.Flags().StringVar(&o.channel, "channel", "", "only messages of this channel")
}

func newDLQListCommand() *cobra.Command {
	o := &dlqOptions{}
	command := &cobra.Command{
		Use:          "list",
		SilenceUsage: true,
		Short:        "List dead-lettered messages",
		RunE: func(cmd *cobra.Command, args []string) error {
			return withDeadLetters(cmd.Context(), o, func(ctx context.Context, dl *postgres.DeadLetters) error {
				items, err := dl.List(ctx, o.filter(), o.limit)
				if err != nil {
					return err
				}
				printDeadLetters(cmd.OutOrStdout(), items)
				return nil
			})
		},
	}
	addDLQConnectionFlags(command, o)
	addDLQSelectionFlags(command, o)
	command.Flags().IntVar(&o.limit, "limit", 0, "maximum number of rows to show (0 means all)")
	return command
}

func newDLQReplayCommand() *cobra.Command {
	o := &dlqOptions{}
	command := &cobra.Command{
		Use:          "replay",
		SilenceUsage: true,
		Short:        "Move dead-lettered messages back to the outbox to be delivered again",
		RunE: func(cmd *cobra.Command, args []string) error {
			return withDeadLetters(cmd.Context(), o, func(ctx context.Context, dl *postgres.DeadLetters) error {
				n, err := dl.Replay(ctx, o.filter(), o.dryRun)
				if err != nil {
					return err
				}
				return report(cmd.OutOrStdout(), "replayed", "would replay", n, o.dryRun)
			})
		},
	}
	addDLQConnectionFlags(command, o)
	addDLQSelectionFlags(command, o)
	command.Flags().BoolVar(&o.all, "all", false, "select every dead-lettered message")
	command.Flags().BoolVar(&o.dryRun, "dry-run", false, "only count the messages that would be replayed")
	return command
}

func newDLQPurgeCommand() *cobra.Command {
	o := &dlqOptions{}
	command := &cobra.Command{
		Use:          "purge",
		SilenceUsage: true,
		Short:        "Permanently delete dead-lettered messages",
		RunE: func(cmd *cobra.Command, args []string) error {
			return withDeadLetters(cmd.Context(), o, func(ctx context.Context, dl *postgres.DeadLetters) error {
				n, err := dl.Purge(ctx, o.filter(), o.dryRun)
				if err != nil {
					return err
				}
				return report(cmd.OutOrStdout(), "purged", "would purge", n, o.dryRun)
			})
		},
	}
	addDLQConnectionFlags(command, o)
	addDLQSelectionFlags(command, o)
	command.Flags().BoolVar(&o.all, "all", false, "select every dead-lettered message")
	command.Flags().BoolVar(&o.dryRun, "dry-run", false, "only count the messages that would be purged")
	return command
}

func withDeadLetters(ctx context.Context, o *dlqOptions, fn func(context.Context, *postgres.DeadLetters) error) error {
	cfg, err := config.Load(config.LoadOptions{FilePath: o.configPath, EnvPrefix: o.envPrefix})
	if err != nil {
		return err
	}
	var source postgres.FactoryConfig
	if err := config.DecodeMap(cfg.Source.Data, &source); err != nil {
		return err
	}
	dl, err := postgres.OpenDeadLetters(ctx, source.DSN)
	if err != nil {
		return err
	}
	defer dl.Close()
	return fn(ctx, dl)
}

func report(w io.Writer, done, preview string, n int64, dryRun bool) error {
	verb := done
	if dryRun {
		verb = preview
	}
	_, err := fmt.Fprintf(w, "%s %d message(s)\n", verb, n)
	return err
}

func printDeadLetters(w io.Writer, items []postgres.DeadLetter) {
	if len(items) == 0 {
		fmt.Fprintln(w, "no dead-lettered messages")
		return
	}
	table := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "ID\tCHANNEL\tATTEMPTS\tOCCURRED\tDEAD-LETTERED\tERROR")
	for _, item := range items {
		fmt.Fprintf(table, "%s\t%s\t%d\t%s\t%s\t%s\n",
			item.ID, item.Channel, item.Attempts,
			item.OccurredAt.UTC().Format(time.RFC3339), item.DeadLetteredAt.UTC().Format(time.RFC3339),
			truncate(item.LastError, 80))
	}
	_ = table.Flush()
	fmt.Fprintf(w, "\n%d message(s)\n", len(items))
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max-3] + "..."
}
