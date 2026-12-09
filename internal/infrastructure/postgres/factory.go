package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/petretiandrea/outbox-go/internal/config"
	"github.com/petretiandrea/outbox-go/internal/domain"
)

type FactoryConfig struct {
	DSN              string `koanf:"dsn" yaml:"dsn" json:"dsn"`
	TableName        string `koanf:"table_name" yaml:"table_name" json:"table_name"`
	BatchSize        int    `koanf:"batch_size" yaml:"batch_size" json:"batch_size"`
	PollInterval     string `koanf:"poll_interval" yaml:"poll_interval" json:"poll_interval"`
	ClaimLease       string `koanf:"claim_lease" yaml:"claim_lease" json:"claim_lease"`
	ClaimOwner       string `koanf:"claim_owner" yaml:"claim_owner" json:"claim_owner"`
	MaxAttempts      int    `koanf:"max_attempts" yaml:"max_attempts" json:"max_attempts"`
	RetryBackoff     string `koanf:"retry_backoff" yaml:"retry_backoff" json:"retry_backoff"`
	MaxRetryBackoff  string `koanf:"max_retry_backoff" yaml:"max_retry_backoff" json:"max_retry_backoff"`
	InitializeSchema bool   `koanf:"initialize_schema" yaml:"initialize_schema" json:"initialize_schema"`
}

// BuildSourceFromConfig builds a source that reports metrics as log lines.
func BuildSourceFromConfig(sourceConfig config.SourceConfig) (domain.Source, error) {
	return NewSourceBuilder(NewLogMetrics(nil))(sourceConfig)
}

// NewSourceBuilder returns a builder that reports dead letters and table
// statistics to metrics.
func NewSourceBuilder(metrics Metrics) func(config.SourceConfig) (domain.Source, error) {
	return func(sourceConfig config.SourceConfig) (domain.Source, error) {
		return buildSource(sourceConfig, metrics)
	}
}

func buildSource(sourceConfig config.SourceConfig, metrics Metrics) (domain.Source, error) {
	if len(sourceConfig.Data) == 0 {
		return nil, errors.New("postgres source data is required")
	}

	var factoryConfig FactoryConfig
	if err := config.DecodeMap(sourceConfig.Data, &factoryConfig); err != nil {
		return nil, err
	}

	sourceConfigData, dsn, err := factoryConfig.toSourceConfig(metrics)
	if err != nil {
		return nil, err
	}

	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	if factoryConfig.InitializeSchema {
		if err := initializeSchema(dsn, sourceConfigData.TableName); err != nil {
			pool.Close()
			return nil, err
		}
	}

	source, err := NewPollerSourceFromPool(pool, sourceConfigData)
	if err != nil {
		pool.Close()
		return nil, err
	}

	return source, nil
}

func (c FactoryConfig) toSourceConfig(metrics Metrics) (SourceConfig, string, error) {
	if c.DSN == "" {
		return SourceConfig{}, "", errors.New("postgres source dsn is required")
	}

	pollInterval := time.Duration(0)
	if c.PollInterval != "" {
		parsed, err := time.ParseDuration(c.PollInterval)
		if err != nil {
			return SourceConfig{}, "", err
		}
		pollInterval = parsed
	}

	claimLease := time.Duration(0)
	if c.ClaimLease != "" {
		parsed, err := time.ParseDuration(c.ClaimLease)
		if err != nil {
			return SourceConfig{}, "", err
		}
		claimLease = parsed
	}

	retryBackoff, err := parseOptionalDuration(c.RetryBackoff)
	if err != nil {
		return SourceConfig{}, "", fmt.Errorf("retry_backoff: %w", err)
	}
	maxRetryBackoff, err := parseOptionalDuration(c.MaxRetryBackoff)
	if err != nil {
		return SourceConfig{}, "", fmt.Errorf("max_retry_backoff: %w", err)
	}

	return SourceConfig{
		MaxAttempts:     c.MaxAttempts,
		RetryBackoff:    retryBackoff,
		MaxRetryBackoff: maxRetryBackoff,
		TableName:       c.TableName,
		BatchSize:       c.BatchSize,
		PollInterval:    pollInterval,
		ClaimLease:      claimLease,
		ClaimOwner:      c.ClaimOwner,
		Metrics:         metrics,
	}, c.DSN, nil
}

func parseOptionalDuration(value string) (time.Duration, error) {
	if value == "" {
		return 0, nil
	}
	return time.ParseDuration(value)
}
