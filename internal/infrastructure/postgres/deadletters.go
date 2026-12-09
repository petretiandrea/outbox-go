package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DeadLetterFilter selects dead-lettered messages. At least one criterion, or
// All, is required so that a mistyped command cannot touch every row.
type DeadLetterFilter struct {
	IDs     []string
	Channel string
	All     bool
}

func (f DeadLetterFilter) validate() error {
	if len(f.IDs) == 0 && f.Channel == "" && !f.All {
		return errors.New("select messages with at least one of: ids, channel or all")
	}
	return nil
}

// where returns the SQL condition and its arguments, numbered from 1.
func (f DeadLetterFilter) where() (string, []any) {
	if f.All {
		return "TRUE", nil
	}
	cond := "TRUE"
	var args []any
	if len(f.IDs) > 0 {
		args = append(args, f.IDs)
		cond += fmt.Sprintf(" AND id = ANY($%d::text[])", len(args))
	}
	if f.Channel != "" {
		args = append(args, f.Channel)
		cond += fmt.Sprintf(" AND channel = $%d", len(args))
	}
	return cond, args
}

// DeadLetter is a message that exhausted its retries or failed permanently.
type DeadLetter struct {
	ID             string
	Channel        string
	AffinityKey    *string
	Attempts       int
	LastError      string
	OccurredAt     time.Time
	DeadLetteredAt time.Time
}

// DeadLetters inspects and operates on the outbox_dead_letters table.
type DeadLetters struct {
	pool *pgxpool.Pool
}

func NewDeadLetters(pool *pgxpool.Pool) *DeadLetters {
	return &DeadLetters{pool: pool}
}

// OpenDeadLetters connects to the database identified by dsn.
func OpenDeadLetters(ctx context.Context, dsn string) (*DeadLetters, error) {
	if dsn == "" {
		return nil, errors.New("postgres source dsn is required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}
	return NewDeadLetters(pool), nil
}

func (d *DeadLetters) Close() { d.pool.Close() }

// List returns the matching messages, oldest dead letter first. A limit of 0 or
// less returns every match.
func (d *DeadLetters) List(ctx context.Context, filter DeadLetterFilter, limit int) ([]DeadLetter, error) {
	cond := "TRUE"
	var args []any
	if filter.All || len(filter.IDs) > 0 || filter.Channel != "" {
		cond, args = filter.where()
	}
	query := `SELECT id, channel, affinity_key, attempts, COALESCE(last_error, ''), occurred_at, dead_lettered_at
FROM outbox_dead_letters WHERE ` + cond + ` ORDER BY dead_lettered_at, id`
	if limit > 0 {
		args = append(args, limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}

	rows, err := d.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list dead letters: %w", err)
	}
	defer rows.Close()

	var result []DeadLetter
	for rows.Next() {
		var item DeadLetter
		if err := rows.Scan(&item.ID, &item.Channel, &item.AffinityKey, &item.Attempts, &item.LastError, &item.OccurredAt, &item.DeadLetteredAt); err != nil {
			return nil, fmt.Errorf("scan dead letter: %w", err)
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

// Replay moves the matching messages back to outbox_messages with their attempt
// counter reset, in one transaction. With dryRun it only counts them. A message
// whose id is already in the outbox is dropped from the DLQ, since a copy is
// already waiting to be delivered. It returns the number of messages affected.
func (d *DeadLetters) Replay(ctx context.Context, filter DeadLetterFilter, dryRun bool) (int64, error) {
	if err := filter.validate(); err != nil {
		return 0, err
	}
	cond, args := filter.where()
	if dryRun {
		return d.count(ctx, cond, args)
	}

	return d.inTx(ctx, func(tx pgx.Tx) (int64, error) {
		tag, err := tx.Exec(ctx, `
WITH moved AS (
    DELETE FROM outbox_dead_letters WHERE `+cond+`
    RETURNING id, channel, affinity_key, payload, metadata, occurred_at
)
INSERT INTO outbox_messages (id, channel, affinity_key, payload, metadata, occurred_at, attempts)
SELECT id, channel, affinity_key, payload, metadata, occurred_at, 0 FROM moved
ON CONFLICT (id) DO NOTHING`, args...)
		if err != nil {
			return 0, fmt.Errorf("replay dead letters: %w", err)
		}
		return tag.RowsAffected(), nil
	})
}

// Purge permanently deletes the matching messages. With dryRun it only counts
// them. It returns the number of messages affected.
func (d *DeadLetters) Purge(ctx context.Context, filter DeadLetterFilter, dryRun bool) (int64, error) {
	if err := filter.validate(); err != nil {
		return 0, err
	}
	cond, args := filter.where()
	if dryRun {
		return d.count(ctx, cond, args)
	}
	tag, err := d.pool.Exec(ctx, `DELETE FROM outbox_dead_letters WHERE `+cond, args...)
	if err != nil {
		return 0, fmt.Errorf("purge dead letters: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (d *DeadLetters) count(ctx context.Context, cond string, args []any) (int64, error) {
	var n int64
	if err := d.pool.QueryRow(ctx, `SELECT count(*) FROM outbox_dead_letters WHERE `+cond, args...).Scan(&n); err != nil {
		return 0, fmt.Errorf("count dead letters: %w", err)
	}
	return n, nil
}

func (d *DeadLetters) inTx(ctx context.Context, fn func(pgx.Tx) (int64, error)) (int64, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	n, err := fn(tx)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit transaction: %w", err)
	}
	return n, nil
}
