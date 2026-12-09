package postgres

import (
	"context"
	"testing"
	"time"
)

func insertDeadLetter(t *testing.T, dl *DeadLetters, id, channel string) {
	t.Helper()
	_, err := dl.pool.Exec(context.Background(),
		`INSERT INTO outbox_dead_letters (id, channel, payload, metadata, occurred_at, attempts, last_error)
		 VALUES ($1, $2, '\x7b7d', '{"k":"v"}', $3, 20, 'boom')`,
		id, channel, time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
}

func countRows(t *testing.T, dl *DeadLetters, table string) int {
	t.Helper()
	var n int
	if err := dl.pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func newIntegrationDeadLetters(t *testing.T) *DeadLetters {
	t.Helper()
	dsn := freshSchema(t, integrationDSN(t))
	if err := initializeSchema(dsn, ""); err != nil {
		t.Fatal(err)
	}
	dl, err := OpenDeadLetters(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(dl.Close)
	return dl
}

func TestIntegrationDeadLetterFilterRequiresASelection(t *testing.T) {
	dl := newIntegrationDeadLetters(t)
	insertDeadLetter(t, dl, "a", "orders")

	if _, err := dl.Replay(context.Background(), DeadLetterFilter{}, false); err == nil {
		t.Fatal("replay without selection must fail")
	}
	if _, err := dl.Purge(context.Background(), DeadLetterFilter{}, false); err == nil {
		t.Fatal("purge without selection must fail")
	}
	if got := countRows(t, dl, "outbox_dead_letters"); got != 1 {
		t.Fatalf("dead letters = %d, want 1", got)
	}
}

func TestIntegrationDeadLetterReplayMovesSelectedRowsBackToTheOutbox(t *testing.T) {
	ctx := context.Background()
	dl := newIntegrationDeadLetters(t)
	insertDeadLetter(t, dl, "a", "orders")
	insertDeadLetter(t, dl, "b", "orders")
	insertDeadLetter(t, dl, "c", "billing")

	n, err := dl.Replay(ctx, DeadLetterFilter{Channel: "orders", IDs: []string{"a"}}, true)
	if err != nil || n != 1 {
		t.Fatalf("dry run = %d, %v; want 1", n, err)
	}
	if countRows(t, dl, "outbox_messages") != 0 || countRows(t, dl, "outbox_dead_letters") != 3 {
		t.Fatal("dry run must not change anything")
	}

	n, err = dl.Replay(ctx, DeadLetterFilter{Channel: "orders"}, false)
	if err != nil || n != 2 {
		t.Fatalf("replay = %d, %v; want 2", n, err)
	}
	if got := countRows(t, dl, "outbox_messages"); got != 2 {
		t.Fatalf("outbox rows = %d, want 2", got)
	}
	if got := countRows(t, dl, "outbox_dead_letters"); got != 1 {
		t.Fatalf("dead letters = %d, want 1", got)
	}

	var attempts int
	var lastError *string
	if err := dl.pool.QueryRow(ctx, `SELECT attempts, last_error FROM outbox_messages WHERE id = 'a'`).Scan(&attempts, &lastError); err != nil {
		t.Fatal(err)
	}
	if attempts != 0 || lastError != nil {
		t.Fatalf("replayed row attempts=%d last_error=%v, want a fresh row", attempts, lastError)
	}
}

func TestIntegrationDeadLetterReplayDropsRowsAlreadyInTheOutbox(t *testing.T) {
	ctx := context.Background()
	dl := newIntegrationDeadLetters(t)
	insertDeadLetter(t, dl, "a", "orders")
	insertRow(t, dl.pool, "a", "orders", time.Now())

	n, err := dl.Replay(ctx, DeadLetterFilter{All: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("replayed = %d, want 0 since the outbox already holds the id", n)
	}
	if countRows(t, dl, "outbox_dead_letters") != 0 || countRows(t, dl, "outbox_messages") != 1 {
		t.Fatal("the duplicate must be dropped from the DLQ and the outbox copy kept")
	}
}

func TestIntegrationDeadLetterListAndPurge(t *testing.T) {
	ctx := context.Background()
	dl := newIntegrationDeadLetters(t)
	insertDeadLetter(t, dl, "a", "orders")
	insertDeadLetter(t, dl, "b", "billing")

	items, err := dl.List(ctx, DeadLetterFilter{Channel: "billing"}, 0)
	if err != nil || len(items) != 1 || items[0].ID != "b" || items[0].LastError != "boom" || items[0].Attempts != 20 {
		t.Fatalf("list = %+v, %v", items, err)
	}
	if items, _ := dl.List(ctx, DeadLetterFilter{}, 1); len(items) != 1 {
		t.Fatalf("limit not applied: %d", len(items))
	}

	if n, err := dl.Purge(ctx, DeadLetterFilter{IDs: []string{"a"}}, true); err != nil || n != 1 {
		t.Fatalf("purge dry run = %d, %v", n, err)
	}
	if n, err := dl.Purge(ctx, DeadLetterFilter{IDs: []string{"a"}}, false); err != nil || n != 1 {
		t.Fatalf("purge = %d, %v", n, err)
	}
	if got := countRows(t, dl, "outbox_dead_letters"); got != 1 {
		t.Fatalf("dead letters = %d, want 1", got)
	}
}
