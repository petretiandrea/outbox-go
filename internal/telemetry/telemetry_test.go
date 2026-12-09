package telemetry

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/petretiandrea/outbox-go/internal/infrastructure/postgres"
	"github.com/petretiandrea/outbox-go/pkg/outbox"
)

type stubPublisher struct{ err error }

func (s stubPublisher) Publish(context.Context, ...outbox.Message) error { return s.err }
func (s stubPublisher) Close() error                                     { return nil }

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("GET /metrics status = %d", rec.Code)
	}
	return rec.Body.String()
}

func TestMetricsExposeOutboxState(t *testing.T) {
	m := New()
	m.DeadLettered(2)
	m.Snapshot(postgres.Stats{DeadLettered: 3, OldestClaimableAge: 90 * time.Second})

	ok := m.Instrument("orders", stubPublisher{})
	bad := m.Instrument("orders", stubPublisher{err: errors.New("boom")})
	_ = ok.Publish(context.Background())
	_ = bad.Publish(context.Background())

	body := scrape(t, m)
	for _, want := range []string{
		"outbox_dead_lettered_total 2",
		"outbox_dead_letters 3",
		"outbox_oldest_claimable_age_seconds 90",
		`outbox_publish_attempts_total{channel="orders",result="success"} 1`,
		`outbox_publish_attempts_total{channel="orders",result="error"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}
}

func TestHealthz(t *testing.T) {
	rec := httptest.NewRecorder()
	New().Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != 200 {
		t.Fatalf("GET /healthz status = %d", rec.Code)
	}
}
