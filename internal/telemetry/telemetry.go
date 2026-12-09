// Package telemetry exposes the forwarder's operational metrics in the
// Prometheus text format.
package telemetry

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/petretiandrea/outbox-go/internal/infrastructure/postgres"
	"github.com/petretiandrea/outbox-go/pkg/outbox"
)

// Metrics holds every collector the forwarder exports.
type Metrics struct {
	registry *prometheus.Registry

	deadLetteredTotal prometheus.Counter
	deadLetters       prometheus.Gauge
	oldestClaimable   prometheus.Gauge
	lastSnapshot      prometheus.Gauge
	published         *prometheus.CounterVec
	publishDuration   *prometheus.HistogramVec
}

// New creates a registry with the outbox collectors plus Go runtime and process metrics.
func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		deadLetteredTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_dead_lettered_total",
			Help: "Messages moved to the dead-letter table by this forwarder.",
		}),
		deadLetters: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "outbox_dead_letters",
			Help: "Rows currently in the dead-letter table. Alert when above zero.",
		}),
		oldestClaimable: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "outbox_oldest_claimable_age_seconds",
			Help: "Age of the oldest message that could be claimed now. Alert when it keeps growing.",
		}),
		lastSnapshot: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "outbox_last_snapshot_timestamp_seconds",
			Help: "Unix time of the last table statistics snapshot. Alert when it goes stale.",
		}),
		published: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "outbox_publish_attempts_total",
			Help: "Publish attempts per channel by result (success or error).",
		}, []string{"channel", "result"}),
		publishDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "outbox_publish_duration_seconds",
			Help:    "Time to publish a batch to the destination broker.",
			Buckets: prometheus.DefBuckets,
		}, []string{"channel"}),
	}

	m.registry.MustRegister(
		prometheus.NewGoCollector(),
		prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}),
		m.deadLetteredTotal, m.deadLetters, m.oldestClaimable, m.lastSnapshot, m.published, m.publishDuration,
	)

	return m
}

// DeadLettered implements postgres.Metrics.
func (m *Metrics) DeadLettered(count int) { m.deadLetteredTotal.Add(float64(count)) }

// Snapshot implements postgres.Metrics.
func (m *Metrics) Snapshot(stats postgres.Stats) {
	m.deadLetters.Set(float64(stats.DeadLettered))
	m.oldestClaimable.Set(stats.OldestClaimableAge.Seconds())
	m.lastSnapshot.SetToCurrentTime()
}

// Instrument wraps a publisher so every batch is counted and timed.
func (m *Metrics) Instrument(channel outbox.Channel, publisher outbox.Publisher) outbox.Publisher {
	return instrumentedPublisher{
		next:     publisher,
		success:  m.published.WithLabelValues(string(channel), "success"),
		failure:  m.published.WithLabelValues(string(channel), "error"),
		duration: m.publishDuration.WithLabelValues(string(channel)),
	}
}

// Handler serves /metrics and /healthz.
func (m *Metrics) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

// Serve listens on address until ctx is cancelled.
func (m *Metrics) Serve(ctx context.Context, address string) error {
	server := &http.Server{Addr: address, Handler: m.Handler(), ReadHeaderTimeout: 5 * time.Second}

	errs := make(chan error, 1)
	go func() { errs <- server.ListenAndServe() }()

	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		return nil
	}
}

type instrumentedPublisher struct {
	next     outbox.Publisher
	success  prometheus.Counter
	failure  prometheus.Counter
	duration prometheus.Observer
}

func (p instrumentedPublisher) Publish(ctx context.Context, messages ...outbox.Message) error {
	start := time.Now()
	err := p.next.Publish(ctx, messages...)
	p.duration.Observe(time.Since(start).Seconds())
	if err != nil {
		p.failure.Inc()
	} else {
		p.success.Inc()
	}
	return err
}

func (p instrumentedPublisher) Close() error { return p.next.Close() }
