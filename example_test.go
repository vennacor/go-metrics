package metrics_test

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	metrics "github.com/vennacor/go-metrics"
)

func Example() {
	m, err := metrics.New(metrics.Config{
		Namespace:     "mailer",
		DefaultLabels: [][2]string{{"environment", "production"}},
	})
	if err != nil {
		log.Fatal(err)
	}

	jobs := m.Counter("jobs_total", "Jobs", "queue")
	jobs.Inc("mail")
	jobs.Add(2, "mail")

	open := m.Gauge("open_connections", "Open connections")
	open.Inc()
	open.Dec()
	open.Set(3)

	seconds := m.Histogram("send_seconds", "Time to send", []float64{0.1, 0.5, 1}, "provider")
	seconds.Observe(0.2, "ses")

	text, err := m.Render()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Print(text)
	// Output:
	// # HELP mailer_jobs_total Jobs
	// # TYPE mailer_jobs_total counter
	// mailer_jobs_total{environment="production",queue="mail"} 3
	// # HELP mailer_open_connections Open connections
	// # TYPE mailer_open_connections gauge
	// mailer_open_connections{environment="production"} 3
	// # HELP mailer_send_seconds Time to send
	// # TYPE mailer_send_seconds histogram
	// mailer_send_seconds_bucket{environment="production",provider="ses",le="0.1"} 0
	// mailer_send_seconds_bucket{environment="production",provider="ses",le="0.5"} 1
	// mailer_send_seconds_bucket{environment="production",provider="ses",le="1"} 1
	// mailer_send_seconds_bucket{environment="production",provider="ses",le="+Inf"} 1
	// mailer_send_seconds_sum{environment="production",provider="ses"} 0.2
	// mailer_send_seconds_count{environment="production",provider="ses"} 1
}

func ExampleHistogram_ObserveSince() {
	m, err := metrics.New(metrics.Config{})
	if err != nil {
		log.Fatal(err)
	}
	seconds := m.Histogram("send_seconds", "Time to send", nil, "provider")

	send := func(provider string) error {
		defer seconds.ObserveSince(time.Now(), provider)
		return nil
	}
	if err := send("ses"); err != nil {
		log.Fatal(err)
	}

	text, err := m.Render()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(strings.Contains(text, `send_seconds_count{provider="ses"} 1`))
	// Output: true
}

func ExampleMetrics_Handler() {
	m, err := metrics.New(metrics.Config{Namespace: "mailer"})
	if err != nil {
		log.Fatal(err)
	}
	m.Counter("jobs_total", "Jobs").Inc()

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m.Handler())

	response := httptest.NewRecorder()
	mux.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	fmt.Print(response.Body)
	// Output:
	// # HELP mailer_jobs_total Jobs
	// # TYPE mailer_jobs_total counter
	// mailer_jobs_total 1
}

func ExampleMetrics_SharedCounter() {
	m, err := metrics.New(metrics.Config{
		Namespace: "mailer",
		Shared: &metrics.Shared{
			URL:           "redis://127.0.0.1:6379/0",
			Prefix:        "metrics:",
			Namespace:     "shop",
			DefaultLabels: [][2]string{{"environment", "production"}},
			MaxSeries:     1000,
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer m.Close()

	orders := m.SharedCounter("orders_total", "Orders", "status")
	orders.Inc("paid")

	seconds := m.SharedHistogram("order_seconds", "Time to order", []float64{0.1, 1}, "status")
	seconds.Observe(0.2, "paid")
}

func ExampleMetrics_Close() {
	run := func(ctx context.Context, _ *metrics.Metrics) { <-ctx.Done() }

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	m, err := metrics.New(metrics.Config{
		Shared: &metrics.Shared{URL: "redis://127.0.0.1:6379", Namespace: "shop"},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer m.Close()

	run(ctx, m) // The app's work, which returns when ctx ends.
}

func handleJob(m *metrics.Metrics) {
	jobs := m.Counter("jobs_total", "Jobs", "queue")
	jobs.Inc("mail")
}

func TestJobIsCounted(t *testing.T) {
	fake := metrics.NewFake(t)
	handleJob(fake.Metrics())
	fake.AssertIncrementedBy("jobs_total", map[string]string{"queue": "mail"}, 1)
}
