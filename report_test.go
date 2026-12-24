package metrics

import (
	"context"
	"log"
	"log/slog"
	"math"
	"os"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"
	"time"
)

type logFunc func(message string)

func (logFunc) Enabled(context.Context, slog.Level) bool { return true }
func (f logFunc) Handle(_ context.Context, record slog.Record) error {
	f(record.Level.String() + " " + record.Message)
	return nil
}
func (f logFunc) WithAttrs([]slog.Attr) slog.Handler { return f }
func (f logFunc) WithGroup(string) slog.Handler      { return f }

func newMetrics(t *testing.T, config Config) *Metrics {
	t.Helper()
	m, err := New(config)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func reporting(t *testing.T, config Config) (*Metrics, *[]string) {
	t.Helper()
	logged := new([]string)
	config.Mistakes = Report
	config.Logger = slog.New(logFunc(func(message string) { *logged = append(*logged, message) }))
	return newMetrics(t, config), logged
}

func wantLogged(t *testing.T, logged *[]string, want ...string) {
	t.Helper()
	for i := range want {
		want[i] = "ERROR " + want[i]
	}
	if !slices.Equal(*logged, want) {
		t.Errorf("logged %q, want %q", *logged, want)
	}
	*logged = nil
}

func wantPanic(t *testing.T, want any, run func()) {
	t.Helper()
	defer func() {
		t.Helper()
		if got := recover(); got != want {
			t.Errorf("panic %v, want %v", got, want)
		}
	}()
	run()
}

func TestMistakesPanicUnderGoTest(t *testing.T) {
	for _, mode := range []Mistakes{0, Panic} {
		m := newMetrics(t, Config{Mistakes: mode})
		jobs := m.Counter("jobs_total", "Jobs", "queue", "result")
		wantPanic(t, "metric [jobs_total] takes 2 labels (queue, result), got 1", func() { jobs.Inc("mail") })
		wantPanic(t, "metric [jobs_total] is already defined differently", func() { m.Gauge("jobs_total", "Jobs") })
	}
}

func TestMistakesAreReportedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, logged := reporting(t, Config{})
		jobs := m.Counter("jobs_total", "Jobs")

		jobs.Add(-1)
		jobs.Add(-2)
		time.Sleep(time.Hour - 1)
		jobs.Add(-1)
		wantLogged(t, logged, "counter [jobs_total] cannot go down")

		jobs.Add(math.NaN())
		wantLogged(t, logged, "metric [jobs_total] only takes finite numbers")

		time.Sleep(1)
		jobs.Add(-1)
		jobs.Add(-1)
		wantLogged(t, logged, "counter [jobs_total] cannot go down")
	})
}

func TestReporterRemembersALimitedNumberOfMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		count := 0
		r := newReporter(slog.New(logFunc(func(string) { count++ })), Report)
		for i := range 1500 {
			r.report(strconv.Itoa(i))
		}
		if count != 1000 || len(r.seen) != 1000 {
			t.Errorf("logged %d and remembered %d messages, want 1000", count, len(r.seen))
		}

		time.Sleep(time.Hour)
		r.report("new")
		if count != 1001 || len(r.seen) != 1 {
			t.Errorf("logged %d and remembered %d messages, want 1001 and 1", count, len(r.seen))
		}
	})
}

func TestReportsGoToTheCurrentDefaultLogger(t *testing.T) {
	m := newMetrics(t, Config{Mistakes: Report})
	logged := captureDefaultLogger(t)
	m.Counter("a-b", "")
	wantLogged(t, logged, "invalid metric name [a-b]")
}

func captureDefaultLogger(t *testing.T) *[]string {
	logged := new([]string)
	previous := slog.Default()
	slog.SetDefault(slog.New(logFunc(func(message string) { *logged = append(*logged, message) })))
	t.Cleanup(func() {
		slog.SetDefault(previous)
		log.SetOutput(os.Stderr)
	})
	return logged
}

func TestUndefinedHandles(t *testing.T) {
	var noCounter *Counter
	var noGauge *Gauge
	var noHistogram *Histogram
	counterMessage := "a counter was used before it was defined"
	gaugeMessage := "a gauge was used before it was defined"
	histogramMessage := "a histogram was used before it was defined"
	calls := []struct {
		want string
		run  func()
	}{
		{counterMessage, func() { noCounter.Inc() }},
		{counterMessage, func() { noCounter.Add(1, "a") }},
		{counterMessage, func() { new(Counter).Inc() }},
		{gaugeMessage, func() { noGauge.Inc() }},
		{gaugeMessage, func() { noGauge.Dec() }},
		{gaugeMessage, func() { noGauge.Add(1) }},
		{gaugeMessage, func() { noGauge.Sub(1) }},
		{gaugeMessage, func() { noGauge.Set(1) }},
		{gaugeMessage, func() { new(Gauge).Set(1) }},
		{histogramMessage, func() { noHistogram.Observe(1) }},
		{histogramMessage, func() { noHistogram.ObserveSince(time.Now()) }},
		{histogramMessage, func() { new(Histogram).Observe(1) }},
	}

	reporting(t, Config{})
	for _, call := range calls {
		wantPanic(t, call.want, call.run)
	}

	previous := undefined
	undefined = newReporter(nil, Report)
	t.Cleanup(func() { undefined = previous })
	logged := captureDefaultLogger(t)
	for _, call := range calls {
		call.run()
	}
	wantLogged(t, logged, counterMessage, gaugeMessage, histogramMessage)
}

func TestLogHandlerMayRecord(t *testing.T) {
	var m *Metrics
	var events *Counter
	count := 0
	m = newMetrics(t, Config{Mistakes: Report, Logger: slog.New(logFunc(func(string) {
		count++
		events.Inc()
		m.Counter("invalid-"+strconv.Itoa(count), "")
	}))})
	events = m.Counter("log_events_total", "Log events")

	m.Counter("invalid-0", "")

	if count != 1000 {
		t.Errorf("logged %d messages, want 1000", count)
	}
	wantLine(t, m, "log_events_total 1000")
}

func TestLogHandlerPanics(t *testing.T) {
	m := newMetrics(t, Config{Mistakes: Report, Logger: slog.New(logFunc(func(string) { panic("log") }))})
	jobs := m.Counter("jobs_total", "Jobs")
	jobs.Add(-1)
	jobs.Inc()
	m.Gauge("jobs_total", "Jobs").Inc()
	wantLine(t, m, "jobs_total 1")
}
