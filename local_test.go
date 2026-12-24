package metrics

import (
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

func render(t *testing.T, m *Metrics) string {
	t.Helper()
	text, err := m.Render()
	if err != nil {
		t.Fatal(err)
	}
	return text
}

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	response := httptest.NewRecorder()
	m.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("status %d: %s", response.Code, response.Body)
	}
	return response.Body.String()
}

func hasLine(text, line string) bool {
	return slices.Contains(strings.Split(text, "\n"), line)
}

func wantLine(t *testing.T, m *Metrics, line string) {
	t.Helper()
	if text := render(t, m); !hasLine(text, line) {
		t.Errorf("no line %q in:\n%s", line, text)
	}
}

func recordEachKind(t *testing.T) *Metrics {
	m := newMetrics(t, Config{Namespace: "app", DefaultLabels: [][2]string{{"environment", "te\xFFst"}}})
	jobs := m.Counter("jobs_total", "Finished jobs", "queue", "result")
	jobs.Inc("mail", "done")
	jobs.Add(2.5, "mail", "done")
	jobs.Add(0, "mail", "failed")
	open := m.Gauge("open_connections", "")
	open.Set(10)
	open.Inc()
	open.Dec()
	open.Add(3)
	open.Sub(5)
	seconds := m.Histogram("send_seconds", "Time to send", []float64{0.1, 1}, "provider")
	seconds.Observe(0.1, "ses")
	seconds.Observe(0.5, "ses")
	seconds.Observe(2, "ses")
	return m
}

const eachKind = `# HELP app_jobs_total Finished jobs
# TYPE app_jobs_total counter
app_jobs_total{environment="te?st",queue="mail",result="done"} 3.5
app_jobs_total{environment="te?st",queue="mail",result="failed"} 0
# HELP app_open_connections app_open_connections
# TYPE app_open_connections gauge
app_open_connections{environment="te?st"} 8
# HELP app_send_seconds Time to send
# TYPE app_send_seconds histogram
app_send_seconds_bucket{environment="te?st",provider="ses",le="0.1"} 1
app_send_seconds_bucket{environment="te?st",provider="ses",le="1"} 2
app_send_seconds_bucket{environment="te?st",provider="ses",le="+Inf"} 3
app_send_seconds_sum{environment="te?st",provider="ses"} 2.6
app_send_seconds_count{environment="te?st",provider="ses"} 3
`

func TestRendersLocalMetrics(t *testing.T) {
	if got := render(t, recordEachKind(t)); got != eachKind {
		t.Errorf("got:\n%s\nwant:\n%s", got, eachKind)
	}
}

func TestHandlerServesTheSameText(t *testing.T) {
	if got := scrape(t, recordEachKind(t)); got != eachKind {
		t.Errorf("got:\n%s\nwant:\n%s", got, eachKind)
	}
}

func TestHelpIsValidUTF8(t *testing.T) {
	m := newMetrics(t, Config{})
	m.Counter("jobs_total", "Jobs \xFF done").Inc()
	if text := scrape(t, m); !hasLine(text, "# HELP jobs_total Jobs ? done") {
		t.Errorf("got:\n%s", text)
	}
}

func TestEmptyNamespace(t *testing.T) {
	m := newMetrics(t, Config{})
	m.Counter("jobs_total", "Jobs").Inc()
	wantLine(t, m, "jobs_total 1")
}

func TestMetricWithoutLabelsStartsAtZero(t *testing.T) {
	m := newMetrics(t, Config{})
	m.Counter("jobs_total", "")
	m.Gauge("open", "")
	m.Histogram("seconds", "", nil)
	m.Counter("labelled_total", "", "queue")
	for _, line := range []string{"jobs_total 0", "open 0", "seconds_count 0"} {
		wantLine(t, m, line)
	}
	if text := render(t, m); strings.Contains(text, "labelled_total") {
		t.Errorf("a series was made up:\n%s", text)
	}
}

func TestDefaultBuckets(t *testing.T) {
	m := newMetrics(t, Config{})
	m.Histogram("a", "", nil).Observe(1)
	m.Histogram("b", "", []float64{}).Observe(1)
	var want strings.Builder
	for _, bucket := range []string{
		"0.005", "0.01", "0.025", "0.05", "0.075", "0.1", "0.25", "0.5", "0.75", "1", "2.5", "5", "7.5", "10", "+Inf",
	} {
		count := " 1\n"
		if strings.HasPrefix(bucket, "0.") {
			count = " 0\n"
		}
		want.WriteString(`_bucket{le="` + bucket + `"}` + count)
	}
	text := render(t, m)
	for _, name := range []string{"a", "b"} {
		if !strings.Contains(text, name+strings.ReplaceAll(strings.TrimSpace(want.String()), "\n", "\n"+name)) {
			t.Errorf("other buckets for %s:\n%s", name, text)
		}
	}

	m = newMetrics(t, Config{DefaultBuckets: []float64{3}})
	m.Histogram("a", "", nil).Observe(1)
	wantLine(t, m, `a_bucket{le="3"} 1`)
	if text := render(t, m); strings.Count(text, "a_bucket") != 2 {
		t.Errorf("want two buckets:\n%s", text)
	}
}

func TestSameDefinitionTwiceIsOneMetric(t *testing.T) {
	m := newMetrics(t, Config{Namespace: "app"})
	m.Counter("jobs_total", "Jobs", "queue").Inc("mail")
	m.Counter("jobs_total", "Other help", "queue").Inc("mail")
	m.Histogram("seconds", "", nil).Observe(1)
	m.Histogram("seconds", "", standardBuckets).Observe(1)
	wantLine(t, m, `app_jobs_total{queue="mail"} 2`)
	wantLine(t, m, "app_seconds_count 2")
}

func TestDifferentDefinitionKeepsTheFirst(t *testing.T) {
	for _, test := range []struct {
		name   string
		define func(m *Metrics)
	}{
		{"kind", func(m *Metrics) { m.Gauge("seconds", "", "queue", "result").Inc("mail", "done") }},
		{"labels", func(m *Metrics) { m.Histogram("seconds", "", []float64{1, 2}, "queue").Observe(1, "mail") }},
		{"order", func(m *Metrics) {
			m.Histogram("seconds", "", []float64{1, 2}, "result", "queue").Observe(1, "mail", "done")
		}},
		{"buckets", func(m *Metrics) {
			m.Histogram("seconds", "", []float64{1, 3}, "queue", "result").Observe(1, "mail", "done")
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			m, logged := reporting(t, Config{})
			first := m.Histogram("seconds", "", []float64{1, 2}, "queue", "result")
			first.Observe(1, "mail", "done")
			before := render(t, m)

			test.define(m)
			wantLogged(t, logged, "metric [seconds] is already defined differently")
			if after := render(t, m); after != before {
				t.Errorf("got:\n%s\nwant:\n%s", after, before)
			}

			first.Observe(1, "mail", "done")
			wantLine(t, m, `seconds_count{queue="mail",result="done"} 2`)
		})
	}
}

func TestInvalidDefinitions(t *testing.T) {
	counter := func(name string, labels ...string) func(*Metrics) {
		return func(m *Metrics) {
			c := m.Counter(name, "", labels...)
			c.Inc()
			c.Add(-1, "a", "b", "c")
		}
	}
	histogram := func(buckets []float64, labels ...string) func(*Metrics) {
		return func(m *Metrics) {
			h := m.Histogram("seconds", "", buckets, labels...)
			h.Observe(1)
			h.ObserveSince(time.Now(), "a", "b", "c")
		}
	}
	gauge := func(m *Metrics) {
		g := m.Gauge("1a", "")
		g.Inc()
		g.Set(math.NaN())
	}
	badBuckets := "histogram [seconds]: buckets must be finite and ascending"
	withLe := Config{DefaultLabels: [][2]string{{"le", "a"}}}
	for _, test := range []struct {
		name   string
		config Config
		define func(*Metrics)
		want   string
	}{
		{"empty name", Config{}, counter(""), "invalid metric name []"},
		{"empty name after a namespace", Config{Namespace: "app"}, counter(""), "invalid metric name []"},
		{"digit first", Config{}, gauge, "invalid metric name [1a]"},
		{"digit after a namespace", Config{Namespace: "app"}, counter("1a"), "invalid metric name [1a]"},
		{"dash", Config{}, counter("a-b"), "invalid metric name [a-b]"},
		{"not ASCII", Config{}, counter("é"), "invalid metric name [é]"},
		{"empty label", Config{}, counter("jobs", ""), "metric [jobs]: invalid label name []"},
		{"label with a digit first", Config{}, counter("jobs", "1a"), "metric [jobs]: invalid label name [1a]"},
		{"label with a colon", Config{}, counter("jobs", "a:b"), "metric [jobs]: invalid label name [a:b]"},
		{"reserved label", Config{}, counter("jobs", "__a"), "metric [jobs]: invalid label name [__a]"},
		{"label not ASCII", Config{}, counter("jobs", "é"), "metric [jobs]: invalid label name [é]"},
		{"repeated label", Config{}, counter("jobs", "a", "b", "a"), "metric [jobs]: label [a] is listed twice"},
		{
			"default label", Config{DefaultLabels: [][2]string{{"environment", "test"}}},
			counter("jobs", "environment"), "metric [jobs]: label [environment] is also a default label",
		},
		{"le", Config{}, histogram(nil, "le"), "histogram [seconds] cannot use the label [le]"},
		{"le as a default label", withLe, histogram(nil), "histogram [seconds] cannot use the label [le]"},
		{"equal buckets", Config{}, histogram([]float64{1, 1}), badBuckets},
		{"descending buckets", Config{}, histogram([]float64{2, 1}), badBuckets},
		{"infinite bucket", Config{}, histogram([]float64{1, math.Inf(1)}), badBuckets},
		{"bucket without a number", Config{}, histogram([]float64{math.NaN()}), badBuckets},
	} {
		t.Run(test.name, func(t *testing.T) {
			m, logged := reporting(t, test.config)
			test.define(m)
			wantLogged(t, logged, test.want)
			if text := render(t, m); text != "" {
				t.Errorf("rendered:\n%s", text)
			}
		})
	}

	m := newMetrics(t, withLe)
	m.Counter("a:b", "", "_a1").Inc("x")
	wantLine(t, m, `a:b{_a1="x",le="a"} 1`)
}

func TestInvalidSettings(t *testing.T) {
	badBuckets := "the default buckets must be finite and ascending, and at least one"
	for _, test := range []struct {
		name   string
		config Config
		want   string
	}{
		{"namespace", Config{Namespace: "my-app"}, "invalid namespace [my-app]"},
		{"namespace with a digit first", Config{Namespace: "1a"}, "invalid namespace [1a]"},
		{"default label", Config{DefaultLabels: [][2]string{{"a-b", "secret"}}}, "invalid default label name [a-b]"},
		{"reserved default label", Config{DefaultLabels: [][2]string{{"__a", ""}}}, "invalid default label name [__a]"},
		{"repeated default label", Config{DefaultLabels: [][2]string{{"a", "1"}, {"a", "2"}}}, "default label [a] is set twice"},
		{"no buckets", Config{DefaultBuckets: []float64{}}, badBuckets},
		{"equal buckets", Config{DefaultBuckets: []float64{1, 1}}, badBuckets},
		{"infinite bucket", Config{DefaultBuckets: []float64{math.Inf(-1), 1}}, badBuckets},
		{"bucket without a number", Config{DefaultBuckets: []float64{math.NaN()}}, badBuckets},
	} {
		t.Run(test.name, func(t *testing.T) {
			m, err := New(test.config)
			if m != nil || err == nil || err.Error() != test.want {
				t.Errorf("got %v and error %v, want error %q", m, err, test.want)
			}
		})
	}
}

func TestBadCallsDoNothing(t *testing.T) {
	m, logged := reporting(t, Config{})
	jobs := m.Counter("jobs_total", "", "queue", "result")
	open := m.Gauge("open", "")
	seconds := m.Histogram("seconds", "", nil, "provider")

	jobs.Inc("secret")
	jobs.Inc("secret", "b", "c")
	open.Set(1, "secret")
	seconds.Observe(1)
	wantLogged(t, logged,
		"metric [jobs_total] takes 2 labels (queue, result), got 1",
		"metric [jobs_total] takes 2 labels (queue, result), got 3",
		"metric [open] takes no labels, got 1",
		"metric [seconds] takes 1 label (provider), got 0",
	)

	jobs.Add(-1, "a", "b")
	for _, value := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		jobs.Add(value, "a", "b")
		open.Add(value)
		open.Sub(value)
		open.Set(value)
		seconds.Observe(value, "a")
	}
	wantLogged(t, logged,
		"counter [jobs_total] cannot go down",
		"metric [jobs_total] only takes finite numbers",
		"metric [open] only takes finite numbers",
		"metric [seconds] only takes finite numbers",
	)
	if text := render(t, m); text != "# HELP open open\n# TYPE open gauge\nopen 0\n" {
		t.Errorf("rendered:\n%s", text)
	}
}

func TestObserveSinceWithDefer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMetrics(t, Config{})
		seconds := m.Histogram("seconds", "", []float64{1, 5}, "how")
		failed := errors.New("failed")
		run := func(how string) error {
			defer seconds.ObserveSince(time.Now(), how)
			time.Sleep(2 * time.Second)
			switch how {
			case "error":
				return failed
			case "panic":
				panic(failed)
			}
			return nil
		}

		if err := run("return"); err != nil {
			t.Error(err)
		}
		if err := run("error"); err != failed {
			t.Errorf("got %v, want %v", err, failed)
		}
		wantPanic(t, failed, func() { _ = run("panic") })

		for _, how := range []string{"return", "error", "panic"} {
			wantLine(t, m, `seconds_sum{how="`+how+`"} 2`)
			wantLine(t, m, `seconds_count{how="`+how+`"} 1`)
		}
	})
}

func TestLabelValuesAreCleaned(t *testing.T) {
	m := newMetrics(t, Config{})
	jobs := m.Counter("jobs_total", "", "queue")
	long := strings.Repeat("a", 200)
	jobs.Inc("\xE2\x82")
	jobs.Inc(long + "b")
	jobs.Inc(long + "c")
	wantLine(t, m, `jobs_total{queue="?"} 1`)
	wantLine(t, m, `jobs_total{queue="`+long+`"} 2`)
}

func TestAppRegistry(t *testing.T) {
	registry := prometheus.NewPedanticRegistry()
	own := prometheus.NewCounter(prometheus.CounterOpts{Name: "own_total", Help: "Own"})
	labelled := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "labelled_total", Help: "Labelled", ConstLabels: prometheus.Labels{"environment": "other"},
	})
	registry.MustRegister(own, labelled)
	own.Inc()

	m, logged := reporting(t, Config{Registry: registry, DefaultLabels: [][2]string{{"environment", "test"}}})
	m.Counter("jobs_total", "").Inc()
	m.Gauge("own_total", "Other").Set(5)
	m.Counter("labelled_total", "Labelled").Add(5)
	wantLogged(t, logged,
		"metric [own_total] is already in the registry",
		"metric [labelled_total] is already in the registry",
	)
	want := `# HELP jobs_total jobs_total
# TYPE jobs_total counter
jobs_total{environment="test"} 1
# HELP labelled_total Labelled
# TYPE labelled_total counter
labelled_total{environment="other"} 0
# HELP own_total Own
# TYPE own_total counter
own_total 1
`
	if got := scrape(t, m); got != want {
		t.Errorf("got:\n%s\nwant:\n%s", got, want)
	}
}

func TestOneOfTwoMetricsGetsTheName(t *testing.T) {
	for range 2000 {
		registry := prometheus.NewRegistry()
		start := make(chan struct{})
		var defined atomic.Int32
		var group sync.WaitGroup
		for _, environment := range []string{"a", "b"} {
			m := newMetrics(t, Config{Registry: registry, DefaultLabels: [][2]string{{"environment", environment}}})
			group.Go(func() {
				<-start
				if _, err := m.findOrAdd(kindCounter, "jobs_total", "", nil, nil, false); err == nil {
					defined.Add(1)
				}
			})
		}
		close(start)
		group.Wait()
		if got := defined.Load(); got != 1 {
			t.Fatalf("defined by %d", got)
		}
	}
}

func TestProcessMetrics(t *testing.T) {
	filled := func(options ...func(*prometheus.Registry)) *prometheus.Registry {
		registry := prometheus.NewRegistry()
		registry.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
		for _, option := range options {
			option(registry)
		}
		return registry
	}
	for _, test := range []struct {
		name     string
		registry *prometheus.Registry
	}{
		{"own registry", nil},
		{"empty registry", prometheus.NewRegistry()},
		{"registry with process metrics", filled(func(r *prometheus.Registry) {
			r.MustRegister(collectors.NewGoCollector())
		})},
		{"registry with runtime metrics", filled(func(r *prometheus.Registry) {
			r.MustRegister(collectors.NewGoCollector(collectors.WithGoCollectorRuntimeMetrics(collectors.MetricsAll)))
		})},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := newMetrics(t, Config{Namespace: "app", ProcessMetrics: true, Registry: test.registry})
			text := scrape(t, m)
			if strings.Count(text, "\ngo_goroutines ") != 1 {
				t.Errorf("want one go_goroutines:\n%s", text)
			}
			if runtime.GOOS == "linux" && strings.Count(text, "\nprocess_open_fds ") != 1 {
				t.Errorf("want one process_open_fds:\n%s", text)
			}
		})
	}

	if text := render(t, newMetrics(t, Config{})); text != "" {
		t.Errorf("process metrics without the setting:\n%s", text)
	}
}

func TestOneCollisionKeepsTheScrape(t *testing.T) {
	m := newMetrics(t, Config{})
	m.Histogram("duration", "", nil, "path").Observe(1, "secret")
	m.Gauge("duration_sum", "", "path").Set(1, "secret")
	m.Counter("jobs_total", "").Inc()

	if text := scrape(t, m); !hasLine(text, "jobs_total 1") {
		t.Errorf("the other metric is gone:\n%s", text)
	}
	text, err := m.Render()
	if !hasLine(text, "jobs_total 1") {
		t.Errorf("the other metric is gone:\n%s", text)
	}
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Errorf("got error %v, want one without label values", err)
	}
	if errors.Unwrap(err) == nil {
		t.Error("the cause is gone")
	}
}

func TestCallerCanChangeItsSlices(t *testing.T) {
	defaults := [][2]string{{"environment", "test"}}
	defaultBuckets := []float64{1, 2}
	m := newMetrics(t, Config{DefaultLabels: defaults, DefaultBuckets: defaultBuckets})
	defaults[0] = [2]string{"changed", "changed"}
	defaultBuckets[0] = 9

	labels := []string{"queue"}
	buckets := []float64{3, 4}
	first := m.Histogram("first", "", buckets, labels...)
	labels[0], buckets[0] = "changed", 9
	values := []string{"mail"}
	first.Observe(1, values...)
	values[0] = "changed"
	m.Histogram("first", "", []float64{3, 4}, "queue").Observe(1, "mail")
	m.Histogram("second", "", nil).Observe(1)

	wantLine(t, m, `first_bucket{environment="test",queue="mail",le="3"} 2`)
	wantLine(t, m, `second_bucket{environment="test",le="1"} 1`)
}

func TestManyGoroutines(t *testing.T) {
	m := newMetrics(t, Config{})
	jobs := m.Counter("jobs_total", "", "queue")
	open := m.Gauge("open", "")
	seconds := m.Histogram("seconds", "", []float64{1}, "queue")

	var recording, others sync.WaitGroup
	done := make(chan struct{})
	for range 2 {
		others.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
					m.Counter("jobs_total", "", "queue")
					m.Counter("other_total", "").Inc()
					if _, err := m.Render(); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	for range 8 {
		recording.Go(func() {
			for range 10_000 {
				jobs.Inc("mail")
				open.Inc()
				seconds.Observe(1, "mail")
			}
		})
	}
	recording.Wait()
	close(done)
	others.Wait()

	for _, line := range []string{
		`jobs_total{queue="mail"} 80000`, "open 80000",
		`seconds_bucket{queue="mail",le="1"} 80000`, `seconds_sum{queue="mail"} 80000`,
	} {
		wantLine(t, m, line)
	}
}
