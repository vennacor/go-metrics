// Package metrics defines and serves Prometheus metrics. Recording never breaks the app: a mistake
// panics only under go test, and is logged otherwise.
package metrics

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/common/expfmt"
)

var standardBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Config holds the settings for New. The zero value works.
type Config struct {
	// Namespace is put before every metric's name with an underscore. An empty one leaves names as
	// they are.
	Namespace string
	// DefaultLabels are name and value pairs that every metric gets.
	DefaultLabels [][2]string
	// DefaultBuckets are for histograms that are defined without buckets. Nil means the standard
	// list, from 0.005 to 10. An empty list that is not nil is an error.
	DefaultBuckets []float64
	// ProcessMetrics adds the process and Go runtime metrics of the official client, without the
	// namespace. A registry that already has them keeps its own.
	ProcessMetrics bool
	// Registry is an existing registry to add the metrics to, so that both are served together.
	// Nil means a new one.
	Registry *prometheus.Registry
	// Logger receives reports. Nil means slog.Default() at the time of the report.
	Logger *slog.Logger
	// Mistakes says what a mistake does. Zero means Panic under go test and Report otherwise.
	Mistakes Mistakes
	// Shared holds the settings for metrics that several apps add up in one Redis. Nil means none.
	Shared *Shared
}

// Metrics defines and serves metrics. It can be used from any goroutine.
type Metrics struct {
	namespace   string
	defaults    [][2]string
	buckets     []float64
	registry    *prometheus.Registry
	reporter    *reporter
	mu          sync.Mutex
	instruments map[string]*instrument
	fake        *Fake
	store       *store
	buffer      *buffer
}

// New checks the settings and returns a Metrics that uses them.
func New(config Config) (*Metrics, error) {
	if config.Namespace != "" && !isMetricName(config.Namespace) {
		return nil, fmt.Errorf("invalid namespace [%s]", config.Namespace)
	}
	defaults, err := cleanDefaultLabels("default label", config.DefaultLabels)
	if err != nil {
		return nil, err
	}
	if config.DefaultBuckets == nil {
		config.DefaultBuckets = standardBuckets
	}
	if !areBuckets(config.DefaultBuckets) {
		return nil, errors.New("the default buckets must be finite and ascending, and at least one")
	}

	var store *store
	if config.Shared != nil {
		if store, err = newStore(config.Shared); err != nil {
			return nil, err
		}
	}
	registry := config.Registry
	if registry == nil {
		registry = prometheus.NewRegistry()
	}
	if config.ProcessMetrics {
		// These can only fail because the registry already has the metrics.
		_ = registry.Register(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
		_ = registry.Register(collectors.NewGoCollector())
	}
	m := &Metrics{
		namespace:   config.Namespace,
		defaults:    defaults,
		buckets:     slices.Clone(config.DefaultBuckets),
		registry:    registry,
		reporter:    newReporter(config.Logger, config.Mistakes),
		instruments: map[string]*instrument{},
		store:       store,
	}
	if store != nil {
		m.buffer = newBuffer(newSender(store.address), m.reporter)
	}
	return m, nil
}

// Counter defines a counter, or returns the one already defined this way.
func (m *Metrics) Counter(name, help string, labels ...string) *Counter {
	return &Counter{m.define(kindCounter, name, help, nil, labels, false)}
}

// Gauge defines a gauge, or returns the one already defined this way.
func (m *Metrics) Gauge(name, help string, labels ...string) *Gauge {
	return &Gauge{m.define(kindGauge, name, help, nil, labels, false)}
}

// Histogram defines a histogram, or returns the one already defined this way. Nil or empty buckets
// mean the default ones.
func (m *Metrics) Histogram(name, help string, buckets []float64, labels ...string) *Histogram {
	return &Histogram{m.define(kindHistogram, name, help, buckets, labels, false)}
}

// SharedCounter defines a counter that several apps add up in Redis, or returns the one already
// defined this way. Handler and Render do not contain it.
func (m *Metrics) SharedCounter(name, help string, labels ...string) *Counter {
	return &Counter{m.define(kindCounter, name, help, nil, labels, true)}
}

// SharedHistogram defines a histogram that several apps add up in Redis, or returns the one already
// defined this way. Nil or empty buckets mean the default ones. Handler and Render do not contain it.
func (m *Metrics) SharedHistogram(name, help string, buckets []float64, labels ...string) *Histogram {
	return &Histogram{m.define(kindHistogram, name, help, buckets, labels, true)}
}

func (m *Metrics) define(
	kind kind, name, help string, buckets []float64, labels []string, shared bool,
) *instrument {
	i, err := m.findOrAdd(kind, name, help, buckets, labels, shared)
	if err != nil {
		m.reporter.mistake(err.Error())
		return inert
	}
	return i
}

func (m *Metrics) findOrAdd(
	kind kind, name, help string, buckets []float64, labels []string, shared bool,
) (*instrument, error) {
	namespace, defaults := m.namespace, m.defaults
	if shared && m.fake == nil {
		if m.store == nil {
			return nil, fmt.Errorf("metric [%s] is shared, but there are no shared settings", name)
		}
		namespace, defaults = m.store.namespace, m.store.defaults
	}
	if kind == kindHistogram && len(buckets) == 0 {
		buckets = m.buckets
	}
	d, err := newDefinition(kind, namespace, name, help, labels, defaults, buckets)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if known, ok := m.instruments[name]; ok {
		if known.shared != shared {
			where := "local"
			if known.shared {
				where = "shared"
			}
			return nil, fmt.Errorf("metric [%s] is already defined as a %s metric", name, where)
		}
		if !known.matches(d) {
			return nil, fmt.Errorf("metric [%s] is already defined differently", name)
		}
		return known, nil
	}
	i := &instrument{definition: d, reporter: m.reporter, fake: m.fake, shared: shared}
	switch {
	case m.fake != nil:
	case shared:
		i.buffer = m.buffer
		i.held = m.buffer.hold(newSharedMetric(d, m.store.prefix, m.store.maxSeries(name)), d.buckets)
	default:
		i.vector = newVector(d)
		if len(d.labels) == 0 {
			i.series(nil)
		}
		if !register(m.registry, d.name, i.vector) {
			return nil, fmt.Errorf("metric [%s] is already in the registry", name)
		}
	}
	m.instruments[name] = i
	return i, nil
}

// Flush sends the shared metrics that were recorded so far and waits for that at most one second.
func (m *Metrics) Flush() {
	if m.buffer != nil {
		m.buffer.flush()
	}
}

// Close sends the shared metrics that were recorded so far, waits for that at most about one second,
// and ends the connection. Call it before the process exits. Shared metrics that are recorded later
// are dropped, and local ones keep working.
func (m *Metrics) Close() {
	if m.buffer != nil {
		m.buffer.close()
	}
}

var errNameIsFree = errors.New("the name is free")

// nameProbe is always refused: by its first descriptor if the name is taken, else by its second.
type nameProbe string

func (p nameProbe) Describe(descriptors chan<- *prometheus.Desc) {
	descriptors <- prometheus.NewDesc(string(p), "github.com/vennacor/go-metrics", []string{"probe"}, nil)
	descriptors <- prometheus.NewInvalidDesc(errNameIsFree)
}

func (nameProbe) Collect(chan<- prometheus.Metric) {}

var registering sync.Mutex

// register probes first because Register accepts a name twice when only default label values differ.
func register(registry *prometheus.Registry, name string, vector prometheus.Collector) bool {
	registering.Lock()
	defer registering.Unlock()
	return errors.Is(registry.Register(nameProbe(name)), errNameIsFree) && registry.Register(vector) == nil
}

// Handler serves the metrics to Prometheus. If some cannot be gathered, it serves the others.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError})
}

// Render returns the metrics in the Prometheus text format. If some cannot be gathered, it returns
// the others and an error. The error's cause, from errors.Unwrap, may contain label values.
func (m *Metrics) Render() (string, error) {
	families, err := m.registry.Gather()
	var text strings.Builder
	encoder := expfmt.NewEncoder(&text, expfmt.NewFormat(expfmt.TypeTextPlain))
	for _, family := range families {
		err = errors.Join(err, encoder.Encode(family))
	}
	if err != nil {
		err = &renderError{err}
	}
	return text.String(), err
}

type renderError struct{ cause error }

func (*renderError) Error() string   { return "some metrics could not be rendered" }
func (e *renderError) Unwrap() error { return e.cause }
