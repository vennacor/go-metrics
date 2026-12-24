package metrics

import (
	"cmp"
	"fmt"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type operation int

const (
	opAdd operation = iota
	opSet
	opObserve
)

type instrument struct {
	*definition
	reporter *reporter
	vector   prometheus.Collector
}

var inert = &instrument{}

func newInstrument(d *definition, r *reporter) *instrument {
	help := strings.ToValidUTF8(cmp.Or(d.help, d.name), "?")
	options := prometheus.Opts{Name: d.name, Help: help, ConstLabels: prometheus.Labels{}}
	for _, label := range d.defaults {
		options.ConstLabels[label[0]] = label[1]
	}
	i := &instrument{definition: d, reporter: r}
	switch d.kind {
	case kindCounter:
		i.vector = prometheus.NewCounterVec(prometheus.CounterOpts(options), d.labels)
	case kindGauge:
		i.vector = prometheus.NewGaugeVec(prometheus.GaugeOpts(options), d.labels)
	case kindHistogram:
		i.vector = prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: options.Name, Help: options.Help, ConstLabels: options.ConstLabels, Buckets: d.buckets,
		}, d.labels)
	}
	if len(d.labels) == 0 {
		i.series(nil)
	}
	return i
}

func (i *instrument) series(values []string) any {
	switch vector := i.vector.(type) {
	case *prometheus.CounterVec:
		return vector.WithLabelValues(values...)
	case *prometheus.GaugeVec:
		return vector.WithLabelValues(values...)
	default:
		return vector.(*prometheus.HistogramVec).WithLabelValues(values...)
	}
}

func (i *instrument) record(op operation, value float64, labels []string) {
	if i == inert {
		return
	}
	if err := i.check(labels, value); err != nil {
		i.reporter.mistake(err.Error())
		return
	}
	values := make([]string, len(labels))
	for n, label := range labels {
		values[n] = clean(label)
	}
	switch series := i.series(values); op {
	case opAdd:
		series.(interface{ Add(float64) }).Add(value)
	case opSet:
		series.(prometheus.Gauge).Set(value)
	case opObserve:
		series.(prometheus.Observer).Observe(value)
	}
}

// handle has the fields of Counter, Gauge and Histogram, so a nil one of them converts to it.
type handle struct{ instrument *instrument }

func (h *handle) record(kind kind, op operation, value float64, labels []string) {
	if h == nil || h.instrument == nil {
		undefined.mistake(fmt.Sprintf("a %s was used before it was defined", kind))
		return
	}
	h.instrument.record(op, value, labels)
}

// Counter is a total that only goes up. It can be used from any goroutine.
type Counter struct{ instrument *instrument }

// Inc adds one. The label values are in the order of the definition.
func (c *Counter) Inc(labels ...string) {
	c.Add(1, labels...)
}

// Add adds by, which must be finite and not negative.
func (c *Counter) Add(by float64, labels ...string) {
	(*handle)(c).record(kindCounter, opAdd, by, labels)
}

// Gauge is a value that goes up and down. It can be used from any goroutine.
type Gauge struct{ instrument *instrument }

// Inc adds one. The label values are in the order of the definition.
func (g *Gauge) Inc(labels ...string) {
	g.Add(1, labels...)
}

// Dec subtracts one.
func (g *Gauge) Dec(labels ...string) {
	g.Add(-1, labels...)
}

// Add adds by, which must be finite.
func (g *Gauge) Add(by float64, labels ...string) {
	(*handle)(g).record(kindGauge, opAdd, by, labels)
}

// Sub subtracts by, which must be finite.
func (g *Gauge) Sub(by float64, labels ...string) {
	g.Add(-by, labels...)
}

// Set replaces the value with value, which must be finite.
func (g *Gauge) Set(value float64, labels ...string) {
	(*handle)(g).record(kindGauge, opSet, value, labels)
}

// Histogram counts observations in buckets. It can be used from any goroutine.
type Histogram struct{ instrument *instrument }

// Observe counts one observation of value, which must be finite. The label values are in the order
// of the definition.
func (h *Histogram) Observe(value float64, labels ...string) {
	(*handle)(h).record(kindHistogram, opObserve, value, labels)
}

// ObserveSince observes the seconds since start. Used with defer, it also records when the function
// returns an error or panics, and changes neither.
func (h *Histogram) ObserveSince(start time.Time, labels ...string) {
	h.Observe(time.Since(start).Seconds(), labels...)
}
