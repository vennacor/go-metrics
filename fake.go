package metrics

import (
	"maps"
	"math"
	"slices"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

type call struct {
	op     operation
	name   string
	labels []string
	value  float64
}

// Fake remembers what a test records, instead of serving or sending it. Assertions take names
// without a namespace and any of the metric's labels. Nil labels match every series.
type Fake struct {
	t       testing.TB
	metrics *Metrics
	mu      sync.Mutex
	ended   bool
	calls   []call
}

// NewFake returns a Fake for one test. A mistake fails the test and lets it go on.
func NewFake(t testing.TB) *Fake {
	f := &Fake{t: t}
	f.metrics = &Metrics{
		buckets:     standardBuckets,
		registry:    prometheus.NewRegistry(),
		reporter:    &reporter{fail: f.fail},
		instruments: map[string]*instrument{},
		fake:        f,
	}
	t.Cleanup(func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.ended = true
	})
	return f
}

// Metrics returns the metrics to give to the code under test.
func (f *Fake) Metrics() *Metrics {
	return f.metrics
}

// AssertIncremented passes if a counter or gauge was increased by more than zero.
func (f *Fake) AssertIncremented(name string, labels map[string]string) {
	f.t.Helper()
	if increases, ok := f.matching(opAdd, name, labels); ok && len(increases) == 0 {
		f.t.Errorf("metric [%s] was not incremented", name)
	}
}

// AssertIncrementedBy passes if the increases add up to by. Decreases are not subtracted.
func (f *Fake) AssertIncrementedBy(name string, labels map[string]string, by float64) {
	f.t.Helper()
	increases, ok := f.matching(opAdd, name, labels)
	if !ok {
		return
	}
	if len(increases) == 0 {
		f.t.Errorf("metric [%s] was not incremented", name)
		return
	}
	sum := 0.0
	for _, value := range increases {
		sum += value
	}
	if !isClose(sum, by) {
		f.t.Errorf("metric [%s] was not incremented by the expected amount", name)
	}
}

// AssertSet passes if the last Set of a gauge was to value. Other changes of the gauge do not count.
func (f *Fake) AssertSet(name string, labels map[string]string, value float64) {
	f.t.Helper()
	switch values, ok := f.matching(opSet, name, labels); {
	case !ok:
	case len(values) == 0:
		f.t.Errorf("metric [%s] was never set", name)
	case !isClose(values[len(values)-1], value):
		f.t.Errorf("metric [%s] was not last set to the expected value", name)
	}
}

// AssertObserved passes if a histogram observed a value.
func (f *Fake) AssertObserved(name string, labels map[string]string) {
	f.t.Helper()
	if values, ok := f.matching(opObserve, name, labels); ok && len(values) == 0 {
		f.t.Errorf("metric [%s] was never observed", name)
	}
}

// AssertObservedTimes passes if a histogram observed exactly this many values.
func (f *Fake) AssertObservedTimes(name string, labels map[string]string, times int) {
	f.t.Helper()
	if values, ok := f.matching(opObserve, name, labels); ok && len(values) != times {
		f.t.Errorf("metric [%s] was not observed %d time(s)", name, times)
	}
}

// AssertNothingRecorded passes if nothing was recorded. Defining a metric records nothing.
func (f *Fake) AssertNothingRecorded() {
	f.t.Helper()
	if calls := f.recorded(); len(calls) > 0 {
		f.t.Errorf("metric [%s] was recorded", calls[0].name)
	}
}

func (f *Fake) matching(op operation, name string, labels map[string]string) ([]float64, bool) {
	f.t.Helper()
	f.metrics.mu.Lock()
	known, ok := f.metrics.instruments[name]
	f.metrics.mu.Unlock()
	if !ok {
		f.t.Errorf("metric [%s] is not defined", name)
		return nil, false
	}
	expected := make(map[int]string, len(labels))
	for _, label := range slices.Sorted(maps.Keys(labels)) {
		position := slices.Index(known.labels, label)
		if position < 0 {
			f.t.Errorf("metric [%s] has no label [%s]", name, label)
			return nil, false
		}
		expected[position] = clean(labels[label])
	}

	var values []float64
calls:
	for _, call := range f.recorded() {
		if call.op != op || call.name != name || op == opAdd && call.value <= 0 {
			continue
		}
		for position, value := range expected {
			if call.labels[position] != value {
				continue calls
			}
		}
		values = append(values, call.value)
	}
	return values, true
}

func (f *Fake) recorded() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *Fake) add(c call) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
}

// fail holds the lock while it reports, so that the test cannot end in the meantime.
func (f *Fake) fail(message string) {
	f.t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.ended {
		f.t.Errorf("%s", message)
	}
}

func isClose(found, expected float64) bool {
	return math.Abs(found-expected) <= 1e-9
}
