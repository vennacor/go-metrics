package metrics

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type recordingTB struct {
	testing.TB
	mu       sync.Mutex
	errors   []string
	cleanups []func()
	onError  func()
}

func (*recordingTB) Helper() {}

func (r *recordingTB) Cleanup(run func()) { r.cleanups = append(r.cleanups, run) }

func (r *recordingTB) Errorf(format string, args ...any) {
	if r.onError != nil {
		r.onError()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

func (r *recordingTB) end() {
	for _, run := range slices.Backward(r.cleanups) {
		run()
	}
}

func (r *recordingTB) want(t *testing.T, want ...string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Equal(r.errors, want) {
		t.Errorf("failed with %q, want %q", r.errors, want)
	}
	r.errors = nil
}

func newFake(t *testing.T) (*Fake, *recordingTB) {
	recorder := &recordingTB{TB: t}
	return NewFake(recorder), recorder
}

type labels = map[string]string

func recorded(t *testing.T) (*Fake, *recordingTB) {
	f, recorder := newFake(t)
	m := f.Metrics()
	jobs := m.Counter("jobs_total", "Jobs", "queue", "result")
	jobs.Add(2, "mail", "done")
	jobs.Inc("mail", "failed")
	jobs.Inc("sms", "done")
	open := m.Gauge("open", "Open", "pool")
	open.Set(3, "a")
	open.Set(7, "a")
	open.Set(1, "b")
	open.Inc("a")
	seconds := m.Histogram("seconds", "Seconds", nil, "provider")
	seconds.Observe(0.2, "ses")
	seconds.Observe(0, "ses")
	seconds.ObserveSince(time.Now(), "smtp")
	return f, recorder
}

func TestAssertIncremented(t *testing.T) {
	f, recorder := recorded(t)
	f.AssertIncremented("jobs_total", nil)
	f.AssertIncremented("jobs_total", labels{})
	f.AssertIncremented("jobs_total", labels{"queue": "mail"})
	f.AssertIncremented("jobs_total", labels{"result": "done", "queue": "sms"})
	f.AssertIncremented("open", labels{"pool": "a"})
	recorder.want(t)

	f.AssertIncremented("jobs_total", labels{"queue": "push"})
	f.AssertIncremented("jobs_total", labels{"queue": "sms", "result": "failed"})
	f.AssertIncremented("seconds", nil)
	f.AssertIncremented("open", labels{"pool": "b"})
	recorder.want(t,
		"metric [jobs_total] was not incremented",
		"metric [jobs_total] was not incremented",
		"metric [seconds] was not incremented",
		"metric [open] was not incremented",
	)
}

func TestAssertIncrementedBy(t *testing.T) {
	f, recorder := recorded(t)
	f.AssertIncrementedBy("jobs_total", nil, 4)
	f.AssertIncrementedBy("jobs_total", labels{"queue": "mail"}, 3)
	f.AssertIncrementedBy("jobs_total", labels{"result": "done"}, 3)
	sends := f.Metrics().Counter("sends_total", "Sends")
	sends.Add(0.1)
	sends.Add(0.2)
	f.AssertIncrementedBy("sends_total", nil, 0.3)
	recorder.want(t)

	for _, by := range []float64{2, 3.000_001, math.NaN(), math.Inf(1)} {
		f.AssertIncrementedBy("jobs_total", labels{"queue": "mail"}, by)
		recorder.want(t, "metric [jobs_total] was not incremented by the expected amount")
	}
	f.AssertIncrementedBy("jobs_total", labels{"queue": "push"}, 0)
	recorder.want(t, "metric [jobs_total] was not incremented")
}

func TestDecreasesAndZeroAreNotIncrements(t *testing.T) {
	f, recorder := newFake(t)
	open := f.Metrics().Gauge("open", "Open")
	open.Dec()
	open.Add(0)
	open.Sub(0)
	f.AssertIncremented("open", nil)
	recorder.want(t, "metric [open] was not incremented")

	open.Add(2)
	open.Sub(5)
	f.AssertIncrementedBy("open", nil, 2)
	recorder.want(t)
}

func TestAssertSet(t *testing.T) {
	f, recorder := recorded(t)
	f.AssertSet("open", labels{"pool": "a"}, 7)
	f.AssertSet("open", labels{"pool": "b"}, 1)
	f.AssertSet("open", nil, 1)
	recorder.want(t)

	f.AssertSet("open", labels{"pool": "a"}, 3)
	f.AssertSet("open", labels{"pool": "c"}, 3)
	f.AssertSet("jobs_total", nil, 1)
	recorder.want(t,
		"metric [open] was not last set to the expected value",
		"metric [open] was never set",
		"metric [jobs_total] was never set",
	)
}

func TestAssertObserved(t *testing.T) {
	f, recorder := recorded(t)
	f.AssertObserved("seconds", nil)
	f.AssertObserved("seconds", labels{"provider": "smtp"})
	f.AssertObservedTimes("seconds", nil, 3)
	f.AssertObservedTimes("seconds", labels{"provider": "ses"}, 2)
	f.AssertObservedTimes("seconds", labels{"provider": "push"}, 0)
	recorder.want(t)

	f.AssertObserved("seconds", labels{"provider": "push"})
	f.AssertObservedTimes("seconds", labels{"provider": "ses"}, 1)
	f.AssertObservedTimes("seconds", nil, 0)
	recorder.want(t,
		"metric [seconds] was never observed",
		"metric [seconds] was not observed 1 time(s)",
		"metric [seconds] was not observed 0 time(s)",
	)
}

func TestAssertNothingRecorded(t *testing.T) {
	f, recorder := newFake(t)
	open := f.Metrics().Gauge("open", "Open")
	f.Metrics().Histogram("seconds", "Seconds", nil, "provider")
	f.AssertNothingRecorded()
	recorder.want(t)

	open.Dec()
	f.AssertNothingRecorded()
	recorder.want(t, "metric [open] was recorded")
}

func TestAssertionsAboutWhatDoesNotExist(t *testing.T) {
	f, recorder := recorded(t)
	for _, test := range []struct {
		name   string
		labels labels
		want   string
	}{
		{"nope", nil, "metric [nope] is not defined"},
		{"jobs_total", labels{"queue": "mail", "size": "big", "colour": "red"}, "metric [jobs_total] has no label [colour]"},
	} {
		for _, assert := range []func(){
			func() { f.AssertIncremented(test.name, test.labels) },
			func() { f.AssertIncrementedBy(test.name, test.labels, 1) },
			func() { f.AssertSet(test.name, test.labels, 1) },
			func() { f.AssertObserved(test.name, test.labels) },
			func() { f.AssertObservedTimes(test.name, test.labels, 0) },
		} {
			assert()
			recorder.want(t, test.want)
		}
	}
}

func TestExpectedLabelValuesAreCleaned(t *testing.T) {
	f, recorder := newFake(t)
	jobs := f.Metrics().Counter("jobs_total", "Jobs", "queue")
	long := strings.Repeat("é", 300)
	jobs.Inc(long)
	jobs.Add(2, "a\xFF")
	f.AssertIncrementedBy("jobs_total", labels{"queue": long}, 1)
	f.AssertIncrementedBy("jobs_total", labels{"queue": strings.Repeat("é", 200)}, 1)
	f.AssertIncrementedBy("jobs_total", labels{"queue": "a\xFF"}, 2)
	f.AssertIncrementedBy("jobs_total", labels{"queue": "a?"}, 2)
	recorder.want(t)
}

func TestMistakesFailTheFakesTest(t *testing.T) {
	f, recorder := newFake(t)
	jobs := f.Metrics().Counter("jobs_total", "Jobs")
	jobs.Add(-1)
	jobs.Add(-1)
	jobs.Inc("mail")
	jobs.Add(math.NaN())
	recorder.want(t,
		"counter [jobs_total] cannot go down",
		"counter [jobs_total] cannot go down",
		"metric [jobs_total] takes no labels, got 1",
		"metric [jobs_total] only takes finite numbers",
	)

	f.Metrics().Gauge("jobs_total", "Jobs").Set(1)
	f.Metrics().Counter("100%s", "").Inc()
	recorder.want(t,
		"metric [jobs_total] is already defined differently",
		"invalid metric name [100%s]",
	)
	f.AssertNothingRecorded()
	recorder.want(t)

	jobs.Inc()
	f.AssertIncrementedBy("jobs_total", nil, 1)
	recorder.want(t)
}

func TestMistakeInAnHTTPHandler(t *testing.T) {
	f, recorder := newFake(t)
	jobs := f.Metrics().Counter("jobs_total", "Jobs", "queue")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		jobs.Inc()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	response, err := http.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Errorf("status %d", response.StatusCode)
	}
	recorder.want(t, "metric [jobs_total] takes 1 label (queue), got 0")
}

func TestNothingAfterTheTestEnded(t *testing.T) {
	f, recorder := newFake(t)
	jobs := f.Metrics().Counter("jobs_total", "Jobs")
	reporting, reported := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	ended := false
	recorder.onError = func() {
		close(reporting)
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		if ended {
			t.Error("a mistake was still being reported after the test had ended")
		}
	}
	go func() {
		defer close(reported)
		jobs.Add(-1)
	}()
	<-reporting
	recorder.end()
	mu.Lock()
	ended = true
	mu.Unlock()
	<-reported
	recorder.want(t, "counter [jobs_total] cannot go down")

	jobs.Add(-1)
	jobs.Inc()
	f.Metrics().Gauge("jobs_total", "Jobs").Inc()
	recorder.want(t)
}

func TestFakesAreSeparate(t *testing.T) {
	first, firstRecorder := newFake(t)
	second, secondRecorder := newFake(t)
	first.Metrics().Counter("jobs_total", "Jobs").Inc()
	second.Metrics().Gauge("jobs_total", "Jobs", "queue")
	first.AssertIncrementedBy("jobs_total", nil, 1)
	second.AssertNothingRecorded()
	firstRecorder.end()
	second.Metrics().Counter("a-b", "")
	firstRecorder.want(t)
	secondRecorder.want(t, "invalid metric name [a-b]")
}

func TestFakeServesNothing(t *testing.T) {
	f, _ := recorded(t)
	if text := render(t, f.Metrics()); text != "" {
		t.Errorf("rendered:\n%s", text)
	}
	if text := scrape(t, f.Metrics()); text != "" {
		t.Errorf("served:\n%s", text)
	}
}

func TestFakeWithManyGoroutines(t *testing.T) {
	f, recorder := newFake(t)
	var recording sync.WaitGroup
	for range 8 {
		recording.Go(func() {
			for range 1000 {
				f.Metrics().Counter("jobs_total", "Jobs", "queue").Inc("mail")
				f.Metrics().Histogram("seconds", "Seconds", nil).Observe(1)
			}
			f.AssertIncremented("jobs_total", labels{"queue": "mail"})
		})
	}
	recording.Wait()
	f.AssertIncrementedBy("jobs_total", labels{"queue": "mail"}, 8000)
	f.AssertObservedTimes("seconds", nil, 8000)
	recorder.want(t)
}
