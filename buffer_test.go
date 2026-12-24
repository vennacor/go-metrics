package metrics

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type fakeSender struct {
	onReady func(ctx context.Context) error
	onSend  func(ctx context.Context, entries []entry) ([]outcome, error)
	mu      sync.Mutex
	stored  []entry
	open    bool
}

func (f *fakeSender) ready(ctx context.Context) error {
	f.setOpen(true)
	if f.onReady != nil {
		return f.onReady(ctx)
	}
	return nil
}

func (f *fakeSender) send(ctx context.Context, entries []entry, _ int64) ([]outcome, error) {
	if f.onSend != nil {
		if outcomes, err := f.onSend(ctx, entries); outcomes != nil || err != nil {
			return outcomes, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stored = append(f.stored, entries...)
	return make([]outcome, len(entries)), nil
}

func (f *fakeSender) close() { f.setOpen(false) }

func (f *fakeSender) setOpen(open bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.open = open
}

func (f *fakeSender) isOpen() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.open
}

func (f *fakeSender) total(name string) (sum float64, buckets []uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, entry := range f.stored {
		if entry.metric.name != name {
			continue
		}
		sum += entry.sum
		if buckets == nil {
			buckets = make([]uint64, len(entry.buckets))
		}
		for i, count := range entry.buckets {
			buckets[i] += count
		}
	}
	return sum, buckets
}

func (f *fakeSender) wantTotal(t *testing.T, name string, want float64) {
	t.Helper()
	if got, _ := f.total(name); got != want {
		t.Errorf("stored %v for %s, want %v", got, name, want)
	}
}

func onFirst(run func(ctx context.Context) error) func(context.Context, []entry) ([]outcome, error) {
	first := true
	return func(ctx context.Context, _ []entry) ([]outcome, error) {
		if !first {
			return nil, nil
		}
		first = false
		return nil, run(ctx)
	}
}

func untilTheEnd(ctx context.Context) error {
	<-ctx.Done()
	return problem(ctx, ctx.Err())
}

type logbook struct {
	mu       sync.Mutex
	messages []string
}

func (l *logbook) add(message string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.messages = append(l.messages, message)
}

func (l *logbook) want(t *testing.T, want ...string) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	wantLogged(t, &l.messages, want...)
}

func sharing(t *testing.T, shared Shared, sender groupSender) (*Metrics, *logbook) {
	t.Helper()
	book := &logbook{}
	if shared.URL == "" {
		shared.URL = "redis://localhost"
	}
	m := newMetrics(t, Config{Shared: &shared, Mistakes: Report, Logger: slog.New(logFunc(book.add))})
	if sender != nil {
		m.buffer.sender = sender
	}
	t.Cleanup(m.Close)
	return m, book
}

func wantTook(t *testing.T, want time.Duration, run func()) {
	t.Helper()
	start := time.Now()
	run()
	if took := time.Since(start); took != want {
		t.Errorf("took %v, want %v", took, want)
	}
}

func hasEnded(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

const (
	lateKept    = "could not store shared metrics yet: Redis did not answer in time"
	lateDropped = "dropped shared metrics: Redis did not answer in time"
)

func TestSendsEverySecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		groups := 0
		sender := &fakeSender{onReady: func(context.Context) error { groups++; return nil }}
		m, book := sharing(t, Shared{}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
		for i := range 401 {
			jobs.Add(2, strconv.Itoa(i))
		}
		time.Sleep(time.Second - 1)
		sender.wantTotal(t, "jobs_total", 0)
		time.Sleep(1)
		synctest.Wait()
		sender.wantTotal(t, "jobs_total", 802)
		time.Sleep(time.Minute)
		if groups != 3 {
			t.Errorf("checked the connection %d times for 3 groups", groups)
		}
		jobs.Inc("a")
		wantTook(t, 0, m.Flush)
		sender.wantTotal(t, "jobs_total", 803)
		book.want(t)
	})
}

func TestKeepsWhatIsRecordedWhileSending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var jobs *Counter
		var seconds *Histogram
		calls := 0
		record := func() {
			if calls++; calls <= 6 {
				jobs.Inc()
				seconds.Observe(float64(calls))
			}
		}
		sender := &fakeSender{
			onReady: func(context.Context) error { record(); return nil },
			onSend:  func(context.Context, []entry) ([]outcome, error) { record(); return nil, nil },
		}
		m, book := sharing(t, Shared{}, sender)
		jobs = m.SharedCounter("jobs_total", "Jobs")
		seconds = m.SharedHistogram("seconds", "Seconds", []float64{1, 3})
		jobs.Inc()
		for range 5 {
			m.Flush()
		}
		sender.wantTotal(t, "jobs_total", 7)
		sum, buckets := sender.total("seconds")
		wantEqual(t, sum, 21.0)
		wantEqual(t, buckets, []uint64{1, 2, 3})
		book.want(t)
	})
}

func TestGroupsAfterAFailedOneAreKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := &fakeSender{onSend: onFirst(func(context.Context) error { return errors.New("broken") })}
		m, book := sharing(t, Shared{}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
		for i := range 500 {
			jobs.Inc(strconv.Itoa(i))
		}
		m.Flush()
		sender.wantTotal(t, "jobs_total", 0)
		book.want(t, "dropped shared metrics: broken", "could not store shared metrics yet: broken")
		m.Flush()
		sender.wantTotal(t, "jobs_total", 300)
		book.want(t)
	})
}

func TestAnOutageLosesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := true
		sender := &fakeSender{onReady: func(context.Context) error {
			if down {
				return errors.New("down")
			}
			return nil
		}}
		m, book := sharing(t, Shared{}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs")
		seconds := m.SharedHistogram("seconds", "Seconds", []float64{1})
		for range 10 {
			jobs.Inc()
			seconds.Observe(0.5)
			seconds.Observe(2)
			time.Sleep(time.Second)
		}
		synctest.Wait()
		book.want(t, "could not store shared metrics yet: down")
		down = false
		m.Flush()
		sender.wantTotal(t, "jobs_total", 10)
		sum, buckets := sender.total("seconds")
		wantEqual(t, sum, 25.0)
		wantEqual(t, buckets, []uint64{10, 10})
		book.want(t)
	})
}

func TestAGroupEndsAfterOneSecond(t *testing.T) {
	slowly := func(context.Context) error { time.Sleep(600 * time.Millisecond); return nil }
	for name, test := range map[string]struct {
		sender *fakeSender
		stored float64
		logged []string
	}{
		"ready": {&fakeSender{onReady: untilTheEnd}, 0, []string{lateKept}},
		"ready too late": {&fakeSender{onReady: func(ctx context.Context) error { <-ctx.Done(); return nil }}, 0,
			[]string{lateKept}},
		"send": {&fakeSender{onSend: onFirst(untilTheEnd)}, 1, []string{lateDropped, lateKept}},
		"both": {&fakeSender{onReady: slowly, onSend: onFirst(untilTheEnd)}, 1,
			[]string{lateDropped, lateKept}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m, book := sharing(t, Shared{}, test.sender)
				jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
				for i := range groupSize + 1 {
					jobs.Inc(strconv.Itoa(i))
				}
				wantTook(t, time.Second, m.Flush)
				synctest.Wait()
				book.want(t, test.logged...)
				time.Sleep(2 * time.Second)
				test.sender.wantTotal(t, "jobs_total", test.stored)
			})
		})
	}
}

func TestRefusedValuesAreDropped(t *testing.T) {
	for _, test := range []struct {
		outcome outcome
		want    string
	}{
		{outcome{status: statusLimit}, "dropped a new series of metric [app_jobs_total]: it has reached its limit of 7 series"},
		{outcome{status: statusDiffers}, "dropped values of metric [app_jobs_total]: it differs from the stored definition"},
		{outcome{statusFailed, "reason"}, "dropped values of metric [app_jobs_total]: reason"},
		{outcome{statusLayout, "reason"}, "dropped shared metrics: reason"},
	} {
		t.Run(test.want, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				refused := false
				sender := &fakeSender{onSend: func(_ context.Context, entries []entry) ([]outcome, error) {
					if refused {
						return slices.Repeat([]outcome{test.outcome}, len(entries)), nil
					}
					return nil, nil
				}}
				m, book := sharing(t, Shared{Namespace: "app", MaxSeries: 7}, sender)
				jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
				held := m.instruments["jobs_total"].held
				for _, refused = range []bool{false, true, true} {
					jobs.Inc("a")
					jobs.Inc("b")
					m.Flush()
				}
				book.want(t, test.want)
				if len(held.series) != 0 || held.accepted != 0 {
					t.Errorf("still holds %d series, %d accepted", len(held.series), held.accepted)
				}
				refused = false
				jobs.Inc("a")
				m.Flush()
				sender.wantTotal(t, "app_jobs_total", 3)
			})
		})
	}
}

func TestMemoryIsLimitedDuringAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		down := false
		sender := &fakeSender{onReady: func(context.Context) error {
			if down {
				return errors.New("down")
			}
			return nil
		}}
		m, book := sharing(t, Shared{MaxSeries: 2}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
		jobs.Inc("a")
		jobs.Inc("b")
		m.Flush()
		down = true
		for i := range 1000 {
			jobs.Inc(strconv.Itoa(i))
			jobs.Inc("a")
			jobs.Inc("b")
		}
		m.Flush()
		if count := len(m.instruments["jobs_total"].held.series); count != 4 {
			t.Errorf("holds %d series, want 4", count)
		}
		book.want(t, "dropped a new series of metric [jobs_total]: it has reached its limit of 2 series",
			"could not store shared metrics yet: down")
		down = false
		m.Flush()
		sender.wantTotal(t, "jobs_total", 2004)
	})
}

func TestForgetsTheOldestAcceptedSeries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var jobs *Counter
		sender := &fakeSender{onSend: func(_ context.Context, entries []entry) ([]outcome, error) {
			if entries[0].member == `["d"]` {
				jobs.Inc("b")
			}
			return nil, nil
		}}
		m, _ := sharing(t, Shared{MaxSeries: 2}, sender)
		jobs = m.SharedCounter("jobs_total", "Jobs", "queue")
		held := m.instruments["jobs_total"].held
		for _, step := range []struct {
			record string
			want   []string
		}{
			{"a", []string{`["a"]`}},
			{"b", []string{`["a"]`, `["b"]`}},
			{"c", []string{`["b"]`, `["c"]`}},
			{"b", []string{`["b"]`, `["c"]`}},
			{"c", []string{`["b"]`, `["c"]`}},
			{"d", []string{`["b"]`, `["c"]`, `["d"]`}},
			{"e", []string{`["b"]`, `["e"]`}},
		} {
			jobs.Inc(step.record)
			m.Flush()
			var members []string
			for member := range held.series {
				members = append(members, member)
			}
			slices.Sort(members)
			wantEqual(t, members, step.want)
			if held.accepted > 2 {
				t.Errorf("remembers %d accepted series", held.accepted)
			}
		}
		sender.wantTotal(t, "jobs_total", 8)
	})
}

func TestWithoutALimitNothingIsRemembered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := &fakeSender{}
		m, book := sharing(t, Shared{MaxSeries: -1}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
		for i := range 5000 {
			jobs.Inc(strconv.Itoa(i))
		}
		m.Flush()
		sender.wantTotal(t, "jobs_total", 5000)
		wantEqual(t, len(m.instruments["jobs_total"].held.series), 0)
		book.want(t)
	})
}

func TestTotalsStayFinite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := &fakeSender{}
		m, book := sharing(t, Shared{}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs")
		seconds := m.SharedHistogram("seconds", "Seconds", []float64{1})
		for range 100_000 {
			jobs.Add(math.MaxFloat64 / 4)
			seconds.Observe(-math.MaxFloat64 / 4)
		}
		m.Flush()
		sender.wantTotal(t, "jobs_total", math.MaxFloat64)
		sum, buckets := sender.total("seconds")
		wantEqual(t, sum, -math.MaxFloat64)
		wantEqual(t, buckets, []uint64{4, 0})
		book.want(t, "metric [jobs_total] cannot add a value this large", "metric [seconds] cannot add a value this large")
	})
}

func TestAPanicDropsOnlyWhatWasTaken(t *testing.T) {
	const message = "dropped shared metrics: sending them failed unexpectedly"
	synctest.Test(t, func(t *testing.T) {
		var seconds *Histogram
		sender := &fakeSender{onSend: onFirst(func(context.Context) error {
			seconds.Observe(3)
			panic("secret")
		})}
		m, book := sharing(t, Shared{}, sender)
		seconds = m.SharedHistogram("seconds", "Seconds", []float64{1})
		seconds.Observe(0.5)
		wantTook(t, 0, m.Flush)
		book.want(t, message)
		if sender.isOpen() {
			t.Error("the connection is still open")
		}
		wantTook(t, 0, m.Flush)
		sum, buckets := sender.total("seconds")
		wantEqual(t, sum, 3.0)
		wantEqual(t, buckets, []uint64{0, 1})
	})
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		sender := &fakeSender{onReady: func(context.Context) error {
			if calls++; calls != 2 {
				panic("secret")
			}
			return nil
		}}
		m, book := sharing(t, Shared{}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs")
		jobs.Inc()
		wantTook(t, 0, m.Flush)
		wantTook(t, 0, m.Flush)
		sender.wantTotal(t, "jobs_total", 1)
		jobs.Inc()
		wantTook(t, 0, m.Close)
		if !hasEnded(m.buffer.ended) || sender.isOpen() {
			t.Error("the goroutine or the connection is still there")
		}
		book.want(t, message)
	})
}

func TestFlushWaitsForARoundThatStartsLater(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		sender := &fakeSender{onSend: onFirst(func(context.Context) error { <-release; return nil })}
		m, _ := sharing(t, Shared{}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs")
		jobs.Inc()
		time.Sleep(time.Second)
		synctest.Wait()

		jobs.Inc()
		flushed := make(chan struct{})
		go func() {
			defer close(flushed)
			m.Flush()
			sender.wantTotal(t, "jobs_total", 2)
		}()
		synctest.Wait()
		if hasEnded(flushed) {
			t.Error("Flush returned before the value was sent")
		}
		close(release)
		wantTook(t, 0, func() { <-flushed })
	})
}

func TestFlushWaitsOneSecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, _ := sharing(t, Shared{}, &fakeSender{onReady: untilTheEnd})
		m.SharedCounter("jobs_total", "Jobs").Inc()
		time.Sleep(1500 * time.Millisecond)
		wantTook(t, time.Second, m.Flush)
	})
}

func TestCloseSendsTheRestAndEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sender := &fakeSender{onSend: func(context.Context, []entry) ([]outcome, error) {
			time.Sleep(300 * time.Millisecond)
			return nil, nil
		}}
		m, book := sharing(t, Shared{}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
		for i := range groupSize + 1 {
			jobs.Inc(strconv.Itoa(i))
		}
		var closing sync.WaitGroup
		for i := range 3 {
			closing.Go(func() {
				time.Sleep(time.Duration(i) * 100 * time.Millisecond)
				m.Close()
				sender.wantTotal(t, "jobs_total", groupSize+1)
				if !hasEnded(m.buffer.ended) || sender.isOpen() {
					t.Error("Close returned before the end")
				}
			})
		}
		wantTook(t, 600*time.Millisecond, closing.Wait)
		wantTook(t, 0, m.Close)
		wantTook(t, 0, m.Flush)
		book.want(t)
	})
}

func TestCloseDuringAGroupTakesOneSecond(t *testing.T) {
	for name, test := range map[string]struct {
		sender *fakeSender
		logged []string
	}{
		"ready": {&fakeSender{onReady: untilTheEnd}, []string{lateKept, lateDropped}},
		"send": {&fakeSender{onSend: func(ctx context.Context, _ []entry) ([]outcome, error) {
			return nil, untilTheEnd(ctx)
		}}, []string{lateDropped, lateKept}},
	} {
		for _, wait := range []time.Duration{0, 1500 * time.Millisecond} {
			t.Run(fmt.Sprint(name, wait), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					m, book := sharing(t, Shared{}, test.sender)
					jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
					for i := range 5 * groupSize {
						jobs.Inc(strconv.Itoa(i))
					}
					time.Sleep(wait)
					var second sync.WaitGroup
					second.Go(func() {
						time.Sleep(500 * time.Millisecond)
						wantTook(t, 500*time.Millisecond, m.Close)
					})
					wantTook(t, time.Second, m.Close)
					second.Wait()
					if !hasEnded(m.buffer.ended) || test.sender.isOpen() {
						t.Error("the goroutine or the connection is still there")
					}
					if wait == 0 {
						book.want(t, lateDropped)
					} else {
						book.want(t, test.logged...)
					}
				})
			})
		}
	}
}

func TestWritesAfterClose(t *testing.T) {
	const message = "dropped shared metrics: they were recorded after Close"
	for _, wasUsed := range []bool{false, true} {
		t.Run(fmt.Sprintf("used=%t", wasUsed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sender := &fakeSender{}
				m, book := sharing(t, Shared{}, sender)
				m.reporter.mode = Panic
				jobs := m.SharedCounter("jobs_total", "Jobs")
				wantTook(t, 0, m.Flush)
				want := 0.0
				if wasUsed {
					want = 1
					jobs.Inc()
				}
				wantTook(t, 0, m.Close)
				jobs.Inc()
				jobs.Add(math.MaxFloat64)
				m.SharedHistogram("seconds", "Seconds", nil).Observe(1)
				book.want(t, message)
				time.Sleep(time.Hour)
				jobs.Inc()
				book.want(t, message)
				wantTook(t, 0, m.Flush)
				wantTook(t, 0, m.Close)
				sender.wantTotal(t, "jobs_total", want)
				if m.buffer.started != wasUsed {
					t.Error("a goroutine was started after Close")
				}
			})
		})
	}
}

func TestAMistakeAfterCloseIsOnlyReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m, book := sharing(t, Shared{}, &fakeSender{})
		m.reporter.mode = Panic
		mails := m.SharedCounter("mails_total", "Mails", "queue")
		jobs := m.Counter("jobs_total", "Jobs", "queue")
		wantPanic(t, "metric [mails_total] takes 1 label (queue), got 0", func() { mails.Inc() })
		m.Close()
		mails.Inc()
		mails.Add(-1, "a")
		book.want(t, "dropped shared metrics: they were recorded after Close")
		wantPanic(t, "metric [jobs_total] takes 1 label (queue), got 0", func() { jobs.Inc() })
	})
}

func TestNothingIsKeptAfterClose(t *testing.T) {
	broken := func(context.Context) error { return errors.New("broken") }
	for name, sender := range map[string]*fakeSender{
		"not ready":  {onReady: broken},
		"not sent":   {onSend: onFirst(broken)},
		"unexpected": {onReady: func(context.Context) error { panic("secret") }},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m, _ := sharing(t, Shared{MaxSeries: -1}, sender)
				jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
				for i := range 500 {
					jobs.Inc(strconv.Itoa(i))
				}
				m.Close()
				wantEqual(t, len(m.instruments["jobs_total"].held.series), 0)
			})
		})
	}
}

func TestLogHandlers(t *testing.T) {
	refuse := func(_ context.Context, entries []entry) ([]outcome, error) {
		return slices.Repeat([]outcome{{status: statusDiffers}}, len(entries)), nil
	}
	withHandler := func(t *testing.T, sender groupSender, handle func(m *Metrics, jobs *Counter)) (*Metrics, *Counter) {
		m, _ := sharing(t, Shared{}, sender)
		jobs := m.SharedCounter("jobs_total", "Jobs")
		m.reporter.logger = slog.New(logFunc(func(string) { handle(m, jobs) }))
		return m, jobs
	}
	t.Run("records", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := &fakeSender{onSend: onFirst(func(context.Context) error { return errors.New("broken") })}
			m, jobs := withHandler(t, sender, func(_ *Metrics, jobs *Counter) { jobs.Inc() })
			jobs.Inc()
			wantTook(t, 0, m.Flush)
			wantTook(t, 0, m.Flush)
			sender.wantTotal(t, "jobs_total", 1)
		})
	})
	t.Run("panics", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := &fakeSender{onSend: onFirst(func(context.Context) error { return errors.New("broken") })}
			m, jobs := withHandler(t, sender, func(*Metrics, *Counter) { panic("log") })
			jobs.Inc()
			wantTook(t, 0, m.Flush)
			jobs.Inc()
			wantTook(t, 0, m.Flush)
			sender.wantTotal(t, "jobs_total", 1)
		})
	})
	t.Run("closes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			sender := &fakeSender{onSend: refuse}
			m, jobs := withHandler(t, sender, func(m *Metrics, _ *Counter) { m.Close() })
			jobs.Inc()
			time.Sleep(3 * time.Second)
			if !hasEnded(m.buffer.ended) || sender.isOpen() {
				t.Error("the goroutine or the connection is still there")
			}
		})
	})
	for _, wait := range []time.Duration{0, time.Second} {
		t.Run(fmt.Sprintf("blocks after %v", wait), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				sender := &fakeSender{onSend: refuse}
				m, jobs := withHandler(t, sender, func(*Metrics, *Counter) { <-release })
				jobs.Inc()
				time.Sleep(wait)
				synctest.Wait()
				wantTook(t, 1100*time.Millisecond, m.Close)
				if sender.isOpen() {
					t.Error("the connection is still open")
				}
				close(release)
				<-m.buffer.ended
			})
		})
	}
}

func TestManyGoroutinesFlushAndClose(t *testing.T) {
	sender := &fakeSender{}
	m, _ := sharing(t, Shared{}, sender)
	jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
	together := func(run func(number int)) {
		var running sync.WaitGroup
		for number := range 8 {
			running.Go(func() { run(number) })
		}
		running.Wait()
	}
	together(func(number int) {
		for i := range 500 {
			jobs.Inc(strconv.Itoa(i % 10))
			if i%50 == number {
				m.Flush()
			}
		}
	})
	m.Flush()
	sender.wantTotal(t, "jobs_total", 4000)

	together(func(number int) {
		for i := range 100 {
			jobs.Inc(strconv.Itoa(i % 10))
			m.Flush()
			if i == 10*number+10 {
				m.Close()
				if !hasEnded(m.buffer.ended) {
					t.Error("the goroutine is still running")
				}
			}
		}
	})
	stored, _ := sender.total("jobs_total")
	if stored < 4010 || stored > 4800 {
		t.Errorf("stored %v", stored)
	}
	for _, series := range m.instruments["jobs_total"].held.series {
		if series.waiting != nil {
			t.Error("a value recorded before Close was neither stored nor reported")
		}
	}
}
