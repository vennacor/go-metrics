package metrics

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gomodule/redigo/redis"
)

func (r *testRedis) sharing(shared Shared) (*Metrics, *logbook) {
	r.t.Helper()
	shared.Prefix = r.prefix
	if shared.URL == "" {
		shared.URL = r.url
	}
	return sharing(r.t, shared, nil)
}

func (r *testRedis) counts(name string) map[string]string {
	r.t.Helper()
	counts, err := redis.StringMap(r.run("HGETALL", r.key(":counter:"+name)), nil)
	if err != nil {
		r.t.Fatal(err)
	}
	delete(counts, "__meta")
	return counts
}

func (r *testRedis) total(name string) (total float64) {
	r.t.Helper()
	for _, count := range r.counts(name) {
		value, err := strconv.ParseFloat(count, 64)
		if err != nil {
			r.t.Fatal(err)
		}
		total += value
	}
	return total
}

func (r *testRedis) wantTotal(name string, want float64) {
	r.t.Helper()
	if got := r.total(name); got != want {
		r.t.Errorf("Redis has %v for %s, want %v", got, name, want)
	}
}

// proxy passes commands on to Redis when answer calls run.
func (r *testRedis) proxy(answer func(connection, index int, run func() string) string) *stub {
	r.t.Helper()
	backend, err := redis.DialURL(r.url)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { backend.Close() })
	var mu sync.Mutex
	return newStub(r.t, func(connection, index int, command []string) string {
		return answer(connection, index, func() string {
			if command[0] == "AUTH" {
				return "+OK\r\n"
			}
			mu.Lock()
			defer mu.Unlock()
			reply, err := backend.Do(command[0], redis.Args{}.AddFlat(command[1:])...)
			if err != nil {
				return "-" + err.Error() + "\r\n"
			}
			switch reply := reply.(type) {
			case int64:
				return fmt.Sprintf(":%d\r\n", reply)
			default:
				return fmt.Sprintf("$%d\r\n%s\r\n", len(reply.([]byte)), reply)
			}
		})
	})
}

func TestSharedDefinitions(t *testing.T) {
	m, logged := reporting(t, Config{
		Namespace: "local", DefaultLabels: [][2]string{{"host", "a"}}, DefaultBuckets: []float64{1, 2},
		Shared: &Shared{
			URL: "redis://localhost", Namespace: "shop", DefaultLabels: [][2]string{{"environment", "test"}},
		},
	})
	t.Cleanup(m.Close)
	m.SharedHistogram("seconds", "Seconds", nil, "queue")
	m.SharedHistogram("seconds", "Seconds", []float64{1, 2}, "queue")
	held := m.instruments["seconds"].held
	wantEqual(t, held.meta, `{"name":"shop_seconds","help":"Seconds","type":"histogram",`+
		`"labelNames":["queue","environment"],"buckets":[1,2]}`)
	wantLogged(t, logged)

	m.SharedHistogram("seconds", "Seconds", []float64{1, 3}, "queue")
	wantLogged(t, logged, "metric [seconds] is already defined differently")
	m.Histogram("seconds", "Seconds", nil, "queue")
	wantLogged(t, logged, "metric [seconds] is already defined as a shared metric")
	m.Counter("jobs_total", "Jobs").Inc()
	m.SharedCounter("jobs_total", "Jobs").Inc()
	wantLogged(t, logged, "metric [jobs_total] is already defined as a local metric")

	if text := render(t, m); strings.Contains(text, "seconds") || !strings.Contains(text, "local_jobs_total") {
		t.Errorf("unexpected metrics: %s", text)
	}

	m, logged = reporting(t, Config{})
	m.SharedCounter("jobs_total", "Jobs").Inc()
	m.Flush()
	m.Close()
	wantLogged(t, logged, "metric [jobs_total] is shared, but there are no shared settings")
	m.Counter("jobs_total", "Jobs").Inc()
	wantLine(t, m, "jobs_total 1")
}

func TestTheFirstOfTwoMetricsKeepsWorking(t *testing.T) {
	sender := &fakeSender{}
	m, book := sharing(t, Shared{}, sender)
	shared := m.SharedCounter("mails_total", "Mails")
	local := m.Counter("jobs_total", "Jobs")
	m.Counter("mails_total", "Mails").Inc()
	m.SharedCounter("jobs_total", "Jobs").Inc()
	book.want(t, "metric [mails_total] is already defined as a shared metric",
		"metric [jobs_total] is already defined as a local metric")

	shared.Inc()
	local.Inc()
	m.Close()
	sender.wantTotal(t, "mails_total", 1)
	wantEqual(t, len(sender.stored), 1)
	wantLine(t, m, "jobs_total 1")
	local.Inc()
	wantLine(t, m, "jobs_total 2")
}

func TestSharedMistakes(t *testing.T) {
	m := newMetrics(t, Config{Shared: &Shared{URL: "redis://localhost"}, Mistakes: Panic})
	jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
	wantPanic(t, "counter [jobs_total] cannot go down", func() { jobs.Add(-1, "a") })
	if m.buffer.started {
		t.Error("a mistake started the goroutine")
	}
	m.buffer.started = true
	jobs.Add(math.MaxFloat64, "a")
	wantPanic(t, "metric [jobs_total] cannot add a value this large", func() { jobs.Add(math.MaxFloat64, "a") })
}

func TestKeysOfAPrefix(t *testing.T) {
	for prefix, want := range map[string]string{
		"": "{metrics:}", "metrics:": "{metrics:}", "metrics": "{metrics}",
	} {
		m, _ := sharing(t, Shared{Prefix: prefix}, &fakeSender{})
		m.SharedCounter("jobs_total", "Jobs")
		if got := m.instruments["jobs_total"].held.keys[3]; got != want+"layout" {
			t.Errorf("prefix %q gives the key %q", prefix, got)
		}
	}
}

func TestSharedMetricsInAFake(t *testing.T) {
	f, tb := newFake(t)
	m := f.Metrics()
	jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
	jobs.Inc("mail")
	m.SharedHistogram("seconds", "Seconds", nil).Observe(1)
	m.Flush()
	m.Close()
	jobs.Add(2, "mail")
	f.AssertIncrementedBy("jobs_total", map[string]string{"queue": "mail"}, 3)
	f.AssertObservedTimes("seconds", nil, 1)
	tb.want(t)
	m.Counter("jobs_total", "Jobs", "queue")
	tb.want(t, "metric [jobs_total] is already defined as a shared metric")
}

type atTime struct {
	groupSender
	unix int64
}

func (a atTime) send(ctx context.Context, entries []entry, _ int64) ([]outcome, error) {
	return a.groupSender.send(ctx, entries, a.unix)
}

type writeCase struct {
	Name     string
	Settings struct {
		Namespace     string
		Prefix        string
		DefaultLabels map[string]string `json:"default_labels"`
		MaxSeries     int               `json:"max_series"`
	}
	Now    int64
	Before [][]string
	Steps  []struct {
		Writer  int
		Op      string
		Name    string
		Help    string
		Labels  any
		Buckets []float64
		Value   float64
		Refused bool
	}
	Store map[string]any
}

func parsedStore(t *testing.T, dump map[string]any) map[string]any {
	t.Helper()
	for key, value := range dump {
		if fields, ok := value.(map[string]string); ok {
			parsed := map[string]any{}
			for field, text := range fields {
				parsed[field] = text
				if field == "__meta" || strings.HasPrefix(key, "{metrics:}series:") {
					var value any
					if err := json.Unmarshal([]byte(text), &value); err != nil {
						t.Fatal(err)
					}
					parsed[field] = value
				}
			}
			dump[key] = parsed
		}
	}
	return dump
}

func TestWriteCases(t *testing.T) {
	var cases []writeCase
	readFixture(t, "layout/writes.json", &cases)
	if len(cases) != 12 {
		t.Fatalf("the fixture has %d cases", len(cases))
	}
	for _, test := range cases {
		t.Run(test.Name, func(t *testing.T) {
			r := newTestRedis(t)
			r.run("SELECT", 14)
			r.prefix = "metrics:"
			for key := range r.dump() {
				r.run("DEL", key)
			}
			for _, command := range test.Before {
				r.run(command[0], redis.Args{}.AddFlat(command[1:])...)
			}

			var defaults [][2]string
			for name, value := range test.Settings.DefaultLabels {
				defaults = append(defaults, [2]string{name, value})
			}
			writers := map[int]*Metrics{}
			books := map[int]*logbook{}
			for _, step := range test.Steps {
				m := writers[step.Writer]
				if m == nil {
					m, books[step.Writer] = r.sharing(Shared{
						Namespace: test.Settings.Namespace, DefaultLabels: defaults, MaxSeries: test.Settings.MaxSeries,
					})
					real := m.buffer.sender.(*sender)
					real.address.database = 14
					m.buffer.sender = atTime{real, test.Now}
					writers[step.Writer] = m
				}
				before := r.dump()

				names, _ := step.Labels.([]any)
				var labels []string
				for _, name := range names {
					labels = append(labels, name.(string))
				}
				if values, ok := step.Labels.(map[string]any); ok {
					for _, name := range m.instruments[step.Name].labels {
						labels = append(labels, values[name].(string))
					}
				}
				switch step.Op {
				case "counter":
					m.SharedCounter(step.Name, step.Help, labels...)
				case "histogram":
					m.SharedHistogram(step.Name, step.Help, step.Buckets, labels...)
				case "inc":
					(&Counter{m.instruments[step.Name]}).Add(step.Value, labels...)
				case "observe":
					(&Histogram{m.instruments[step.Name]}).Observe(step.Value, labels...)
				default:
					t.Fatalf("unknown step %s", step.Op)
				}
				m.Flush()

				book := books[step.Writer]
				book.mu.Lock()
				if refused := len(book.messages) > 0; refused != step.Refused {
					t.Errorf("%s of %s logged %q", step.Op, step.Name, book.messages)
				}
				book.messages = nil
				book.mu.Unlock()
				if step.Refused {
					wantEqual(t, r.dump(), before)
				}
			}

			for key, value := range test.Store {
				if list, ok := value.([]any); ok {
					var members []string
					for _, member := range list {
						members = append(members, member.(string))
					}
					slices.Sort(members)
					test.Store[key] = members
				}
			}
			wantEqual(t, parsedStore(t, r.dump()), test.Store)
			wantEqual(t, r.run("DBSIZE"), int64(len(test.Store)))
		})
	}
}

func TestManyGoroutinesArriveExactly(t *testing.T) {
	for _, flush := range []bool{true, false} {
		t.Run(fmt.Sprintf("flush=%t", flush), func(t *testing.T) {
			t.Parallel()
			r := newTestRedis(t)
			first, book := r.sharing(Shared{})
			second, _ := r.sharing(Shared{})
			var running sync.WaitGroup
			for number := range 8 {
				running.Go(func() {
					m := []*Metrics{first, second}[number%2]
					jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
					seconds := m.SharedHistogram("seconds", "Seconds", []float64{1})
					for i := range 1000 {
						jobs.Inc(strconv.Itoa(i % 10))
						seconds.Observe(float64(i % 4))
					}
				})
			}
			running.Wait()
			if flush {
				first.Flush()
				second.Flush()
			} else {
				for deadline := time.Now().Add(3 * time.Second); r.total("jobs_total") < 8000 && time.Now().Before(deadline); {
					time.Sleep(50 * time.Millisecond)
				}
				time.Sleep(50 * time.Millisecond)
			}
			for _, count := range r.counts("jobs_total") {
				wantEqual(t, count, "800")
			}
			r.wantTotal("jobs_total", 8000)
			seconds, _ := redis.StringMap(r.run("HGETALL", r.key(":histogram:seconds")), nil)
			delete(seconds, "__meta")
			wantEqual(t, seconds, map[string]string{
				`{"b":1,"labelValues":[]}`: "4000", `{"b":"+Inf","labelValues":[]}`: "4000",
				`{"b":"sum","labelValues":[]}`: "12000",
			})
			book.want(t)
		})
	}
}

func TestCloseStoresTheRest(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	m, book := r.sharing(Shared{Namespace: "shop", DefaultLabels: [][2]string{{"environment", "test"}}})
	m.SharedCounter("jobs_total", "Jobs", "queue").Add(2, "mail")
	m.Close()
	wantEqual(t, r.counts("shop_jobs_total"), map[string]string{`["mail","test"]`: "2"})
	book.want(t)
}

func TestSeriesLimits(t *testing.T) {
	for _, test := range []struct {
		shared  Shared
		written int
		want    int
	}{
		{Shared{MaxSeries: 2}, 4, 2},
		{Shared{MaxSeries: 2, MaxSeriesFor: map[string]int{"jobs_total": 3}}, 4, 3},
		{Shared{MaxSeries: 2, MaxSeriesFor: map[string]int{"jobs_total": 0}}, 4, 4},
		{Shared{MaxSeries: 2, MaxSeriesFor: map[string]int{"jobs_total": -1}}, 4, 4},
		{Shared{MaxSeries: 2, MaxSeriesFor: map[string]int{"shop_jobs_total": 3}}, 4, 2},
		{Shared{MaxSeries: -1}, 1001, 1001},
		{Shared{}, 1001, 1000},
	} {
		t.Run(fmt.Sprintf("%d %v", test.shared.MaxSeries, test.shared.MaxSeriesFor), func(t *testing.T) {
			t.Parallel()
			r := newTestRedis(t)
			test.shared.Namespace = "shop"
			m, book := r.sharing(test.shared)
			jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
			for i := range test.written {
				jobs.Inc(strconv.Itoa(i))
				if test.written == 4 {
					m.Flush()
				}
			}
			m.Flush()
			r.wantTotal("shop_jobs_total", float64(test.want))
			if test.want == test.written {
				book.want(t)
			} else {
				book.want(t, fmt.Sprintf(
					"dropped a new series of metric [shop_jobs_total]: it has reached its limit of %d series", test.want))
			}
		})
	}
}

func TestManyGroupsUseOneConnection(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	server := r.proxy(func(_, _ int, run func() string) string { return run() })
	m, book := r.sharing(Shared{URL: server.url, MaxSeries: -1})
	jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
	for i := range 10 * groupSize {
		jobs.Inc(strconv.Itoa(i))
	}
	m.Close()
	r.wantTotal("jobs_total", 10*groupSize)
	if connections := len(server.commands()); connections != 1 {
		t.Errorf("used %d connections", connections)
	}
	book.want(t)
}

func TestALostReplyIsNotCountedTwice(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	server := r.proxy(func(connection, index int, run func() string) string {
		reply := run()
		if connection == 0 && index == 2 {
			return ""
		}
		return reply
	})
	m, book := r.sharing(Shared{URL: server.url})
	jobs := m.SharedCounter("jobs_total", "Jobs")
	jobs.Inc()
	m.Flush()
	r.wantTotal("jobs_total", 1)
	jobs.Inc()
	m.Flush()
	m.Close()
	r.wantTotal("jobs_total", 2)
	book.want(t, lateDropped)
}

func TestAConnectionThatBreaksWithinAGroup(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	server := r.proxy(func(connection, index int, run func() string) string {
		if connection == 0 && index == 2+groupSize/2 {
			return hangUp
		}
		return run()
	})
	m, book := r.sharing(Shared{URL: server.url})
	jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
	long := strings.Repeat("a", 190)
	for i := range groupSize {
		jobs.Inc(long + strconv.Itoa(i))
	}
	m.Flush()
	r.wantTotal("jobs_total", groupSize/2)
	book.mu.Lock()
	if len(book.messages) != 1 || !strings.HasPrefix(book.messages[0], "ERROR dropped shared metrics: ") {
		t.Errorf("logged %q", book.messages)
	}
	book.mu.Unlock()
	jobs.Add(1000, "a")
	m.Close()
	r.wantTotal("jobs_total", groupSize/2+1000)
}

func TestWhatWasNotSentIsKept(t *testing.T) {
	for _, test := range []struct {
		name  string
		index int
		reply string
		want  string
	}{
		{"login cut", 0, hangUp, "the connection to Redis failed"},
		{"check cut", 1, hangUp, "the connection to Redis failed"},
		{"login refused", 0, "-WRONGPASS invalid secret\r\n", "Redis answered: WRONGPASS"},
		{"login while loading", 0, "-LOADING secret\r\n", "Redis answered: LOADING"},
		{"check while loading", 1, "-LOADING secret\r\n", "Redis answered: LOADING"},
		{"script refused", 1, "-OOM secret\r\n", "Redis answered: OOM"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			r := newTestRedis(t)
			server := r.proxy(func(connection, index int, run func() string) string {
				if connection < 2 && index == test.index {
					return test.reply
				}
				return run()
			})
			m, book := r.sharing(Shared{URL: server.url})
			jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
			for i := range 3 {
				for queue := range groupSize + 1 {
					jobs.Inc(strconv.Itoa(queue))
				}
				if i < 2 {
					m.Flush()
					r.wantTotal("jobs_total", 0)
				}
			}
			m.Close()
			r.wantTotal("jobs_total", 3*(groupSize+1))
			book.want(t, "could not store shared metrics yet: "+test.want)
		})
	}
}

func TestARefusedWriteIsDropped(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	server := r.proxy(func(_, index int, run func() string) string {
		if index == 2 {
			return "-OOM command not allowed when used memory > 'maxmemory'.\r\n"
		}
		return run()
	})
	m, book := r.sharing(Shared{URL: server.url})
	jobs := m.SharedCounter("jobs_total", "Jobs")
	jobs.Inc()
	m.Flush()
	book.want(t, "dropped values of metric [jobs_total]: Redis answered: OOM")
	jobs.Add(2)
	m.Flush()
	r.wantTotal("jobs_total", 2)
	book.want(t)
}

func TestRecordingDoesNotWaitForRedis(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := "redis://" + listener.Addr().String()
	listener.Close()
	silent := newStub(t, func(int, int, []string) string { return "" })
	for name, test := range map[string]struct{ url, want string }{
		"silent":            {silent.url, "Redis did not answer in time"},
		"nothing listening": {closed, "connection refused"},
	} {
		t.Run(name, func(t *testing.T) {
			m, book := sharing(t, Shared{URL: test.url}, nil)
			jobs := m.SharedCounter("jobs_total", "Jobs", "queue")
			within := func(what string, longest time.Duration, run func()) {
				t.Helper()
				start := time.Now()
				run()
				if took := time.Since(start); took > longest {
					t.Errorf("%s took %v", what, took)
				}
			}
			within("recording", time.Second, func() {
				for i := range 10_000 {
					jobs.Inc(strconv.Itoa(i % 500))
				}
			})
			within("Flush", 1500*time.Millisecond, m.Flush)
			within("Close", 1500*time.Millisecond, m.Close)
			if !hasEnded(m.buffer.ended) {
				t.Error("the goroutine is still running")
			}
			book.want(t, "could not store shared metrics yet: "+test.want, "dropped shared metrics: "+test.want)
		})
	}
}
