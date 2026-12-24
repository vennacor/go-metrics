package metrics

import (
	"context"
	"crypto/rand"
	"fmt"
	"maps"
	"math"
	"net"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gomodule/redigo/redis"
)

const (
	testTimeout = 5 * time.Second
	testNow     = 1_700_000_000
	refusedUser = "Redis answered: the user has no permission for a command or key"
)

type testRedis struct {
	t          *testing.T
	url        string
	prefix     string
	connection redis.Conn
}

func newTestRedis(t *testing.T) *testRedis {
	t.Helper()
	address := os.Getenv("REDIS_URL")
	if address == "" {
		t.Skip("REDIS_URL is not set")
	}
	connection, err := redis.DialURL(address, redis.DialConnectTimeout(testTimeout), redis.DialReadTimeout(testTimeout))
	if err != nil {
		t.Fatalf("REDIS_URL is set, but Redis does not answer: %v", err)
	}
	r := &testRedis{t, address, "test-" + rand.Text() + ":", connection}
	t.Cleanup(func() {
		for key := range r.dump() {
			r.run("DEL", key)
		}
		connection.Close()
	})
	return r
}

func (r *testRedis) run(command string, arguments ...any) any {
	r.t.Helper()
	reply, err := r.connection.Do(command, arguments...)
	if err != nil {
		r.t.Fatalf("%s: %v", command, err)
	}
	return reply
}

func (r *testRedis) key(rest string) string {
	return "{" + r.prefix + "}" + rest
}

func (r *testRedis) dump() map[string]any {
	r.t.Helper()
	keys, _ := redis.Strings(r.run("KEYS", r.key("*")), nil)
	content := map[string]any{}
	for _, key := range keys {
		switch kind := r.run("TYPE", key); kind {
		case "string":
			content[key], _ = redis.String(r.run("GET", key), nil)
		case "list":
			content[key], _ = redis.Strings(r.run("LRANGE", key, 0, -1), nil)
		case "set":
			members, _ := redis.Strings(r.run("SMEMBERS", key), nil)
			slices.Sort(members)
			content[key] = members
		case "zset":
			content[key], _ = redis.StringMap(r.run("ZRANGE", key, 0, -1, "WITHSCORES"), nil)
		case "hash":
			content[key], _ = redis.StringMap(r.run("HGETALL", key), nil)
		default:
			r.t.Fatalf("unexpected type %v", kind)
		}
	}
	return content
}

func (r *testRedis) sender() *sender {
	return senderTo(r.t, r.url)
}

func (r *testRedis) metric(kind kind, name string, limit int, buckets []float64, labels ...string) *sharedMetric {
	r.t.Helper()
	d, err := newDefinition(kind, "app", name, "Help", labels, nil, buckets)
	if err != nil {
		r.t.Fatal(err)
	}
	return newSharedMetric(d, r.prefix, limit)
}

func senderTo(t *testing.T, url string) *sender {
	t.Helper()
	address, err := parseAddress(url)
	if err != nil {
		t.Fatal(err)
	}
	s := newSender(address)
	t.Cleanup(s.close)
	return s
}

func trySend(s *sender, timeout time.Duration, entries ...entry) ([]outcome, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	return s.send(ctx, entries, testNow)
}

func wantOutcomes(t *testing.T, s *sender, entries []entry, want ...outcome) {
	t.Helper()
	got, err := trySend(s, testTimeout, entries...)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got outcomes %v, want %v", got, want)
	}
}

func wantProblem(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || err.Error() != want {
		t.Errorf("got error %v, want %q", err, want)
	}
}

func wantEqual(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
}

func counted(metric *sharedMetric, by float64, labels ...string) entry {
	return entry{metric: metric, member: jsonStrings(labels), sum: by}
}

func observed(metric *sharedMetric, sum float64, buckets ...uint64) entry {
	return entry{metric: metric, member: "[]", sum: sum, buckets: buckets}
}

func someEntries(t *testing.T, count int) []entry {
	t.Helper()
	d, err := newDefinition(kindCounter, "", "a", "", nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return slices.Repeat([]entry{counted(newSharedMetric(d, "", 0), 1)}, count)
}

// stub is a server for one test. An empty answer keeps it silent, and hangUp ends the connection.
type stub struct {
	url         string
	mu          sync.Mutex
	connections [][]string
}

const hangUp = "hang up"

func newStub(t *testing.T, answer func(connection, index int, command []string) string) *stub {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &stub{url: "redis://user:secret@" + listener.Addr().String()}
	var serving sync.WaitGroup
	t.Cleanup(func() {
		listener.Close()
		serving.Wait()
	})
	serving.Go(func() {
		for number := 0; ; number++ {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.connections = append(s.connections, nil)
			s.mu.Unlock()
			serving.Go(func() {
				defer connection.Close()
				reader := redis.NewConn(connection, 0, 0)
				for index := 0; ; index++ {
					command, err := redis.Strings(reader.Receive())
					if err != nil {
						return
					}
					s.mu.Lock()
					s.connections[number] = append(s.connections[number], command[0])
					s.mu.Unlock()
					reply := answer(number, index, command)
					if reply == hangUp {
						return
					}
					if _, err := connection.Write([]byte(reply)); err != nil {
						return
					}
				}
			})
		}
	})
	return s
}

func (s *stub) commands() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var all []string
	for _, commands := range s.connections {
		all = append(all, strings.Join(commands, " "))
	}
	return all
}

func accept(_, index int, _ []string) string {
	switch index {
	case 0:
		return "+OK\r\n"
	case 1:
		return "$1\r\na\r\n"
	}
	return ":1\r\n"
}

func TestAddresses(t *testing.T) {
	for text, want := range map[string]address{
		"redis://localhost":                       {host: "localhost:6379"},
		"redis://localhost:/":                     {host: "localhost:6379"},
		"valkey://127.0.0.1:7000/3":               {host: "127.0.0.1:7000", database: 3},
		"REDIS://[::1]:7000/0":                    {host: "[::1]:7000"},
		"redis://us%40er:p%2Fa%3As%25s@localhost": {host: "localhost:6379", username: "us@er", password: "p/a:s%s"},
		"redis://:secret@localhost":               {host: "localhost:6379", password: "secret"},
	} {
		got, err := parseAddress(text)
		if err != nil || got != want {
			t.Errorf("parseAddress(%q) = %+v, %v", text, got, err)
		}
	}
}

func TestSharedSettings(t *testing.T) {
	for _, test := range []struct {
		shared Shared
		want   string
	}{
		{Shared{Namespace: "a-b"}, "invalid shared namespace [a-b]"},
		{Shared{DefaultLabels: [][2]string{{"a-b", "secret"}}}, "invalid shared default label name [a-b]"},
		{Shared{DefaultLabels: [][2]string{{"a", "b"}, {"a", "c"}}}, "shared default label [a] is set twice"},
	} {
		test.shared.URL = "redis://localhost"
		_, err := New(Config{Shared: &test.shared})
		wantProblem(t, err, test.want)
	}

	m, err := New(Config{Shared: &Shared{URL: "redis://localhost"}})
	if err != nil {
		t.Fatal(err)
	}
	if m.store.prefix != "metrics:" || m.store.maxSeries("jobs_total") != 1000 {
		t.Errorf("unexpected defaults: %+v", m.store)
	}

	labels := [][2]string{{"environment", strings.Repeat("é", 201)}}
	limits := map[string]int{"jobs_total": 5, "runs_total": 0, "mails_total": -1}
	m, err = New(Config{Shared: &Shared{
		URL: "redis://localhost", Prefix: "other:", Namespace: "shop", DefaultLabels: labels,
		MaxSeries: -1, MaxSeriesFor: limits,
	}})
	if err != nil {
		t.Fatal(err)
	}
	labels[0][0] = "changed"
	limits["jobs_total"] = 6
	wantEqual(t, m.store.defaults, [][2]string{{"environment", strings.Repeat("é", 200)}})
	if m.store.prefix != "other:" || m.store.namespace != "shop" {
		t.Errorf("unexpected settings: %+v", m.store)
	}
	for name, want := range map[string]int{"jobs_total": 5, "runs_total": 0, "mails_total": 0, "others_total": 0} {
		if got := m.store.maxSeries(name); got != want {
			t.Errorf("the limit of %s is %d, want %d", name, got, want)
		}
	}
}

func TestPrefixIsInOnePairOfBraces(t *testing.T) {
	for prefix, want := range map[string]string{
		"{}": "{metrics}", "{a}b": "{ab}", "metrics:": "{metrics:}", "metrics": "{metrics}",
	} {
		if got := hashTag(prefix); got != want {
			t.Errorf("hashTag(%q) = %q, want %q", prefix, got, want)
		}
	}
}

func TestStoredDefinition(t *testing.T) {
	defaults := [][2]string{{"environment", "test"}}
	help := "Back\\slash\nline \"é\" \xC0\xAF"
	d, err := newDefinition(kindHistogram, "app", "seconds", help, []string{"queue"}, defaults, []float64{0.5, 1, 1e25})
	if err != nil {
		t.Fatal(err)
	}
	wantEqual(t, newSharedMetric(d, "metrics:", 7), &sharedMetric{
		name: "app_seconds",
		keys: [4]string{
			"{metrics:}:histogram:app_seconds", "{metrics:}histogram_METRIC_KEYS",
			"{metrics:}series:app_seconds", "{metrics:}layout",
		},
		meta: `{"name":"app_seconds","help":"Back\\\\slash\\nline \"\u00e9\" ??","type":"histogram",` +
			`"labelNames":["queue","environment"],"buckets":[0.5,1,1.0e+25]}`,
		limit: 7,
		buckets: []string{
			`{"b":0.5,"labelValues":`, `{"b":1,"labelValues":`, `{"b":1.0e+25,"labelValues":`, `{"b":"+Inf","labelValues":`,
		},
	})
}

func TestStoresACounterAndAHistogram(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	jobs := r.metric(kindCounter, "jobs_total", 1000, nil, "queue")
	seconds := r.metric(kindHistogram, "seconds", 1000, []float64{0.5, 1, 1e25})
	entries := []entry{
		counted(jobs, 1.5, "a/b"), observed(seconds, 0.25, 2, 0, 3, 4), counted(jobs, 2, "a/b"),
	}
	wantOutcomes(t, r.sender(), entries, outcome{}, outcome{}, outcome{})
	wantEqual(t, r.dump(), map[string]any{
		r.key("layout"):                  "1",
		r.key("counter_METRIC_KEYS"):     []string{r.key(":counter:app_jobs_total")},
		r.key("histogram_METRIC_KEYS"):   []string{r.key(":histogram:app_seconds")},
		r.key("series:app_jobs_total"):   map[string]string{`["a\/b"]`: "1700000000"},
		r.key("series:app_seconds"):      map[string]string{"[]": "1700000000"},
		r.key(":counter:app_jobs_total"): map[string]string{"__meta": jobs.meta, `["a\/b"]`: "3.5"},
		r.key(":histogram:app_seconds"): map[string]string{
			"__meta":                         seconds.meta,
			`{"b":0.5,"labelValues":[]}`:     "2",
			`{"b":1.0e+25,"labelValues":[]}`: "3",
			`{"b":"+Inf","labelValues":[]}`:  "4",
			`{"b":"sum","labelValues":[]}`:   "0.25",
		},
	})
}

func TestStores200EntriesAtOnce(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	jobs := r.metric(kindCounter, "jobs_total", 1000, nil, "queue")
	var entries []entry
	for i := range 200 {
		entries = append(entries, counted(jobs, 1, fmt.Sprint(i)))
	}
	wantOutcomes(t, r.sender(), entries, make([]outcome, 200)...)
	wantEqual(t, r.run("HLEN", jobs.keys[0]), int64(201))
}

func TestJoinedLabelValuesStayTwoSeries(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	jobs := r.metric(kindCounter, "jobs_total", 1000, nil, "queue", "result")
	wantOutcomes(t, r.sender(), []entry{counted(jobs, 1, "ab", "c"), counted(jobs, 2, "a", "bc")}, outcome{}, outcome{})
	wantEqual(t, r.dump()[jobs.keys[0]], map[string]string{"__meta": jobs.meta, `["ab","c"]`: "1", `["a","bc"]`: "2"})
}

func TestStoresAfterTheServerForgotItsScripts(t *testing.T) {
	r := newTestRedis(t)
	jobs := r.metric(kindCounter, "jobs_total", 1000, nil)
	s := r.sender()
	wantOutcomes(t, s, []entry{counted(jobs, 1)}, outcome{})
	r.run("SCRIPT", "FLUSH")
	wantOutcomes(t, s, []entry{counted(jobs, 1)}, outcome{})
	wantEqual(t, r.dump()[jobs.keys[0]], map[string]string{"__meta": jobs.meta, "[]": "2"})
}

func TestRefusesANewSeriesOverTheLimit(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	s := r.sender()
	two := r.metric(kindCounter, "jobs_total", 2, nil, "queue")
	entries := []entry{counted(two, 1, "a"), counted(two, 1, "b"), counted(two, 1, "c"), counted(two, 1, "a")}
	wantOutcomes(t, s, entries, outcome{}, outcome{}, outcome{status: statusLimit}, outcome{})
	wantEqual(t, r.dump()[two.keys[0]], map[string]string{"__meta": two.meta, `["a"]`: "2", `["b"]`: "1"})

	unlimited := r.metric(kindCounter, "jobs_total", 0, nil, "queue")
	wantOutcomes(t, s, []entry{counted(unlimited, 1, "c")}, outcome{})
}

func TestStoresThousandsOfBuckets(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	bounds := make([]float64, 8192)
	for i := range bounds {
		bounds[i] = float64(i + 1)
	}
	seconds := r.metric(kindHistogram, "seconds", 1000, bounds)
	wantOutcomes(t, r.sender(), []entry{observed(seconds, 1, slices.Repeat([]uint64{1}, 8193)...)}, outcome{})
	wantEqual(t, r.run("HLEN", seconds.keys[0]), int64(8195))
}

func TestAFailedWriteChangesNothing(t *testing.T) {
	const (
		hash   = ":histogram:app_broken"
		first  = `{"b":1,"labelValues":["a"]}`
		second = `{"b":2,"labelValues":["a"]}`
		sum    = `{"b":"sum","labelValues":["a"]}`
	)
	for _, test := range []struct {
		name    string
		command []any
		want    string
	}{
		{"sum", []any{"HSET", hash, sum, "abc"}, "ERR hash value is not a float"},
		{"bucket", []any{"HSET", hash, second, "abc"}, "ERR hash value is not an integer"},
		{"overflow", []any{"HSET", hash, first, "7", second, "9223372036854775807"}, "ERR increment or decrement would overflow"},
		{"hash", []any{"RPUSH", hash, "a"}, "ERR a key that must be a hash is a list"},
		{"set", []any{"SET", "histogram_METRIC_KEYS", "a"}, "ERR a key that must be a set is a string"},
		{"zset", []any{"SET", "series:app_broken", "a"}, "ERR a key that must be a zset is a string"},
	} {
		for _, stored := range []bool{false, true} {
			for _, limit := range []int{0, 1000} {
				t.Run(fmt.Sprintf("%s/stored=%t/limit=%d", test.name, stored, limit), func(t *testing.T) {
					t.Parallel()
					r := newTestRedis(t)
					s := r.sender()
					broken := r.metric(kindHistogram, "broken", limit, []float64{1, 2, 3}, "queue")
					seen := func(queue string, sum float64, buckets ...uint64) entry {
						return entry{broken, jsonStrings([]string{queue}), sum, buckets}
					}
					if stored {
						wantOutcomes(t, s, []entry{seen("a", 0.1, 5, 6, 0, 0)}, outcome{})
					}
					arguments := slices.Clone(test.command[1:])
					arguments[0] = r.key(arguments[0].(string))
					if test.command[0] != "HSET" {
						r.run("DEL", arguments[0])
					}
					r.run(test.command[0].(string), arguments...)
					before := r.dump()

					good := r.metric(kindCounter, "good_total", 1000, nil)
					failed := outcome{statusFailed, "Redis answered: " + test.want}
					entries := []entry{seen("a", 4.5, 1, 1, 1, 0), counted(good, 1)}
					wantOutcomes(t, s, entries[:1], failed)
					wantEqual(t, r.dump(), before)
					wantOutcomes(t, s, entries, failed, outcome{})
					after := r.dump()
					maps.DeleteFunc(after, func(key string, _ any) bool { _, ok := before[key]; return !ok })
					wantEqual(t, after, before)

					if test.command[0] == "HSET" {
						wantOutcomes(t, s, []entry{entries[0], seen("b", 1.5, 0, 1, 0, 0)}, failed, outcome{})
						wantEqual(t, r.run("HGET", broken.keys[0], `{"b":"sum","labelValues":["b"]}`), []byte("1.5"))
						wantEqual(t, r.run("HGET", broken.keys[0], `{"b":2,"labelValues":["b"]}`), []byte("1"))
					}
				})
			}
		}
	}
}

func TestStoresNoTotalThatRedisCannotAdd(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	broken := r.metric(kindHistogram, "broken", 1000, []float64{1})
	got, err := trySend(r.sender(), testTimeout, observed(broken, math.Inf(1), 1, 1), observed(broken, 1, 1, math.MaxUint64))
	if err != nil || len(got) != 2 || got[0].status != statusFailed || got[1].status != statusFailed {
		t.Errorf("got %v, %v", got, err)
	}
	wantEqual(t, r.dump(), map[string]any{})
}

func TestComparesTheStoredDefinition(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	s := r.sender()
	plain := r.metric(kindCounter, "jobs_total", 1000, nil)
	labelled := r.metric(kindCounter, "jobs_total", 1000, nil, "queue")
	differs := outcome{status: statusDiffers}
	r.run("HSET", plain.keys[0], "__meta", `{"labelNames":null}`)
	wantOutcomes(t, s, []entry{counted(plain, 1), counted(labelled, 1, "a")}, outcome{}, differs)
	wantEqual(t, r.run("HLEN", plain.keys[0]), int64(2))

	same := r.metric(kindHistogram, "seconds", 1000, []float64{1, 2.5})
	other := r.metric(kindHistogram, "seconds", 1000, []float64{1, 2})
	r.run("HSET", same.keys[0], "__meta", `{"labelNames":[],"buckets":[1.0,2.5]}`)
	wantOutcomes(t, s, []entry{observed(same, 1, 1, 0, 0), observed(other, 1, 1, 0, 0)}, outcome{}, differs)
	wantEqual(t, r.run("HLEN", same.keys[0]), int64(3))
}

func TestRefusesAnotherLayout(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	s := r.sender()
	jobs := r.metric(kindCounter, "jobs_total", 1000, nil)
	entries := []entry{counted(jobs, 1), counted(jobs, 2)}
	for _, test := range []struct {
		command []any
		want    string
	}{
		{[]any{"SET", r.key("layout"), "2"}, "the store has layout version [2], which this version of go-metrics does not support"},
		{[]any{"HSET", r.key("layout"), "a", "b"}, "could not read the layout version: Redis answered: WRONGTYPE"},
	} {
		r.run("DEL", r.key("layout"))
		r.run(test.command[0].(string), test.command[1:]...)
		before := r.dump()
		refused := outcome{statusLayout, test.want}
		wantOutcomes(t, s, entries, refused, refused)
		wantEqual(t, r.dump(), before)
	}
	r.run("DEL", r.key("layout"))
	wantOutcomes(t, s, entries[:1], outcome{})
}

func TestARestrictedUserIsNotNamed(t *testing.T) {
	failed := []outcome{{statusFailed, refusedUser}}
	layout := []outcome{{statusLayout, "could not read the layout version: " + refusedUser}}
	for _, test := range []struct {
		rule string
		want []outcome
	}{
		{"-hincrbyfloat", failed},
		{"-hincrby", failed},
		{"-type", failed},
		{"-zcard", failed},
		{"-evalsha", failed},
		{"-get", layout},
		{"-script", nil},
		{"resetkeys", failed},
	} {
		t.Run(test.rule, func(t *testing.T) {
			t.Parallel()
			r := newTestRedis(t)
			user, password := rand.Text(), rand.Text()
			r.run("ACL", "SETUSER", user, "on", ">"+password, "~*", "+@all", test.rule)
			t.Cleanup(func() { r.run("ACL", "DELUSER", user) })
			s := r.sender()
			s.address.username, s.address.password = user, password
			seconds := r.metric(kindHistogram, "seconds", 1000, []float64{1})
			got, err := trySend(s, testTimeout, observed(seconds, 1, 1, 0))
			if test.want == nil {
				wantProblem(t, err, refusedUser)
			} else if err != nil {
				t.Error(err)
			}
			wantEqual(t, got, test.want)
			wantEqual(t, r.dump(), map[string]any{})
		})
	}
}

func TestSendsEachEntryOnce(t *testing.T) {
	t.Parallel()
	server := newStub(t, func(connection, index int, command []string) string {
		switch index {
		case 3:
			return "-NOSCRIPT No matching script.\r\n"
		case 5:
			return "-ERR unknown command 'EVALSHA', with args beginning with: 'a' 'secret'\r\n"
		}
		return accept(connection, index, command)
	})
	wantOutcomes(t, senderTo(t, server.url), someEntries(t, 4),
		outcome{}, outcome{statusFailed, "Redis answered: NOSCRIPT"},
		outcome{}, outcome{statusFailed, "Redis answered: ERR unknown command 'EVALSHA'"})
	wantEqual(t, server.commands(), []string{"AUTH SCRIPT EVALSHA EVALSHA EVALSHA EVALSHA"})
}

func TestARefusedScriptSendsNothing(t *testing.T) {
	t.Parallel()
	server := newStub(t, func(connection, index int, command []string) string {
		if index == 1 {
			return "-OOM command not allowed\r\n"
		}
		return accept(connection, index, command)
	})
	s := senderTo(t, server.url)
	for range 2 {
		_, err := trySend(s, testTimeout, someEntries(t, 1)...)
		wantProblem(t, err, "Redis answered: OOM")
	}
	wantEqual(t, server.commands(), []string{"AUTH SCRIPT", "AUTH SCRIPT"})
}

func TestOneDeadlineCoversAWholeGroup(t *testing.T) {
	for name, answer := range map[string]func(connection, index int, command []string) string{
		"silent": func(int, int, []string) string { return "" },
		"silent after the login": func(connection, index int, command []string) string {
			if index > 0 {
				return ""
			}
			return accept(connection, index, command)
		},
		"silent within the group": func(connection, index int, command []string) string {
			if index > 10 {
				return ""
			}
			return accept(connection, index, command)
		},
		"slow": func(connection, index int, command []string) string {
			time.Sleep(20 * time.Millisecond)
			return accept(connection, index, command)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := newStub(t, answer)
			s := senderTo(t, server.url)
			start := time.Now()
			_, err := trySend(s, 300*time.Millisecond, someEntries(t, 200)...)
			if took := time.Since(start); took > time.Second {
				t.Errorf("took %v", took)
			}
			wantProblem(t, err, "Redis did not answer in time")
			if s.connection != nil {
				t.Error("the connection is still open")
			}
			if len(server.commands()) != 1 {
				t.Errorf("connected again: %v", server.commands())
			}
		})
	}
}

func TestACancelledGroupEndsAtOnce(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	server := newStub(t, func(connection, index int, command []string) string {
		if index == 2 {
			cancel()
			return ""
		}
		return accept(connection, index, command)
	})
	s := senderTo(t, server.url)
	if err := s.ready(ctx); err != nil {
		t.Fatal(err)
	}
	_, err := s.send(ctx, someEntries(t, 1), testNow)
	wantProblem(t, err, "Redis did not answer in time")
	wantProblem(t, s.ready(ctx), "Redis did not answer in time")
}

func TestConnectsAgainWhenAnIdleConnectionWasClosed(t *testing.T) {
	t.Parallel()
	server := newStub(t, func(connection, index int, command []string) string {
		if connection == 0 && index == 3 {
			return hangUp
		}
		return accept(connection, index, command)
	})
	s := senderTo(t, server.url)
	wantOutcomes(t, s, someEntries(t, 1), outcome{})
	wantOutcomes(t, s, someEntries(t, 2), outcome{}, outcome{})
	wantOutcomes(t, s, someEntries(t, 1), outcome{})
	wantEqual(t, server.commands(), []string{
		"AUTH SCRIPT EVALSHA SCRIPT", "AUTH SCRIPT EVALSHA EVALSHA SCRIPT EVALSHA",
	})
}

func TestConnectsAgainOnlyOnce(t *testing.T) {
	t.Parallel()
	server := newStub(t, func(connection, index int, command []string) string {
		if connection > 0 || index == 3 {
			return hangUp
		}
		return accept(connection, index, command)
	})
	s := senderTo(t, server.url)
	wantOutcomes(t, s, someEntries(t, 1), outcome{})
	for range 2 {
		_, err := trySend(s, testTimeout, someEntries(t, 1)...)
		wantProblem(t, err, "the connection to Redis failed")
	}
	wantEqual(t, server.commands(), []string{"AUTH SCRIPT EVALSHA SCRIPT", "AUTH", "AUTH"})
}

func TestABrokenGroupIsNotSentAgain(t *testing.T) {
	for _, count := range []int{2, 5000} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			t.Parallel()
			server := newStub(t, func(connection, index int, command []string) string {
				if index == 2 {
					return hangUp
				}
				return accept(connection, index, command)
			})
			s := senderTo(t, server.url)
			got, err := trySend(s, testTimeout, someEntries(t, count)...)
			if got != nil || err == nil {
				t.Errorf("got %v, %v", got, err)
			}
			if s.connection != nil {
				t.Error("the connection is still open")
			}
			wantEqual(t, server.commands(), []string{"AUTH SCRIPT EVALSHA"})
		})
	}
}

func TestAnUnexpectedAnswerEndsTheGroup(t *testing.T) {
	for _, reply := range []string{":7\r\n", "$-1\r\n", "+OK\r\n", "*0\r\n", "*2\r\n:5\r\n$1\r\na\r\n", "?\r\n"} {
		t.Run(strings.TrimSpace(reply), func(t *testing.T) {
			t.Parallel()
			server := newStub(t, func(connection, index int, command []string) string {
				if index == 2 {
					return reply
				}
				return accept(connection, index, command)
			})
			s := senderTo(t, server.url)
			got, err := trySend(s, testTimeout, someEntries(t, 2)...)
			wantProblem(t, err, "the connection to Redis failed")
			if got != nil || s.connection != nil {
				t.Errorf("got %v, connection %v", got, s.connection)
			}
		})
	}
}

func TestACorruptAnswerNeverEndsTheApp(t *testing.T) {
	for index, step := range []string{"AUTH", "SELECT", "SCRIPT", "EVALSHA"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			server := newStub(t, func(connection, i int, command []string) string {
				if connection > 0 && command[0] == "EVALSHA" {
					return ":1\r\n"
				}
				if connection > 0 || i < index {
					return "+OK\r\n"
				}
				wantEqual(t, command[0], step)
				return "*999999999999999\r\n"
			})
			m, book := sharing(t, Shared{URL: server.url + "/1"}, nil)
			jobs := m.SharedCounter("jobs_total", "Jobs")
			jobs.Inc()
			m.Flush()
			book.want(t, "dropped shared metrics: sending them failed unexpectedly")
			jobs.Inc()
			m.Close()
			first := strings.Join([]string{"AUTH", "SELECT", "SCRIPT", "EVALSHA"}[:index+1], " ")
			wantEqual(t, server.commands(), []string{first, "AUTH SELECT SCRIPT EVALSHA"})
		})
	}
}

func TestAddressIsNeverRepeated(t *testing.T) {
	const invalid = "the Redis address is not valid"
	const encrypted = "encrypted Redis connections (rediss://) are not supported"
	for text, want := range map[string]string{
		"":                                        invalid,
		"127.0.0.1:6379":                          invalid,
		"secret":                                  invalid,
		"http://user:secret@127.0.0.1":            invalid,
		"redis:secret":                            invalid,
		"redis://user:secret@":                    invalid,
		"redis://user:secret@:6379":               invalid,
		"redis://user:secret@127.0.0.1:port":      invalid,
		"redis://user:secret@127.0.0.1:0":         invalid,
		"redis://user:secret@127.0.0.1:65536":     invalid,
		"redis://user:secret%zz@127.0.0.1":        invalid,
		"redis://user:secret@127.0.0.1/name":      invalid,
		"redis://user:secret@127.0.0.1/-1":        invalid,
		"redis://user:secret@127.0.0.1/1/2":       invalid,
		"redis://user:secret@127.0.0.1?db=secret": invalid,
		"redis://user:12#secret@127.0.0.1":        invalid,
		"rediss://user:secret@127.0.0.1":          encrypted,
		"valkeys://127.0.0.1":                     encrypted,
	} {
		_, err := New(Config{Shared: &Shared{URL: text}})
		wantProblem(t, err, want)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed := listener.Addr().String()
	listener.Close()
	unknownHost := strings.Repeat("a", 64) + ".invalid"
	refusing := func(refused, reply string) string {
		return newStub(t, func(_, _ int, command []string) string {
			if command[0] == refused {
				return reply
			}
			return "+OK\r\n"
		}).url
	}
	for address, want := range map[string]string{
		"redis://user:secret@" + closed:                                                     "connection refused",
		"redis://user:secret@" + unknownHost:                                                "the Redis host was not found",
		refusing("AUTH", "-ERR login failed for user user with secret\r\n"):                 "Redis refused the login",
		refusing("AUTH", "-ERR unknown command `AUTH`, with args: `user` `secret`\r\n"):     "Redis refused the login",
		refusing("AUTH", "-WRONGPASS user secret\r\n"):                                      "Redis answered: WRONGPASS",
		refusing("SCRIPT", "-ERR unknown command `SCRIPT`, with args: `user` `secret`\r\n"): "Redis answered: ERR unknown command `SCRIPT`",
	} {
		_, err := trySend(senderTo(t, address), testTimeout, someEntries(t, 1)...)
		wantProblem(t, err, want)
	}
}

func TestAWrongPasswordIsNotRepeated(t *testing.T) {
	t.Parallel()
	address, err := url.Parse(newTestRedis(t).url)
	if err != nil {
		t.Fatal(err)
	}
	address.User = url.UserPassword("user", "secret")
	_, err = trySend(senderTo(t, address.String()), testTimeout, someEntries(t, 1)...)
	wantProblem(t, err, "Redis answered: WRONGPASS")
}

func TestUsesTheDatabaseOfTheAddress(t *testing.T) {
	t.Parallel()
	r := newTestRedis(t)
	r.run("SELECT", 15)
	s := r.sender()
	s.address.database = 15
	jobs := r.metric(kindCounter, "jobs_total", 1000, nil)
	wantOutcomes(t, s, []entry{counted(jobs, 1)}, outcome{})
	wantEqual(t, r.run("HLEN", jobs.keys[0]), int64(2))
}
