# go-metrics

Prometheus metrics that never break the app that records them. It builds on the official client,
[`prometheus/client_golang`](https://github.com/prometheus/client_golang), follows
[metrics-spec](https://github.com/vennacor/metrics-spec) and has a fake for tests.

## Install

It has no version yet, so use a commit:

```sh
go get github.com/vennacor/go-metrics@main
```

It needs Go 1.26 or newer. The package is called `metrics`:

```go
import metrics "github.com/vennacor/go-metrics"
```

## Local metrics

Local metrics live in your process. Build one `Metrics` with your namespace, then define metrics on
it and record through the handles. Handles and `Metrics` work from any goroutine.

```go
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
```

This exports `mailer_jobs_total{environment="production",queue="mail"} 3`, among others. Without a
namespace, the name alone is exported.

Label values are in the order of the definition. `nil` buckets mean the default buckets, which
`DefaultBuckets` changes.

To time a function, use `ObserveSince` with `defer`. It also records when the function returns an
error or panics:

```go
send := func(provider string) error {
	defer seconds.ObserveSince(time.Now(), provider)
	return nil
}
```

Go reads the label value at the `defer` line. A change to `provider` after that line is not seen.

Keep label values few. A user id or a full URL makes a new series each time, and local metrics have
no series limit. Label values are cut to 200 characters, and bytes that are not valid UTF-8 become `?`.

## Shared metrics

Shared counters and histograms add up in Redis or Valkey, together with those of other processes and
of apps that use another library of the standard.

```go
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
```

`Handler()` and `Render()` do not contain shared metrics. The Django, PHP or Laravel app that uses
the same Redis serves them.

`Shared` needs its own namespace and default labels. Those of `Config` are only for local metrics.
To add up with another app, these must be the same in both:

- the Redis server and database number
- the prefix and the namespace
- the metric's name, type and label names, with the labels in the same order
- the names of the default labels, in the same order
- the buckets of a histogram
- the series limit: `MaxSeries`, or `MaxSeriesFor` for one metric

If the label names or the buckets differ from the stored ones, that is reported and the values are
dropped. Other differences are not noticed: the apps then do not add up, or use different limits.
Values for new series are also reported and dropped once a metric has reached its limit. A local and
a shared metric cannot have the same name.

Go cannot tell a setting that you leave out from an empty one. So three settings work differently
from the other libraries:

- Leaving out `Namespace` in `Shared` is no error. The names then have no namespace.
- An empty `Prefix` means `metrics:`. Elsewhere an empty prefix means the same as `metrics`, without
  the colon, so set `Prefix: "metrics"` to add up with such an app.
- `MaxSeries: 0` means 1000. For no limit, set a negative number. In `MaxSeriesFor`, 0 also means no
  limit.

### When Redis is down

Recording never waits for Redis. It adds to totals in memory, and one goroutine sends them every
second. It starts with the first shared value. While Redis cannot be reached, or refuses the login,
the totals stay in memory and are sent once it answers again.

Some values can still be lost:

- If the connection breaks while a group of up to 200 series is being sent, or the answer takes
  longer than a second, that group may have arrived. It is dropped and not sent again, so an outage
  can make the totals too low, never too high.
- Values that Redis refuses are dropped, for example when it is out of memory.
- What is still in memory when the process ends is lost.

`MaxSeries` also limits what is kept in memory during an outage: new series over the limit are
dropped. With a negative `MaxSeries` nothing limits it.

Reports say whether values were kept or dropped. They are `slog` errors, each message at most once
an hour, and never a panic.

### Redis permissions

A Redis user with restricted commands needs these, on keys that start with the prefix in braces,
such as `{metrics:}*`:

- `AUTH`, `SELECT` for a database other than 0, `SCRIPT LOAD` and `EVALSHA`
- `GET`, `SETNX` and `TYPE`
- `HGET`, `HSET`, `HSETNX`, `HDEL`, `HINCRBY` and `HINCRBYFLOAT`
- `SADD`
- `ZADD`, `ZCARD` and `ZSCORE`

A user who lacks some of them can leave a series partly stored.

### Shutdown

`Close()` sends what was recorded so far, waits for that at most about one second, and ends the
connection. If Redis is slow or silent, the rest is dropped and reported. Values recorded after
`Close()` are dropped too. Local metrics keep working.

Call it before the process exits, also when a signal ends it:

```go
func main() {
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
```

`os.Exit` and `log.Fatal` skip `defer`, so call `Close()` before them.

`Flush()` also sends what was recorded so far and waits at most one second, but the metrics can be
used afterwards. If Redis is slow, it can return before the values are sent.

### Not supported

- shared gauges
- Redis Cluster and Sentinel
- encrypted connections (`rediss://`)
- reading, pruning or wiping the shared totals

## Serving the metrics

`Handler()` returns an `http.Handler` for a route of your app:

```go
mux := http.NewServeMux()
mux.Handle("GET /metrics", m.Handler())
```

`Render()` returns the same text as a string. If some metrics cannot be gathered, both still give
the others, and `Render()` also returns an error.

## Mistakes

A mistake is, for example, a missing label value, a counter that goes down, a value that is not
finite, or a second definition of a name that differs from the first.

- Under `go test`, a mistake panics.
- Otherwise it is reported as a `slog` error and the call does nothing. Each message is reported at
  most once an hour.
- With a [fake](#testing), it fails the test.

After a wrong definition is reported, its handle does nothing. The first definition keeps working.

`Mistakes: metrics.Panic` or `Mistakes: metrics.Report` in `Config` overrides what happens without a
fake. Reports go to `Logger`, or to `slog.Default()` if you set none.

A handle that was never defined, such as `var jobs *metrics.Counter`, belongs to no `Metrics`. Using
it always panics under `go test` and is always reported to `slog.Default()` otherwise, whatever
`Mistakes` or a fake says.

`New` returns an error for an invalid namespace, default label or list of default buckets. Check it:
defining a metric on the `nil` it then returns panics.

## Process metrics

`ProcessMetrics` adds the official client's metrics about the process and the Go runtime, such as
`process_open_fds` and `go_goroutines`. Their names do not get your namespace. Which process metrics
exist depends on the operating system.

```go
m, err := metrics.New(metrics.Config{
	Namespace:      "mailer",
	ProcessMetrics: true,
})
```

## An existing registry

If your app already has `prometheus` metrics, pass their registry, so one scrape has both. This is
the official client's default registry:

```go
m, err := metrics.New(metrics.Config{
	Namespace: "mailer",
	Registry:  prometheus.DefaultRegisterer.(*prometheus.Registry),
})
```

Defining a name that the registry already has is a mistake. So two `Metrics` on one registry cannot
define the same exported name. A name stays taken after its metric is unregistered. With
`ProcessMetrics`, a registry that already has the process or Go runtime metrics keeps its own.

## Testing

`NewFake(t)` remembers what was recorded. It has no namespace and no default labels, and its
`Handler()` and `Render()` are empty. Shared metrics work on it without settings and without Redis.

```go
func handleJob(m *metrics.Metrics) {
	jobs := m.Counter("jobs_total", "Jobs", "queue")
	jobs.Inc("mail")
}

func TestJobIsCounted(t *testing.T) {
	fake := metrics.NewFake(t)
	handleJob(fake.Metrics())
	fake.AssertIncrementedBy("jobs_total", map[string]string{"queue": "mail"}, 1)
}
```

| Assertion | Passes when |
| --- | --- |
| `AssertIncremented(name, labels)` | A counter or gauge was increased |
| `AssertIncrementedBy(name, labels, by)` | The increases add up to `by` |
| `AssertSet(name, labels, value)` | The last `Set` was to `value` |
| `AssertObserved(name, labels)` | A histogram observed a value |
| `AssertObservedTimes(name, labels, times)` | It observed exactly `times` values |
| `AssertNothingRecorded()` | Nothing was recorded |

Give names without the namespace. Give any of the metric's labels, or `nil` to match every series. An
assertion about a metric or label that does not exist fails.

A failed assertion or a mistake marks the test as failed and lets it go on. Mistakes made after the
test has ended, for example by a goroutine that is still running, are ignored.

## Demo

[`demo/`](demo/README.md) is a Django shop and a Go worker that add up one counter through Redis.

## License

MIT. See the `LICENSE` file.
