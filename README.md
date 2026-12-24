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
`Handler()` and `Render()` are empty.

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

## License

MIT. See the `LICENSE` file.
