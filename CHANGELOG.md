# Changelog

## Unreleased

- Local counters, gauges and histograms.
- Default labels, default buckets, and `ObserveSince` for timing with `defer`.
- `Handler()` serves the metrics, and `Render()` returns the Prometheus text.
- Mistakes panic under `go test` and are reported through `slog` otherwise.
- Process and Go runtime metrics.
- Use of an existing `prometheus` registry.
- `NewFake(t)` with assertions for tests.
