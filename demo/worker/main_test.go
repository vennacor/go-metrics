package main

import (
	"testing"

	metrics "github.com/vennacor/go-metrics"
)

func TestAJobIsCountedByItsResult(t *testing.T) {
	for _, test := range []struct {
		fail   bool
		result string
	}{{false, "done"}, {true, "failed"}} {
		fake := metrics.NewFake(t)

		handle(job{ID: 1, Fail: test.fail}, define(fake.Metrics()))

		fake.AssertIncrementedBy("jobs_total", nil, 1)
		fake.AssertIncrementedBy("jobs_total", map[string]string{"queue": "mail", "result": test.result}, 1)
		fake.AssertObservedTimes("job_seconds", map[string]string{"queue": "mail"}, 1)
		fake.AssertObservedTimes("worker_mail_seconds", map[string]string{"provider": "ses"}, 1)
		fake.AssertSet("worker_busy", nil, 0)
	}
}
