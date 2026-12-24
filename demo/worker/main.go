// Command worker takes mail jobs from a queue and counts them into the shop's metrics.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gomodule/redigo/redis"
	metrics "github.com/vennacor/go-metrics"
)

type job struct {
	ID   int  `json:"id"`
	Fail bool `json:"fail"`
}

type workerMetrics struct {
	jobs        *metrics.Counter
	jobSeconds  *metrics.Histogram
	busy        *metrics.Gauge
	mailSeconds *metrics.Histogram
}

func define(m *metrics.Metrics) workerMetrics {
	return workerMetrics{
		jobs:        m.SharedCounter("jobs_total", "Jobs", "queue", "result"),
		jobSeconds:  m.SharedHistogram("job_seconds", "Time to do a job", []float64{0.01, 0.1, 1}, "queue"),
		busy:        m.Gauge("worker_busy", "Whether a job is running"),
		mailSeconds: m.Histogram("worker_mail_seconds", "Time to send a mail", nil, "provider"),
	}
}

func handle(j job, m workerMetrics) {
	defer m.jobSeconds.ObserveSince(time.Now(), "mail")
	m.busy.Set(1)
	defer m.busy.Set(0)

	sending := time.Now()
	time.Sleep(5 * time.Millisecond)
	m.mailSeconds.ObserveSince(sending, "ses")
	result := "done"
	if j.Fail {
		log.Printf("could not send the mail of order %d", j.ID)
		result = "failed"
	}
	m.jobs.Inc("mail", result)
}

func work(ctx context.Context, url string, m workerMetrics) {
	var queue redis.Conn
	for ctx.Err() == nil {
		var err error
		if queue == nil {
			queue, err = redis.DialURL(url, redis.DialConnectTimeout(time.Second),
				redis.DialReadTimeout(time.Second), redis.DialWriteTimeout(time.Second))
		}
		var popped [][]byte
		if err == nil {
			// Not tied to ctx: a BLPOP that is cut off can lose the job.
			popped, err = redis.ByteSlices(queue.Do("BLPOP", "jobs", 0.2))
		}
		switch {
		case errors.Is(err, redis.ErrNil):
		case err != nil:
			log.Printf("the queue failed, trying again: %v", err)
			if queue != nil {
				queue.Close()
				queue = nil
			}
			select {
			case <-ctx.Done():
			case <-time.After(500 * time.Millisecond):
			}
		default:
			var j job
			if err := json.Unmarshal(popped[1], &j); err != nil {
				log.Print("skipped a job that is not valid")
				continue
			}
			handle(j, m)
		}
	}
	if queue != nil {
		queue.Close()
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	m, err := metrics.New(metrics.Config{
		ProcessMetrics: true,
		Shared: &metrics.Shared{
			URL:           os.Getenv("REDIS_URL"),
			Prefix:        "metrics:",
			Namespace:     "shop",
			DefaultLabels: [][2]string{{"environment", "demo"}},
		},
	})
	if err != nil {
		return err
	}
	defer m.Close()

	listener, err := net.Listen("tcp", ":9100")
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m.Handler())
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()

	work(ctx, os.Getenv("QUEUE_URL"), define(m))

	deadline, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return server.Shutdown(deadline)
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
