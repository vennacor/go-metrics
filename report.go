package metrics

import (
	"log/slog"
	"sync"
	"testing"
	"time"
)

const (
	reportInterval = time.Hour
	mostMessages   = 1000
)

// Mistakes says what a wrong use of a metric does, such as a missing label.
type Mistakes int

const (
	// Panic makes a mistake panic. It is the default under go test.
	Panic Mistakes = iota + 1
	// Report logs a mistake, each message at most once an hour, and ignores the call. It is the
	// default outside go test.
	Report
)

var undefined = newReporter(nil, 0)

type reporter struct {
	logger *slog.Logger
	mode   Mistakes
	fail   func(message string)
	mu     sync.Mutex
	seen   map[string]time.Time
}

func newReporter(logger *slog.Logger, mode Mistakes) *reporter {
	if mode == 0 {
		mode = Report
		if testing.Testing() {
			mode = Panic
		}
	}
	return &reporter{logger: logger, mode: mode, seen: map[string]time.Time{}}
}

func (r *reporter) mistake(message string) {
	if r.fail != nil {
		r.fail(message)
		return
	}
	if r.mode == Panic {
		panic(message)
	}
	r.report(message)
}

func (r *reporter) report(message string) {
	if !r.due(message) {
		return
	}
	logger := r.logger
	if logger == nil {
		logger = slog.Default()
	}
	defer func() { _ = recover() }()
	logger.Error(message)
}

func (r *reporter) due(message string) bool {
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if last, ok := r.seen[message]; ok && now.Sub(last) < reportInterval {
		return false
	}
	if len(r.seen) >= mostMessages {
		for old, last := range r.seen {
			if now.Sub(last) >= reportInterval {
				delete(r.seen, old)
			}
		}
		if len(r.seen) >= mostMessages {
			return false
		}
	}
	r.seen[message] = now
	return true
}
