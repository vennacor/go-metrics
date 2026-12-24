package metrics

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"
)

const (
	sendInterval = time.Second
	sendTimeout  = time.Second
	closeGrace   = 100 * time.Millisecond
	groupSize    = 200
)

var (
	errClosed   = errors.New("dropped shared metrics: they were recorded after Close")
	errTooLarge = errors.New("the total would be infinite")
)

type groupSender interface {
	ready(ctx context.Context) error
	send(ctx context.Context, entries []entry, unix int64) ([]outcome, error)
	close()
}

type buffer struct {
	sender   groupSender
	reporter *reporter
	ctx      context.Context
	cancel   context.CancelFunc
	wake     chan struct{}
	ended    chan struct{}
	closed   chan struct{}
	round    uint64

	mu      sync.Mutex
	metrics []*heldMetric
	next    chan struct{}
	started bool
	closing bool
}

type heldMetric struct {
	*sharedMetric
	bounds   []float64
	series   map[string]*heldSeries
	accepted int
}

// heldSeries has the round that last stored it, or zero if the store has not accepted it.
type heldSeries struct {
	metric  *heldMetric
	member  string
	waiting *entry
	round   uint64
}

func newBuffer(sender groupSender, reporter *reporter) *buffer {
	ctx, cancel := context.WithCancel(context.Background())
	return &buffer{
		sender:   sender,
		reporter: reporter,
		ctx:      ctx,
		cancel:   cancel,
		wake:     make(chan struct{}, 1),
		ended:    make(chan struct{}),
		closed:   make(chan struct{}),
		next:     make(chan struct{}),
	}
}

func (b *buffer) hold(metric *sharedMetric, bounds []float64) *heldMetric {
	h := &heldMetric{sharedMetric: metric, bounds: bounds, series: map[string]*heldSeries{}}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.metrics = append(b.metrics, h)
	return h
}

func (b *buffer) add(h *heldMetric, member string, value float64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closing {
		return errClosed
	}
	if !b.started {
		b.started = true
		go b.run()
	}
	return h.add(member, value)
}

func (b *buffer) isClosing() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closing
}

func (h *heldMetric) add(member string, value float64) error {
	s := h.series[member]
	if s == nil {
		if h.limit > 0 && len(h.series)-h.accepted >= h.limit {
			return errors.New(h.full())
		}
		s = &heldSeries{metric: h, member: member}
		h.series[member] = s
	}
	if s.waiting == nil {
		s.waiting = &entry{metric: h.sharedMetric, member: member}
		if h.bounds != nil {
			s.waiting.buckets = make([]uint64, len(h.bounds)+1)
		}
	}
	sum := s.waiting.sum + value
	if math.IsInf(sum, 0) {
		return errTooLarge
	}
	s.waiting.sum = sum
	if h.bounds != nil {
		bucket, _ := slices.BinarySearch(h.bounds, value)
		s.waiting.buckets[bucket]++
	}
	return nil
}

func (h *heldMetric) full() string {
	return fmt.Sprintf("dropped a new series of metric [%s]: it has reached its limit of %d series", h.name, h.limit)
}

func (h *heldMetric) accept(s *heldSeries, round uint64) {
	if s.round > 0 {
		h.accepted--
	}
	if round > 0 {
		h.accepted++
	}
	s.round = round
	if round == 0 && s.waiting == nil {
		delete(h.series, s.member)
	}
}

func (h *heldMetric) forgetOldest() {
	excess := h.accepted - h.limit
	if excess <= 0 {
		return
	}
	var accepted []*heldSeries
	for _, s := range h.series {
		if s.round > 0 {
			accepted = append(accepted, s)
		}
	}
	slices.SortFunc(accepted, func(a, b *heldSeries) int { return cmp.Compare(a.round, b.round) })
	for _, s := range accepted[:excess] {
		h.accept(s, 0)
	}
}

func (b *buffer) run() {
	defer close(b.ended)
	for last := false; !last; {
		select {
		case <-b.wake:
		case <-time.After(sendInterval):
		}
		last = b.runRound()
	}
}

func (b *buffer) runRound() (last bool) {
	b.round++
	b.mu.Lock()
	last = b.closing
	done := b.next
	b.next = make(chan struct{})
	var waiting []*heldSeries
	for _, h := range b.metrics {
		for _, s := range h.series {
			if s.waiting != nil {
				waiting = append(waiting, s)
			}
		}
	}
	b.mu.Unlock()
	defer close(done)

	messages := b.sendAll(waiting, last)
	if last {
		b.sender.close()
		b.forgetAll()
	}
	disconnected := make(chan struct{})
	stop := context.AfterFunc(b.ctx, func() {
		defer close(disconnected)
		b.sender.close()
	})
	for _, message := range messages {
		b.reporter.report(message)
	}
	if !stop() {
		<-disconnected
	}
	return last
}

func (b *buffer) forgetAll() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, h := range b.metrics {
		h.series, h.accepted = nil, 0
	}
}

func (b *buffer) sendAll(waiting []*heldSeries, last bool) (messages []string) {
	report := func(message string) { messages = append(messages, message) }
	defer func() {
		if recover() != nil {
			b.sender.close()
			report("dropped shared metrics: sending them failed unexpectedly")
		}
	}()
	for len(waiting) > 0 {
		group := waiting[:min(groupSize, len(waiting))]
		taken, err := b.sendGroup(group, report)
		if taken {
			waiting = waiting[len(group):]
		}
		if err == nil {
			continue
		}
		if taken || last {
			report("dropped shared metrics: " + err.Error())
		}
		if len(waiting) > 0 && !last {
			report("could not store shared metrics yet: " + err.Error())
		}
		break
	}
	return messages
}

func (b *buffer) sendGroup(group []*heldSeries, report func(string)) (taken bool, err error) {
	ctx, cancel := context.WithTimeout(b.ctx, sendTimeout)
	defer cancel()
	if err := b.sender.ready(ctx); err != nil {
		return false, err
	}
	if ctx.Err() != nil {
		return false, problem(ctx, nil)
	}
	var outcomes []outcome
	entries := b.take(group)
	defer func() { b.settle(group, outcomes, report) }()
	outcomes, err = b.sender.send(ctx, entries, time.Now().Unix())
	return true, err
}

func (b *buffer) take(group []*heldSeries) []entry {
	b.mu.Lock()
	defer b.mu.Unlock()
	entries := make([]entry, len(group))
	for i, s := range group {
		entries[i] = *s.waiting
		s.waiting = nil
	}
	return entries
}

// settle gets no outcomes if nobody knows what was stored.
func (b *buffer) settle(group []*heldSeries, outcomes []outcome, report func(string)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i, s := range group {
		round := s.round
		if outcomes != nil {
			round = 0
			switch h, o := s.metric, outcomes[i]; o.status {
			case statusStored:
				if h.limit > 0 {
					round = b.round
				}
			case statusLimit:
				report(h.full())
			case statusDiffers:
				report(fmt.Sprintf("dropped values of metric [%s]: it differs from the stored definition", h.name))
			case statusLayout:
				report("dropped shared metrics: " + o.reason)
			case statusFailed:
				report(fmt.Sprintf("dropped values of metric [%s]: %s", h.name, o.reason))
			}
		}
		s.metric.accept(s, round)
	}
	for _, s := range group {
		s.metric.forgetOldest()
	}
}

func (b *buffer) wakeUp() {
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *buffer) flush() {
	b.mu.Lock()
	next, running := b.next, b.started && !b.closing
	b.mu.Unlock()
	if running {
		b.wakeUp()
		waitFor(next, sendTimeout)
	}
}

func (b *buffer) close() {
	b.mu.Lock()
	first, started := !b.closing, b.started
	b.closing = true
	b.mu.Unlock()
	if !started {
		return
	}
	if !first {
		<-b.closed
		return
	}
	defer close(b.closed)
	b.wakeUp()
	waitFor(b.ended, sendTimeout)
	b.cancel()
	waitFor(b.ended, closeGrace)
}

func waitFor(done <-chan struct{}, longest time.Duration) {
	select {
	case <-done:
	case <-time.After(longest):
	}
}
