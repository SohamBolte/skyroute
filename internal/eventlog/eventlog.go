// Package eventlog is an in-memory, append-only event stream with independent
// consumer-group offsets (a local stand-in for Kafka / Kinesis). A disruption
// is published once and each consumer group reads it at its own pace.
package eventlog

import (
	"sync"
	"time"
)

type Event struct {
	Offset  int
	At      time.Time
	Type    string
	Flight  string
	Payload any
}

type Log struct {
	mu      sync.Mutex
	cond    *sync.Cond
	entries []Event
	offsets map[string]int
}

func New() *Log {
	l := &Log{offsets: map[string]int{}}
	l.cond = sync.NewCond(&l.mu)
	return l
}

func (l *Log) Publish(e Event) int {
	l.mu.Lock()
	e.Offset = len(l.entries)
	e.At = time.Now()
	l.entries = append(l.entries, e)
	l.mu.Unlock()
	l.cond.Broadcast()
	return e.Offset
}

// Poll returns up to max events after the group's committed offset, waiting
// up to wait for at least one. Offsets advance only via Commit (at-least-once).
func (l *Log) Poll(group string, max int, wait time.Duration) []Event {
	deadline := time.Now().Add(wait)
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.offsets[group] >= len(l.entries) && time.Now().Before(deadline) {
		go func() { time.Sleep(10 * time.Millisecond); l.cond.Broadcast() }()
		l.cond.Wait()
	}
	off := l.offsets[group]
	end := off + max
	if end > len(l.entries) {
		end = len(l.entries)
	}
	return append([]Event(nil), l.entries[off:end]...)
}

func (l *Log) Commit(group string, next int) {
	l.mu.Lock()
	if next > l.offsets[group] {
		l.offsets[group] = next
	}
	l.mu.Unlock()
}

func (l *Log) Lag(group string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.entries) - l.offsets[group]
}
