// Package metrics is a tiny, dependency-free Prometheus text-format exporter.
// It exists so every SkyReroute process exposes /metrics that a real
// Prometheus server can scrape, without pulling external modules.
package metrics

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Counter struct{ v atomic.Int64 }

func (c *Counter) Inc()         { c.v.Add(1) }
func (c *Counter) Add(n int64)  { c.v.Add(n) }
func (c *Counter) Value() int64 { return c.v.Load() }

type Gauge struct{ v atomic.Int64 }

func (g *Gauge) Set(n int64)  { g.v.Store(n) }
func (g *Gauge) Add(n int64)  { g.v.Add(n) }
func (g *Gauge) Value() int64 { return g.v.Load() }

var defaultBounds = []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5}

type Histogram struct {
	mu     sync.Mutex
	bounds []float64
	counts []uint64
	sum    float64
	n      uint64
}

func (h *Histogram) Observe(d time.Duration) {
	s := d.Seconds()
	h.mu.Lock()
	for i, b := range h.bounds {
		if s <= b {
			h.counts[i]++
		}
	}
	h.sum += s
	h.n++
	h.mu.Unlock()
}

type entry struct {
	kind string // counter | gauge | histogram
	help string
	c    *Counter
	g    *Gauge
	h    *Histogram
}

type Registry struct {
	mu      sync.Mutex
	entries map[string]*entry
}

func NewRegistry() *Registry { return &Registry{entries: map[string]*entry{}} }

func (r *Registry) get(name, kind, help string) *entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e, ok := r.entries[name]; ok {
		return e
	}
	e := &entry{kind: kind, help: help}
	switch kind {
	case "counter":
		e.c = &Counter{}
	case "gauge":
		e.g = &Gauge{}
	case "histogram":
		e.h = &Histogram{bounds: defaultBounds, counts: make([]uint64, len(defaultBounds))}
	}
	r.entries[name] = e
	return e
}

// Counter returns (creating if needed) a counter. name may carry labels,
// e.g. `gateway_requests_total{route="hold",code="200"}`.
func (r *Registry) Counter(name, help string) *Counter { return r.get(name, "counter", help).c }
func (r *Registry) Gauge(name, help string) *Gauge     { return r.get(name, "gauge", help).g }

// Histogram names must not carry labels.
func (r *Registry) Histogram(name, help string) *Histogram { return r.get(name, "histogram", help).h }

func base(name string) string {
	if i := strings.IndexByte(name, '{'); i >= 0 {
		return name[:i]
	}
	return name
}

func (r *Registry) Write(w io.Writer) {
	r.mu.Lock()
	names := make([]string, 0, len(r.entries))
	for n := range r.entries {
		names = append(names, n)
	}
	r.mu.Unlock()
	sort.Strings(names)
	seen := map[string]bool{}
	for _, n := range names {
		r.mu.Lock()
		e := r.entries[n]
		r.mu.Unlock()
		b := base(n)
		if !seen[b] {
			seen[b] = true
			fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", b, e.help, b, e.kind)
		}
		switch e.kind {
		case "counter":
			fmt.Fprintf(w, "%s %d\n", n, e.c.Value())
		case "gauge":
			fmt.Fprintf(w, "%s %d\n", n, e.g.Value())
		case "histogram":
			e.h.mu.Lock()
			for i, bd := range e.h.bounds {
				fmt.Fprintf(w, "%s_bucket{le=\"%g\"} %d\n", n, bd, e.h.counts[i])
			}
			fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n%s_sum %g\n%s_count %d\n", n, e.h.n, n, e.h.sum, n, e.h.n)
			e.h.mu.Unlock()
		}
	}
}

func (r *Registry) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		r.Write(w)
	}
}
