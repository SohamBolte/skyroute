// Package rebook is the disruption/rebooking engine. It consumes cancellation
// events from the event stream, expands each into affected passengers, and
// re-accommodates them through the normal booking API in policy order:
//
//	fcfs     - order in which passengers reached us (models "fastest refresher wins")
//	priority - (priority class, arrival): tight connections / special needs first
package rebook

import (
	"container/heap"
	"context"
	"sync"
	"time"

	"skyreroute/internal/client"
	"skyreroute/internal/eventlog"
)

type Passenger struct {
	ID       string `json:"id"`
	Priority int    `json:"priority"` // 0 = highest
	Arrival  int    `json:"arrival"`
}

type Result struct {
	ID       string  `json:"id"`
	Priority int     `json:"priority"`
	SameDay  bool    `json:"same_day"`
	Flight   string  `json:"flight"`
	Outcome  string  `json:"outcome"`
	WaitMs   float64 `json:"wait_ms"`
}

type pq struct {
	items  []Passenger
	policy string
}

func (q pq) Len() int { return len(q.items) }
func (q pq) Less(i, j int) bool {
	a, b := q.items[i], q.items[j]
	if q.policy == "priority" && a.Priority != b.Priority {
		return a.Priority < b.Priority
	}
	return a.Arrival < b.Arrival
}
func (q pq) Swap(i, j int) { q.items[i], q.items[j] = q.items[j], q.items[i] }
func (q *pq) Push(x any)   { q.items = append(q.items, x.(Passenger)) }
func (q *pq) Pop() any     { n := len(q.items); x := q.items[n-1]; q.items = q.items[:n-1]; return x }

type Engine struct {
	Client  *client.Client
	Policy  string
	Workers int
	SameDay []string
	NextDay []string
}

// Run consumes nEvents cancellation events (payload []Passenger) and returns
// one Result per affected passenger. Wait is measured from event publish time.
func (e *Engine) Run(ctx context.Context, log *eventlog.Log, group string, nEvents int) []Result {
	var mu sync.Mutex
	cond := sync.NewCond(&mu)
	q := &pq{policy: e.Policy}
	publishedAt := map[string]time.Time{}
	consumed := 0
	done := false

	go func() {
		for consumed < nEvents {
			evs := log.Poll(group, 100, 200*time.Millisecond)
			mu.Lock()
			for _, ev := range evs {
				for _, p := range ev.Payload.([]Passenger) {
					heap.Push(q, p)
					publishedAt[p.ID] = ev.At
				}
				consumed++
			}
			mu.Unlock()
			if len(evs) > 0 {
				log.Commit(group, evs[len(evs)-1].Offset+1)
			}
			cond.Broadcast()
		}
		mu.Lock()
		done = true
		mu.Unlock()
		cond.Broadcast()
	}()

	var out []Result
	var wg sync.WaitGroup
	for w := 0; w < e.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				mu.Lock()
				for q.Len() == 0 && !done {
					cond.Wait()
				}
				if q.Len() == 0 && done {
					mu.Unlock()
					return
				}
				p := heap.Pop(q).(Passenger)
				t0 := publishedAt[p.ID]
				mu.Unlock()
				r := Result{ID: p.ID, Priority: p.Priority, Outcome: "unaccommodated"}
				try := func(flights []string, same bool) bool {
					for _, f := range flights {
						_, oc := e.Client.Book(ctx, p.ID, f, p.Priority, false)
						if oc == client.Booked {
							r.Flight, r.SameDay, r.Outcome = f, same, "rebooked"
							return true
						}
					}
					return false
				}
				if !try(e.SameDay, true) {
					try(e.NextDay, false)
				}
				r.WaitMs = float64(time.Since(t0).Microseconds()) / 1000
				mu.Lock()
				out = append(out, r)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return out
}
