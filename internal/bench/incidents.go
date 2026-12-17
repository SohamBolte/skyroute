package bench

import (
	"context"
	"fmt"
	"log"
	"math/rand/v2"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"skyreroute/internal/client"
	"skyreroute/internal/copilot"
	"skyreroute/internal/gateway"
)

// ======================= E6: Disruption Copilot =======================
//
// `bench incidents` stages labelled incidents on a live 4-shard cluster while
// the copilot's collector watches, and saves the digest it would have sent to
// the model together with the ground truth. `skyreroute copilot eval` then
// replays those digests through the model and the rules.
//
// `bench copilot-overhead` checks the other half of the claim: running the
// copilot (even polling 10x a second) does not slow bookings down.

type Incident struct {
	ID         string         `json:"id"`
	Scenario   string         `json:"scenario"`
	Trial      int            `json:"trial"`
	Admission  bool           `json:"admission"`
	Conditions []string       `json:"conditions"`
	Shards     []int          `json:"affected_shards"`
	Actions    []string       `json:"expected_actions"`
	Notes      string         `json:"notes"`
	Digest     copilot.Digest `json:"digest"`
}

type scenario struct {
	name  string
	conds []string
	// run drives the load and the fault; k is the shard the fault targets.
	adm   func(t int) bool
	hot   bool    // 60% of traffic on shard k
	load  float64 // base load, fraction of 4-shard capacity
	surge float64
	fault string // "", kill, pause, two_down
}

func (e Env) Incidents() {
	const shards = 4
	trials := 3
	dur := 30.0
	if e.Quick {
		trials = 1
	}
	capBps := readCapacity(e.Results, shards, 0)
	if capBps == 0 {
		capBps = readCapacity("results/after-fixes", shards, 300)
	}
	always := func(v bool) func(int) bool { return func(int) bool { return v } }
	alt := func(t int) bool { return t%2 == 1 }
	scen := []scenario{
		{name: "healthy", adm: alt, load: 0.45},
		{name: "overload_no_waiting_room", conds: []string{copilot.Overload}, adm: always(false), load: 0.3, surge: 1.8},
		{name: "overload_with_waiting_room", conds: []string{copilot.Overload}, adm: always(true), load: 0.3, surge: 1.8},
		{name: "hot_shard", conds: []string{copilot.HotShard}, adm: alt, hot: true, load: 0.6},
		{name: "leader_crash", conds: []string{copilot.Failover}, adm: alt, load: 0.5, fault: "kill"},
		{name: "stale_leader", conds: []string{copilot.Failover, copilot.StaleLeader}, adm: alt, load: 0.5, fault: "pause"},
		{name: "quorum_loss", conds: []string{copilot.QuorumLoss}, adm: alt, load: 0.5, fault: "two_down"},
		{name: "crash_during_overload", conds: []string{copilot.Overload, copilot.Failover}, adm: always(false), load: 0.3, surge: 1.8, fault: "kill"},
		// held out: added after the rules and prompt were tuned on a dev set without them
		{name: "follower_frozen", adm: alt, load: 0.5, fault: "pause_follower"},
		{name: "two_leaders_crash", conds: []string{copilot.Failover}, adm: alt, load: 0.5, fault: "kill2"},
		{name: "hub_meltdown", conds: []string{copilot.HotShard, copilot.Failover, copilot.StaleLeader}, adm: always(true), hot: true, load: 0.3, surge: 1.6, fault: "pause"},
	}
	flights := make([]string, 4000)
	for i := range flights {
		flights[i] = fmt.Sprintf("FL%05d", i)
	}
	byShard := make([][]string, shards)
	for _, f := range flights {
		s := gateway.ShardFor(f, shards)
		byShard[s] = append(byShard[s], f)
	}

	var out []Incident
	for t := 0; t < trials; t++ {
		for _, sc := range scen {
			k := rand.IntN(shards)
			adm := sc.adm(t)
			o := baseOpts(shards)
			o.Admission, o.Failover = adm, true
			cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", fmt.Sprintf("incident-%s-%d", sc.name, t)), o)
			if err != nil {
				log.Fatal(err)
			}
			col := copilot.NewCollector(cl.GatewayURL, time.Second, 120)
			ctx, cancel := context.WithCancel(context.Background())
			go col.Run(ctx)

			// load
			profile := [][3]float64{{0, dur, sc.load * capBps}}
			if sc.surge > 0 {
				profile = [][3]float64{{0, 8, sc.load * capBps}, {8, 23, sc.surge * capBps}, {23, dur, sc.load * capBps}}
			}
			pick := func() string { return flights[rand.IntN(len(flights))] }
			if sc.hot {
				hot := byShard[k][:40]
				pick = func() string {
					if rand.Float64() < 0.6 {
						return hot[rand.IntN(len(hot))]
					}
					return flights[rand.IntN(len(flights))]
				}
			}
			c := client.New(cl.GatewayURL, 2*time.Second, 4)
			c.BaseBackoff, c.MaxBackoff = 100*time.Millisecond, 2*time.Second
			var bg sync.WaitGroup
			bg.Add(1)
			go func() {
				defer bg.Done()
				time.Sleep(10 * time.Second)
				switch sc.fault {
				case "kill":
					cl.Kill(k, 0)
				case "pause":
					cl.Pause(k, 0)
					time.Sleep(3 * time.Second)
					cl.Resume(k, 0)
					staleWritesTo(cl.Groups[k][0], flights, shards, k, 1500*time.Millisecond)
				case "pause_follower":
					cl.Pause(k, 1)
					time.Sleep(8 * time.Second)
					cl.Resume(k, 1)
				case "kill2":
					cl.Kill(k, 0)
					cl.Kill((k+2)%shards, 0)
				case "two_down":
					cl.Kill(k, 0)
					cl.Kill(k, 1)
				}
			}()
			loadOpen(c, pick, profile)
			bg.Wait()
			time.Sleep(1500 * time.Millisecond) // let the collector see the end
			cancel()
			d := col.Digest(30*time.Second, 5*time.Second)
			cl.Stop()

			inc := Incident{ID: fmt.Sprintf("%s-%d", sc.name, t), Scenario: sc.name, Trial: t, Admission: adm,
				Conditions: append([]string{}, sc.conds...), Digest: d}
			sort.Strings(inc.Conditions)
			switch {
			case sc.fault == "kill2":
				inc.Shards = []int{k, (k + 2) % shards}
				sort.Ints(inc.Shards)
			case sc.fault == "pause_follower":
				inc.Shards = []int{}
			case sc.hot || sc.fault != "":
				inc.Shards = []int{k}
			default:
				inc.Shards = []int{}
			}
			inc.Actions = copilot.ExpectedActions(inc.Conditions, adm)
			inc.Notes = fmt.Sprintf("load %.2fx, surge %.2fx, hot=%v, fault=%q on shard %d, waiting room=%v", sc.load, sc.surge, sc.hot, sc.fault, k, adm)
			rr := copilot.Rules(d)
			log.Printf("incident %-30s truth=%v shards=%v | rules=%v %v", inc.ID, inc.Conditions, inc.Shards, rr.Conditions, rr.Shards)
			out = append(out, inc)
		}
	}
	e.save("incidents", out)
}

// loadOpen is openLoop with a custom flight picker; outcomes are not needed.
func loadOpen(c *client.Client, pick func() string, profile [][3]float64) (booked, total int) {
	end := profile[len(profile)-1][1]
	start := time.Now()
	var mu sync.Mutex
	var wg sync.WaitGroup
	acc, n := 0.0, 0
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for range tick.C {
		el := time.Since(start).Seconds()
		if el >= end {
			break
		}
		rate := 0.0
		for _, p := range profile {
			if el >= p[0] && el < p[1] {
				rate = p[2]
			}
		}
		acc += rate * 0.01
		for acc >= 1 {
			acc--
			n++
			i := n
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, oc := c.Book(context.Background(), fmt.Sprintf("i%d", i), pick(), rand.IntN(3), false)
				mu.Lock()
				total++
				if oc == client.Booked {
					booked++
				}
				mu.Unlock()
			}()
		}
	}
	wg.Wait()
	return
}

type OverheadRun struct {
	Mode     string  `json:"mode"` // off | 1hz | 10hz
	Trial    int     `json:"trial"`
	Offered  float64 `json:"offered_bps"`
	Booked   int     `json:"booked"`
	Arrivals int     `json:"arrivals"`
	P50      float64 `json:"p50_ms"`
	P99      float64 `json:"p99_ms"`
	Scrapes  int     `json:"copilot_http_gets"`
}

func (e Env) CopilotOverhead() {
	const shards = 4
	trials, dur := 3, 30.0
	if e.Quick {
		trials, dur = 1, 10
	}
	capBps := readCapacity(e.Results, shards, 0)
	if capBps == 0 {
		capBps = readCapacity("results/after-fixes", shards, 300)
	}
	flights := make([]string, 4000)
	for i := range flights {
		flights[i] = fmt.Sprintf("FL%05d", i)
	}
	var out []OverheadRun
	for t := 0; t < trials; t++ {
		for _, mode := range []string{"off", "1hz", "10hz"} {
			o := baseOpts(shards)
			o.Admission, o.Failover = true, true
			cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", fmt.Sprintf("overhead-%s-%d", mode, t)), o)
			if err != nil {
				log.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			var col *copilot.Collector
			if mode != "off" {
				every := time.Second
				if mode == "10hz" {
					every = 100 * time.Millisecond
				}
				col = copilot.NewCollector(cl.GatewayURL, every, 600)
				go col.Run(ctx)
				// and analyse every 5 s with the rules, as the watch loop does
				go func() {
					cp := &copilot.Copilot{}
					tk := time.NewTicker(5 * time.Second)
					defer tk.Stop()
					for {
						select {
						case <-ctx.Done():
							return
						case <-tk.C:
							cp.Analyze(ctx, col.Digest(30*time.Second, 5*time.Second))
						}
					}
				}()
			}
			c := client.New(cl.GatewayURL, 2*time.Second, 4)
			evs := openLoop(c, flights, [][3]float64{{0, dur, 0.6 * capBps}}, func(int) int { return 1 })
			cancel()
			var lat []float64
			booked := 0
			for _, ev := range evs {
				if ev.Outcome == string(client.Booked) {
					booked++
					lat = append(lat, ev.LatMs)
				}
			}
			r := OverheadRun{Mode: mode, Trial: t, Offered: 0.6 * capBps, Booked: booked, Arrivals: len(evs),
				P50: nan0(pct(lat, 50)), P99: nan0(pct(lat, 99))}
			if col != nil {
				r.Scrapes = col.Scrapes
			}
			cl.Stop()
			log.Printf("copilot-overhead mode=%s trial=%d booked=%d/%d p50=%.1fms p99=%.1fms gets=%d", mode, t, booked, len(evs), r.P50, r.P99, r.Scrapes)
			out = append(out, r)
		}
	}
	e.save("copilot_overhead", out)
}
