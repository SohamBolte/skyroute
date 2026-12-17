package bench

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"skyreroute/internal/client"
	"skyreroute/internal/eventlog"
	"skyreroute/internal/gateway"
	"skyreroute/internal/rebook"
	"skyreroute/internal/shard"
)

type Env struct {
	Bin     string
	Results string
	Quick   bool
}

func (e Env) save(name string, v any) {
	_ = os.MkdirAll(e.Results, 0o755)
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		log.Printf("ERROR: could not encode %s results: %v", name, err)
		return
	}
	p := filepath.Join(e.Results, name+".json")
	_ = os.WriteFile(p, b, 0o644)
	log.Printf("wrote %s", p)
}

func pct(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return math.NaN()
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	i := int(math.Ceil(p/100*float64(len(s)))) - 1
	if i < 0 {
		i = 0
	}
	return s[i]
}

func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return math.NaN()
	}
	t := 0.0
	for _, x := range xs {
		t += x
	}
	return t / float64(len(xs))
}

// scrape reads one un-labelled or exactly-labelled sample from a /metrics page.
// It retries a busy process a few times and returns NaN if it never answers.
func scrape(url, name string) float64 {
	var resp *http.Response
	var err error
	for a := 0; a < 5; a++ {
		if resp, err = scrapeClient.Get(url + "/metrics"); err == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err != nil {
		log.Printf("scrape %s: %v", url, err)
		return math.NaN()
	}
	defer resp.Body.Close()
	sc := bufio.NewScanner(resp.Body)
	total := 0.0
	found := false
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Fields(line)
		if len(f) != 2 {
			continue
		}
		if f[0] == name || (strings.HasSuffix(name, "{") && strings.HasPrefix(f[0], name)) {
			v, _ := strconv.ParseFloat(f[1], 64)
			total += v
			found = true
		}
	}
	if !found {
		return 0
	}
	return total
}

func dump(url string) []shard.SeatRecord {
	resp, err := http.Get(url + "/dump")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var out []shard.SeatRecord
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return out
}

const commitDelay = 5 * time.Millisecond

var scrapeClient = &http.Client{Timeout: 2 * time.Second}

func nan0(v float64) float64 {
	if math.IsNaN(v) {
		return 0
	}
	return v
}

// sumOK adds a scraped value, treating an unreachable process as 0.
func sumOK(t *float64, v float64) {
	if !math.IsNaN(v) {
		*t += v
	}
}

func baseOpts(shards int) ClusterOpts {
	return ClusterOpts{Shards: shards, Replicas: 3, Mode: "safe", Seats: 180, CommitDelay: commitDelay,
		HoldTTL: 30 * time.Second, MaxInflight: 4, MaxQueue: 100, MaxWait: 750 * time.Millisecond}
}

// ======================= E1: horizontal scaling =======================

type ScalingRow struct {
	Label        string  `json:"label"`
	Shards       int     `json:"shards"`
	Workers      int     `json:"workers"`
	Bookings     int     `json:"bookings"`
	Throughput   float64 `json:"bookings_per_sec"`
	P50          float64 `json:"p50_ms"`
	P95          float64 `json:"p95_ms"`
	P99          float64 `json:"p99_ms"`
	Failed       int     `json:"failed"`
	ShardWritesP float64 `json:"shard_write_p50_hint"`
}

func closedLoop(c *client.Client, flights []string, workers int, warm, dur time.Duration) (lat []float64, booked, failed int) {
	ctx, cancel := context.WithTimeout(context.Background(), warm+dur)
	defer cancel()
	start := time.Now()
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				f := flights[rand.IntN(len(flights))]
				t0 := time.Now()
				_, oc := c.Book(ctx, fmt.Sprintf("p%d-%d", w, i), f, 2, false)
				el := time.Since(t0)
				if ctx.Err() != nil || t0.Sub(start) < warm {
					continue
				}
				mu.Lock()
				if oc == client.Booked {
					lat = append(lat, float64(el.Microseconds())/1000)
					booked++
				} else {
					failed++
				}
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	return
}

func (e Env) Scaling() {
	dur, warm := 20*time.Second, 3*time.Second
	if e.Quick {
		dur = 6 * time.Second
	}
	var rows []ScalingRow
	flights := make([]string, 4000)
	for i := range flights {
		flights[i] = fmt.Sprintf("FL%05d", i)
	}
	run := func(label string, n int, fl []string, workers int) {
		o := baseOpts(n)
		cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", "scaling-"+label), o)
		if err != nil {
			log.Fatal(err)
		}
		c := client.New(cl.GatewayURL, 5*time.Second, 3)
		lat, booked, failed := closedLoop(c, fl, workers, warm, dur)
		cl.Stop()
		r := ScalingRow{Label: label, Shards: n, Workers: workers, Bookings: booked, Throughput: float64(booked) / dur.Seconds(),
			P50: pct(lat, 50), P95: pct(lat, 95), P99: pct(lat, 99), Failed: failed}
		log.Printf("scaling %-10s shards=%d workers=%d thr=%.0f/s p50=%.1f p95=%.1f p99=%.1f failed=%d", label, n, workers, r.Throughput, r.P50, r.P95, r.P99, failed)
		rows = append(rows, r)
	}
	for _, n := range []int{1, 2, 4, 8} {
		run(fmt.Sprintf("uniform-%d", n), n, flights, 16*n)
	}
	// Worst case: every request targets flights that live on one shard
	// (a hub meltdown where everyone wants the same few departures).
	var hot []string
	for _, f := range flights {
		if gateway.ShardFor(f, 4) == 0 {
			hot = append(hot, f)
		}
		if len(hot) == 20 {
			break
		}
	}
	run("hotspot-4", 4, hot, 64)
	e.save("scaling", rows)
}

// ======================= E2: surge / waiting room =======================

type SurgeEvent struct {
	Arrive  float64 `json:"arrive_s"`
	Done    float64 `json:"done_s"`
	Outcome string  `json:"outcome"`
	LatMs   float64 `json:"lat_ms"`
}

type SurgeRun struct {
	Admission bool         `json:"admission"`
	Capacity  float64      `json:"capacity_bps"`
	Profile   [][3]float64 `json:"profile"` // [start_s, end_s, rate]
	Events    []SurgeEvent `json:"events"`
	Wasted    float64      `json:"wasted_work"`
	Rejected  float64      `json:"rejected_429"`
	Requests  int64        `json:"client_requests"`
	Retries   int64        `json:"client_retries"`
	Timeouts  int64        `json:"client_timeouts"`
	Expired   float64      `json:"holds_expired"`
	ExpiryAt  []float64    `json:"expiry_samples"`

	EarlyReleased   float64 `json:"holds_released_early"`
	ReleasesSent    int64   `json:"client_releases_sent"`
	ReaperWrites    float64 `json:"reaper_writes"`
	DeadlineDropped float64 `json:"deadline_dropped"` // gateway + shard
	LateCommits     float64 `json:"late_commits"`
	Stepdowns       float64 `json:"leader_stepdowns"`
	Resumes         float64 `json:"leader_resumes"`
}

func readCapacity(results string, shards int, fallback float64) float64 {
	b, err := os.ReadFile(filepath.Join(results, "scaling.json"))
	if err != nil {
		return fallback
	}
	var rows []ScalingRow
	_ = json.Unmarshal(b, &rows)
	for _, r := range rows {
		if r.Label == fmt.Sprintf("uniform-%d", shards) {
			return r.Throughput
		}
	}
	return fallback
}

func openLoop(c *client.Client, flights []string, profile [][3]float64, prioOf func(i int) int) []SurgeEvent {
	total := profile[len(profile)-1][1]
	start := time.Now()
	var mu sync.Mutex
	var evs []SurgeEvent
	var wg sync.WaitGroup
	acc := 0.0
	n := 0
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for range tick.C {
		el := time.Since(start).Seconds()
		if el >= total {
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
				t0 := time.Now()
				_, oc := c.Book(context.Background(), fmt.Sprintf("s%d", i), flights[rand.IntN(len(flights))], prioOf(i), false)
				t1 := time.Now()
				mu.Lock()
				evs = append(evs, SurgeEvent{t0.Sub(start).Seconds(), t1.Sub(start).Seconds(), string(oc), float64(t1.Sub(t0).Microseconds()) / 1000})
				mu.Unlock()
			}()
		}
	}
	wg.Wait()
	return evs
}

func (e Env) Surge() {
	const shards = 4
	capBps := readCapacity(e.Results, shards, 300)
	flights := make([]string, 4000)
	for i := range flights {
		flights[i] = fmt.Sprintf("FL%05d", i)
	}
	profile := [][3]float64{{0, 10, 0.5 * capBps}, {10, 25, 3 * capBps}, {25, 60, 0.5 * capBps}}
	if e.Quick {
		profile = [][3]float64{{0, 5, 0.5 * capBps}, {5, 12, 3 * capBps}, {12, 25, 0.5 * capBps}}
	}
	var runs []SurgeRun
	for _, adm := range []bool{false, true} {
		o := baseOpts(shards)
		o.Admission = adm
		cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", fmt.Sprintf("surge-adm-%v", adm)), o)
		if err != nil {
			log.Fatal(err)
		}
		c := client.New(cl.GatewayURL, 2*time.Second, 4)
		c.BaseBackoff, c.MaxBackoff = 100*time.Millisecond, 2*time.Second
		var expMu sync.Mutex
		var expSamples []float64
		stopSampling := make(chan struct{})
		go func() { // sample expired-hold counters once per second
			for {
				select {
				case <-stopSampling:
					return
				case <-time.After(time.Second):
				}
				t := 0.0
				for _, g := range cl.Groups {
					sumOK(&t, scrape(g[0], "shard_holds_expired_total"))
				}
				expMu.Lock()
				expSamples = append(expSamples, t)
				expMu.Unlock()
			}
		}()
		evs := openLoop(c, flights, profile, func(int) int { return 2 })
		close(stopSampling)
		r := SurgeRun{Admission: adm, Capacity: capBps, Profile: profile, Events: evs,
			Wasted:   nan0(scrape(cl.GatewayURL, "gateway_wasted_work_total")),
			Rejected: nan0(scrape(cl.GatewayURL, `gateway_requests_total{route="hold",code="429"}`)) + nan0(scrape(cl.GatewayURL, `gateway_requests_total{route="confirm",code="429"}`)),
			Requests: c.Stats.Requests.Load(), Retries: c.Stats.Retries.Load(), Timeouts: c.Stats.Timeouts.Load()}
		r.ReleasesSent = c.Stats.Releases.Load()
		sumOK(&r.DeadlineDropped, scrape(cl.GatewayURL, "gateway_deadline_dropped_total"))
		for _, g := range cl.Groups {
			sumOK(&r.EarlyReleased, scrape(g[0], "shard_holds_released_total"))
			sumOK(&r.ReaperWrites, scrape(g[0], "shard_reaper_writes_total"))
			sumOK(&r.DeadlineDropped, scrape(g[0], "shard_deadline_dropped_total"))
			sumOK(&r.LateCommits, scrape(g[0], "shard_late_commits_total"))
			for _, u := range g {
				sumOK(&r.Stepdowns, scrape(u, "shard_stepdowns_total"))
				sumOK(&r.Resumes, scrape(u, "shard_resumes_total"))
			}
		}
		expMu.Lock()
		r.ExpiryAt = expSamples
		if len(expSamples) > 0 {
			r.Expired = expSamples[len(expSamples)-1]
		}
		expMu.Unlock()
		cl.Stop()
		booked := 0
		for _, ev := range evs {
			if ev.Outcome == "booked" {
				booked++
			}
		}
		log.Printf("surge admission=%v stepdowns=%.0f resumes=%.0f expired=%.0f early_released=%.0f reaper_writes=%.0f arrivals=%d booked=%d wasted=%.0f late_commits=%.0f deadline_dropped=%.0f rejected=%.0f timeouts=%d retries=%d",
			adm, r.Stepdowns, r.Resumes, r.Expired, r.EarlyReleased, r.ReaperWrites, len(evs), booked, r.Wasted, r.LateCommits, r.DeadlineDropped, r.Rejected, r.Timeouts, r.Retries)
		runs = append(runs, r)
	}
	e.save("surge", runs)
}

// ======================= E3: consistency under contention =======================

type ContentionTrial struct {
	Mode           string `json:"mode"`
	Trial          int    `json:"trial"`
	Capacity       int    `json:"capacity"`
	Passengers     int    `json:"passengers"`
	Abandoned      int    `json:"abandoned_holds"`
	AckedBookings  int    `json:"acked_bookings"`
	DoubleSold     int    `json:"double_sold_seats"`
	Oversold       int    `json:"oversold"`
	SoldAfterWave1 int    `json:"sold_after_wave1"`
	ResoldWave2    int    `json:"resold_in_wave2"`
	FinalSold      int    `json:"final_sold_leader"`
	FinalHeld      int    `json:"final_held_leader"`
	Divergent      int    `json:"replica_divergent_seats"`
}

func (e Env) Contention() {
	trials := 5
	if e.Quick {
		trials = 2
	}
	const nFlights, seats, wave1, wave2 = 4, 50, 1500, 300
	flights := []string{"HOT0", "HOT1", "HOT2", "HOT3"}
	var out []ContentionTrial
	for _, mode := range []string{"naive", "safe"} {
		for t := 0; t < trials; t++ {
			o := baseOpts(1)
			o.Mode, o.Seats, o.HoldTTL = mode, seats, 2*time.Second
			cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", fmt.Sprintf("contention-%s-%d", mode, t)), o)
			if err != nil {
				log.Fatal(err)
			}
			c := client.New(cl.GatewayURL, 5*time.Second, 6)
			ledger := map[string]map[string]bool{}
			var mu sync.Mutex
			acked, abandoned := 0, 0
			wave := func(n int, prefix string, abandonFrac float64) int {
				var wg sync.WaitGroup
				got := 0
				gate := make(chan struct{})
				for i := 0; i < n; i++ {
					wg.Add(1)
					go func(i int) {
						defer wg.Done()
						<-gate // release everyone at once
						ab := rand.Float64() < abandonFrac
						b, oc := c.Book(context.Background(), fmt.Sprintf("%s%d", prefix, i), flights[rand.IntN(nFlights)], 2, ab)
						mu.Lock()
						defer mu.Unlock()
						if oc == client.Abandoned {
							abandoned++
						}
						if oc == client.Booked {
							k := fmt.Sprintf("%s#%d", b.Flight, b.Seat)
							if ledger[k] == nil {
								ledger[k] = map[string]bool{}
							}
							ledger[k][b.Passenger] = true
							acked++
							got++
						}
					}(i)
				}
				close(gate)
				wg.Wait()
				return got
			}
			w1 := wave(wave1, "a", 0.2)
			time.Sleep(o.HoldTTL + 1500*time.Millisecond) // abandoned holds expire and get reaped
			w2 := wave(wave2, "b", 0)
			time.Sleep(1 * time.Second) // let gossip / replication settle
			tr := ContentionTrial{Mode: mode, Trial: t, Capacity: nFlights * seats, Passengers: wave1 + wave2,
				Abandoned: abandoned, AckedBookings: acked, SoldAfterWave1: w1, ResoldWave2: w2}
			for _, ps := range ledger {
				if len(ps) > 1 {
					tr.DoubleSold++
				}
			}
			if acked > tr.Capacity {
				tr.Oversold = acked - tr.Capacity
			}
			// replica comparison
			views := make([]map[string]string, 0)
			for ri, u := range cl.Groups[0] {
				m := map[string]string{}
				for _, s := range dump(u) {
					m[fmt.Sprintf("%s#%d", s.Flight, s.Seat)] = s.Status + ":" + s.Passenger
					if ri == 0 {
						if s.Status == "sold" {
							tr.FinalSold++
						} else {
							tr.FinalHeld++
						}
					}
				}
				views = append(views, m)
			}
			keys := map[string]bool{}
			for _, v := range views {
				for k := range v {
					keys[k] = true
				}
			}
			for k := range keys {
				for _, v := range views[1:] {
					if v[k] != views[0][k] {
						tr.Divergent++
						break
					}
				}
			}
			cl.Stop()
			log.Printf("contention %s trial=%d acked=%d double=%d oversold=%d wave1=%d wave2=%d finalSold=%d held=%d divergent=%d abandoned=%d",
				mode, t, acked, tr.DoubleSold, tr.Oversold, w1, w2, tr.FinalSold, tr.FinalHeld, tr.Divergent, abandoned)
			out = append(out, tr)
		}
	}
	e.save("contention", out)
}

// ======================= E4: failure injection =======================

type FailoverTrial struct {
	Trial         int          `json:"trial"`
	KillAt        float64      `json:"kill_at_s"`
	DetectedAfter float64      `json:"detected_after_ms"`
	PromotedAfter float64      `json:"promoted_after_ms"`
	ClientGapMs   float64      `json:"client_gap_ms"`
	AckedBookings int          `json:"acked_bookings"`
	Lost          int          `json:"lost_bookings"`
	DoubleSold    int          `json:"double_sold_seats"`
	DupPassengers int          `json:"duplicate_bookings"`
	GaveUp        int          `json:"gave_up"`
	GaveUpShard0  int          `json:"gave_up_shard0"`
	IdemReplays   float64      `json:"idempotent_replays"`
	Events        []SurgeEvent `json:"events_shard0"`
}

func (e Env) Failover() {
	trials := 5
	dur, killAt := 30.0, 10.0
	if e.Quick {
		trials, dur, killAt = 2, 15, 5
	}
	const shards = 4
	capBps := readCapacity(e.Results, shards, 300)
	flights := make([]string, 4000)
	for i := range flights {
		flights[i] = fmt.Sprintf("FL%05d", i)
	}
	var out []FailoverTrial
	for t := 0; t < trials; t++ {
		o := baseOpts(shards)
		o.Failover = true
		cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", fmt.Sprintf("failover-%d", t)), o)
		if err != nil {
			log.Fatal(err)
		}
		c := client.New(cl.GatewayURL, 1*time.Second, 12)
		c.BaseBackoff, c.MaxBackoff = 50*time.Millisecond, 500*time.Millisecond
		var mu sync.Mutex
		var books []client.Booking
		var ev0 []SurgeEvent
		gaveUp, gaveUp0 := 0, 0
		start := time.Now()
		var killTime time.Time
		go func() {
			time.Sleep(time.Duration(killAt * float64(time.Second)))
			killTime = time.Now()
			cl.Kill(0, 0) // crash the shard-0 leader mid-load
		}()
		var wg sync.WaitGroup
		rate := 0.5 * capBps
		acc, n := 0.0, 0
		tick := time.NewTicker(10 * time.Millisecond)
		for range tick.C {
			if time.Since(start).Seconds() >= dur {
				break
			}
			acc += rate * 0.01
			for acc >= 1 {
				acc--
				n++
				i := n
				wg.Add(1)
				go func() {
					defer wg.Done()
					f := flights[rand.IntN(len(flights))]
					t0 := time.Now()
					b, oc := c.Book(context.Background(), fmt.Sprintf("f%d", i), f, 2, false)
					t1 := time.Now()
					mu.Lock()
					defer mu.Unlock()
					s0 := gateway.ShardFor(f, shards) == 0
					if oc == client.Booked {
						books = append(books, b)
					}
					if oc == client.GaveUp {
						gaveUp++
						if s0 {
							gaveUp0++
						}
					}
					if s0 {
						ev0 = append(ev0, SurgeEvent{t0.Sub(start).Seconds(), t1.Sub(start).Seconds(), string(oc), float64(t1.Sub(t0).Microseconds()) / 1000})
					}
				}()
			}
		}
		tick.Stop()
		wg.Wait()
		time.Sleep(500 * time.Millisecond)

		tr := FailoverTrial{Trial: t, KillAt: killTime.Sub(start).Seconds(), AckedBookings: len(books), GaveUp: gaveUp, GaveUpShard0: gaveUp0, Events: ev0}
		var gevs []gateway.Event
		if resp, err := http.Get(cl.GatewayURL + "/events"); err == nil {
			_ = json.NewDecoder(resp.Body).Decode(&gevs)
			resp.Body.Close()
		}
		for _, ge := range gevs {
			ms := float64(ge.At.Sub(killTime).Microseconds()) / 1000
			if ge.Kind == "leader_suspected" && tr.DetectedAfter == 0 {
				tr.DetectedAfter = ms
			}
			if ge.Kind == "leader_promoted" && tr.PromotedAfter == 0 {
				tr.PromotedAfter = ms
			}
		}
		// client-visible gap: longest time without a successful shard-0 completion around the kill
		var dones []float64
		for _, ev := range ev0 {
			if ev.Outcome == "booked" {
				dones = append(dones, ev.Done)
			}
		}
		sort.Float64s(dones)
		ks := tr.KillAt
		for i := 1; i < len(dones); i++ {
			if dones[i] >= ks && dones[i-1] <= ks+5 {
				if g := (dones[i] - dones[i-1]) * 1000; g > tr.ClientGapMs {
					tr.ClientGapMs = g
				}
			}
		}
		// audit against the *current* leaders
		var topo []struct {
			Shard  int    `json:"shard"`
			Leader string `json:"leader"`
		}
		if resp, err := http.Get(cl.GatewayURL + "/topology"); err == nil {
			_ = json.NewDecoder(resp.Body).Decode(&topo)
			resp.Body.Close()
		}
		sold := map[string]string{}
		perPassenger := map[string]int{}
		for _, tp := range topo {
			for _, s := range dump(tp.Leader) {
				if s.Status == "sold" {
					sold[fmt.Sprintf("%s#%d", s.Flight, s.Seat)] = s.Passenger
					perPassenger[s.Passenger]++
				}
			}
			if tp.Shard == 0 {
				tr.IdemReplays = scrape(tp.Leader, "shard_idempotent_replays_total")
			}
		}
		ledger := map[string]map[string]bool{}
		for _, b := range books {
			k := fmt.Sprintf("%s#%d", b.Flight, b.Seat)
			if sold[k] != b.Passenger {
				tr.Lost++
			}
			if ledger[k] == nil {
				ledger[k] = map[string]bool{}
			}
			ledger[k][b.Passenger] = true
		}
		for _, ps := range ledger {
			if len(ps) > 1 {
				tr.DoubleSold++
			}
		}
		for _, cnt := range perPassenger {
			if cnt > 1 {
				tr.DupPassengers++
			}
		}
		cl.Stop()
		log.Printf("failover trial=%d detect=%.0fms promote=%.0fms gap=%.0fms acked=%d lost=%d double=%d dup=%d gaveUp=%d(s0=%d) replays=%.0f",
			t, tr.DetectedAfter, tr.PromotedAfter, tr.ClientGapMs, tr.AckedBookings, tr.Lost, tr.DoubleSold, tr.DupPassengers, gaveUp, gaveUp0, tr.IdemReplays)
		out = append(out, tr)
	}
	e.save("failover", out)
}

// ======================= E5: fairness of rebooking =======================

type FairnessRun struct {
	Policy       string          `json:"policy"`
	Trial        int             `json:"trial"`
	Results      []rebook.Result `json:"results"`
	SameDaySeats int             `json:"same_day_seats"`
	NotifyLagMax int             `json:"notify_lag_max"`
	NotifyDoneMs float64         `json:"notify_done_ms"`
	RebookDoneMs float64         `json:"rebook_done_ms"`
}

func (e Env) Fairness() {
	trials := 3
	if e.Quick {
		trials = 1
	}
	const cancelled, perFlight = 5, 180
	sameDay := []string{"SD-0900", "SD-1300"}
	nextDay := []string{"ND-0700", "ND-0900", "ND-1100", "ND-1300", "ND-1500", "ND-1700"}
	var out []FairnessRun
	for t := 0; t < trials; t++ {
		// identical passenger population & arrival order for both policies in a trial
		rng := rand.New(rand.NewPCG(uint64(t+1), 42))
		var pax []rebook.Passenger
		for i := 0; i < cancelled*perFlight; i++ {
			u := rng.Float64()
			pr := 2
			if u < 0.15 {
				pr = 0
			} else if u < 0.50 {
				pr = 1
			}
			pax = append(pax, rebook.Passenger{ID: fmt.Sprintf("x%d", i), Priority: pr})
		}
		perm := rng.Perm(len(pax))
		for i := range pax {
			pax[i].Arrival = perm[i]
		}
		for _, policy := range []string{"fcfs", "priority"} {
			o := baseOpts(4)
			o.Admission = true
			cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", fmt.Sprintf("fairness-%s-%d", policy, t)), o)
			if err != nil {
				log.Fatal(err)
			}
			c := client.New(cl.GatewayURL, 3*time.Second, 8)
			stream := eventlog.New()
			// notification consumer: independent group, slower per-message cost
			lagMax := 0
			notifyDone := make(chan time.Time, 1)
			go func() {
				sent := 0
				for sent < len(pax) {
					evs := stream.Poll("notify", 1, 200*time.Millisecond)
					for _, ev := range evs {
						for range ev.Payload.([]rebook.Passenger) {
							time.Sleep(2 * time.Millisecond) // render + send a templated message
							sent++
						}
						stream.Commit("notify", ev.Offset+1)
					}
					if l := stream.Lag("notify"); l > lagMax {
						lagMax = l
					}
				}
				notifyDone <- time.Now()
			}()
			t0 := time.Now()
			for f := 0; f < cancelled; f++ {
				stream.Publish(eventlog.Event{Type: "flight_cancelled", Flight: fmt.Sprintf("CX%d", f), Payload: pax[f*perFlight : (f+1)*perFlight]})
			}
			eng := &rebook.Engine{Client: c, Policy: policy, Workers: 16, SameDay: sameDay, NextDay: nextDay}
			res := eng.Run(context.Background(), stream, "rebook", cancelled)
			rebookDone := time.Since(t0)
			nd := <-notifyDone
			cl.Stop()
			r := FairnessRun{Policy: policy, Trial: t, Results: res, SameDaySeats: len(sameDay) * o.Seats, NotifyLagMax: lagMax,
				NotifyDoneMs: float64(nd.Sub(t0).Milliseconds()), RebookDoneMs: float64(rebookDone.Milliseconds())}
			for p := 0; p < 3; p++ {
				var w []float64
				sd, tot := 0, 0
				for _, x := range res {
					if x.Priority == p {
						tot++
						w = append(w, x.WaitMs)
						if x.SameDay {
							sd++
						}
					}
				}
				log.Printf("fairness %s trial=%d P%d n=%d sameDay=%.0f%% meanWait=%.0fms p95=%.0fms", policy, t, p, tot, 100*float64(sd)/float64(tot), mean(w), pct(w, 95))
			}
			out = append(out, r)
		}
	}
	e.save("fairness", out)
}
