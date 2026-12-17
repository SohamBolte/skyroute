package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"path/filepath"
	"sync"
	"time"

	"skyreroute/internal/client"
	"skyreroute/internal/gateway"
)

// ======================= E7: combined worst case (hub meltdown) =======================
//
// Everything that hurt on its own in E1–E4 happens at once, on a 4-shard cluster:
//   hot spot   60% of passengers want one of 40 flights that all live on shard 0
//   surge      open-loop arrivals step from 0.25x to 2x the measured 4-shard capacity
//              (shard 0 alone sees ~5.6x its own capacity), then drop back
//   failure    mid-surge the shard-0 leader is frozen (SIGSTOP) long enough for the
//              gateway to promote a follower, then resumed: it comes back still
//              believing it is leader at the old epoch, and we write to it directly
//   abandon    15% of passengers walk away after taking a hold, so the surge leaves
//              orphaned holds whose TTLs all run out together after the surge
//   priority   15% P0, 35% P1, 50% P2 passengers share the same queue
// The same scenario runs without and with the waiting room. Afterwards we audit
// every acknowledged booking against the current leaders and compare replicas.

type WorstSecond struct {
	T            int `json:"t"`
	ArrHot       int `json:"arrivals_hot"`
	ArrOther     int `json:"arrivals_other"`
	WantHot      int `json:"want_hot"` // arrivals that meant to book (no abandoners)
	WantOther    int `json:"want_other"`
	BookedHot    int `json:"booked_hot"`    // by arrival second
	BookedOther  int `json:"booked_other"`  // by arrival second
	DoneHot      int `json:"goodput_hot"`   // bookings completed in this second
	DoneOther    int `json:"goodput_other"` // bookings completed in this second
	HoldsExpired int `json:"holds_expired_hot"`
}

type WorstPrio struct {
	Priority int     `json:"priority"`
	Arrivals int     `json:"arrivals"` // passengers who meant to book (abandoners excluded)
	Booked   int     `json:"booked"`
	Success  float64 `json:"success_pct"`
	P50      float64 `json:"p50_ms"`
	P99      float64 `json:"p99_ms"`
	// the same, for passengers who arrived during the surge
	SurgeArrivals int     `json:"surge_arrivals"`
	SurgeBooked   int     `json:"surge_booked"`
	SurgeSuccess  float64 `json:"surge_success_pct"`
}

type WorstRun struct {
	Admission bool         `json:"admission"`
	Trial     int          `json:"trial"`
	Capacity  float64      `json:"capacity_bps"`
	Profile   [][3]float64 `json:"profile"`
	HotFrac   float64      `json:"hot_fraction"`
	HoldTTL   float64      `json:"hold_ttl_s"`
	FaultAt   float64      `json:"fault_at_s"`
	ResumeAt  float64      `json:"resume_at_s"`

	Arrivals  int `json:"arrivals"`
	Booked    int `json:"booked"`
	Abandoned int `json:"abandoned"`
	GaveUp    int `json:"gave_up"`
	SoldOut   int `json:"sold_out"`

	HotSurgeBooked    int     `json:"hot_surge_booked"`
	OtherSurgeSuccess float64 `json:"other_shards_surge_success_pct"`
	HotRecoveryS      float64 `json:"hot_recovery_s_after_surge"` // -1: never recovered
	OtherRecoveryS    float64 `json:"other_recovery_s_after_surge"`

	PromotedAfter   float64 `json:"promoted_after_ms"`
	FailoverRefused int     `json:"failover_refused"`
	StaleAttempts   int     `json:"stale_leader_write_attempts"`
	StaleAcks       int     `json:"stale_leader_write_acks"`
	CatchupMs       float64 `json:"catchup_ms"`
	Truncated       float64 `json:"truncated_entries"`

	Lost           int `json:"lost_bookings"`
	DoubleSold     int `json:"double_sold_seats"`
	DupPassengers  int `json:"duplicate_bookings"`
	DivergentSeats int `json:"replica_divergent_seats_shard0"`

	Wasted          float64 `json:"wasted_work"`
	Rejected        float64 `json:"rejected_429"`
	Timeouts        int64   `json:"client_timeouts"`
	Retries         int64   `json:"client_retries"`
	HoldsExpired    float64 `json:"holds_expired"`
	ReaperWrites    float64 `json:"reaper_writes"`
	DeadlineDropped float64 `json:"deadline_dropped"`
	Stepdowns       float64 `json:"leader_stepdowns"`
	Resumes         float64 `json:"leader_resumes"`

	Prio    []WorstPrio   `json:"by_priority"`
	Seconds []WorstSecond `json:"seconds"`
}

func (e Env) WorstCase() {
	const shards, nHot, hotFrac, abandonFrac = 4, 40, 0.6, 0.15
	trials := 2
	dur, ttl := 60.0, 30*time.Second
	capBps := readCapacity(e.Results, shards, 300)
	profile := [][3]float64{{0, 10, 0.25 * capBps}, {10, 25, 2 * capBps}, {25, dur, 0.25 * capBps}}
	faultAt, frozen := 15.0, 3.0
	if e.Quick {
		trials, dur, ttl = 1, 30, 10*time.Second
		profile = [][3]float64{{0, 5, 0.25 * capBps}, {5, 12, 2 * capBps}, {12, dur, 0.25 * capBps}}
		faultAt = 7
	}
	surgeStart, surgeEnd := profile[1][0], profile[1][1]

	flights := make([]string, 4000)
	for i := range flights {
		flights[i] = fmt.Sprintf("FL%05d", i)
	}
	var hot []string
	for _, f := range flights {
		if gateway.ShardFor(f, shards) == 0 && len(hot) < nHot {
			hot = append(hot, f)
		}
	}
	hc := &http.Client{Timeout: 300 * time.Millisecond}

	var out []WorstRun
	for _, adm := range []bool{false, true} {
		for t := 0; t < trials; t++ {
			o := baseOpts(shards)
			o.Admission, o.Failover, o.HoldTTL = adm, true, ttl
			cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", fmt.Sprintf("worstcase-adm-%v-%d", adm, t)), o)
			if err != nil {
				log.Fatal(err)
			}
			r := WorstRun{Admission: adm, Trial: t, Capacity: capBps, Profile: profile, HotFrac: hotFrac,
				HoldTTL: ttl.Seconds(), CatchupMs: -1, HotRecoveryS: -1, OtherRecoveryS: -1}
			reps := cl.Groups[0]
			start := time.Now()
			var faultTime, resumeTime time.Time
			var bg sync.WaitGroup

			// expired-hold sampler for shard 0 (sum over replicas: only the leader reaps)
			var expMu sync.Mutex
			var expSamples []float64
			stopSampling := make(chan struct{})
			bg.Add(1)
			go func() {
				defer bg.Done()
				for {
					select {
					case <-stopSampling:
						return
					case <-time.After(time.Second):
					}
					v := 0.0
					for _, u := range reps {
						sumOK(&v, scrape(u, "shard_holds_expired_total"))
					}
					expMu.Lock()
					expSamples = append(expSamples, v)
					expMu.Unlock()
				}
			}()

			// fault: freeze the hot shard's leader mid-surge, then resume it
			bg.Add(1)
			go func() {
				defer bg.Done()
				time.Sleep(time.Duration(faultAt * float64(time.Second)))
				faultTime = time.Now()
				cl.Pause(0, 0)
				time.Sleep(time.Duration(frozen * float64(time.Second)))
				var leaderAt int64
				for _, u := range reps[1:] {
					if st, ok := status(hc, u); ok && st.Role == "leader" {
						leaderAt = st.LastIndex
					}
				}
				resumeTime = time.Now()
				cl.Resume(0, 0)
				bg.Add(1)
				go func() {
					defer bg.Done()
					r.StaleAttempts, r.StaleAcks = staleWrites(reps[0], flights, shards, 1500*time.Millisecond)
				}()
				deadline := time.Now().Add(20 * time.Second)
				for time.Now().Before(deadline) {
					old, ok := status(hc, reps[0])
					var lead nodeStatus
					for _, u := range reps[1:] {
						if st, ok := status(hc, u); ok && st.Role == "leader" {
							lead = st
						}
					}
					if ok && old.Role == "follower" && lead.Epoch > 0 && old.Epoch == lead.Epoch && old.LastIndex >= leaderAt {
						r.CatchupMs = float64(time.Since(resumeTime).Microseconds()) / 1000
						return
					}
					time.Sleep(20 * time.Millisecond)
				}
			}()

			// open-loop load
			c := client.New(cl.GatewayURL, 2*time.Second, 4)
			c.BaseBackoff, c.MaxBackoff = 100*time.Millisecond, 2*time.Second
			type ev struct {
				arrive, done float64
				hot, ab      bool
				prio         int
				oc           client.Outcome
				lat          float64
			}
			var mu sync.Mutex
			var evs []ev
			var books []client.Booking
			var wg sync.WaitGroup
			acc, n := 0.0, 0
			tick := time.NewTicker(10 * time.Millisecond)
			for range tick.C {
				el := time.Since(start).Seconds()
				if el >= dur {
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
						isHot := rand.Float64() < hotFrac
						f := flights[rand.IntN(len(flights))]
						if isHot {
							f = hot[rand.IntN(len(hot))]
						}
						prio := 2
						if u := rand.Float64(); u < 0.15 {
							prio = 0
						} else if u < 0.50 {
							prio = 1
						}
						ab := rand.Float64() < abandonFrac
						t0 := time.Now()
						b, oc := c.Book(context.Background(), fmt.Sprintf("w%d", i), f, prio, ab)
						t1 := time.Now()
						mu.Lock()
						defer mu.Unlock()
						evs = append(evs, ev{t0.Sub(start).Seconds(), t1.Sub(start).Seconds(), gateway.ShardFor(f, shards) == 0, ab, prio, oc,
							float64(t1.Sub(t0).Microseconds()) / 1000})
						if oc == client.Booked {
							books = append(books, b)
						}
					}()
				}
			}
			tick.Stop()
			wg.Wait()
			close(stopSampling)
			bg.Wait()
			time.Sleep(500 * time.Millisecond)
			r.FaultAt = faultTime.Sub(start).Seconds()
			r.ResumeAt = resumeTime.Sub(start).Seconds()

			// ---- per-second series, priorities, recovery ----
			nsec := int(math.Ceil(dur))
			secs := make([]WorstSecond, nsec)
			for s := range secs {
				secs[s].T = s
			}
			inSurge := func(a float64) bool { return a >= surgeStart && a < surgeEnd }
			prio := make([]WorstPrio, 3)
			plat := make([][]float64, 3)
			otherSurge, otherSurgeOK := 0, 0
			for _, x := range evs {
				r.Arrivals++
				switch x.oc {
				case client.Booked:
					r.Booked++
				case client.Abandoned:
					r.Abandoned++
				case client.GaveUp:
					r.GaveUp++
				case client.SoldOut:
					r.SoldOut++
				}
				s := int(x.arrive)
				if s < nsec {
					if x.hot {
						secs[s].ArrHot++
					} else {
						secs[s].ArrOther++
					}
				}
				if s < nsec && !x.ab {
					if x.hot {
						secs[s].WantHot++
					} else {
						secs[s].WantOther++
					}
				}
				if x.oc == client.Booked {
					if s < nsec {
						if x.hot {
							secs[s].BookedHot++
						} else {
							secs[s].BookedOther++
						}
					}
					if d := int(x.done); d < nsec {
						if x.hot {
							secs[d].DoneHot++
						} else {
							secs[d].DoneOther++
						}
					}
					if x.hot && inSurge(x.arrive) {
						r.HotSurgeBooked++
					}
				}
				if x.ab {
					continue
				}
				p := &prio[x.prio]
				p.Priority = x.prio
				p.Arrivals++
				if inSurge(x.arrive) {
					p.SurgeArrivals++
					if !x.hot {
						otherSurge++
					}
				}
				if x.oc == client.Booked {
					p.Booked++
					plat[x.prio] = append(plat[x.prio], x.lat)
					if inSurge(x.arrive) {
						p.SurgeBooked++
						if !x.hot {
							otherSurgeOK++
						}
					}
				}
			}
			for i := range prio {
				prio[i].Priority = i
				if prio[i].Arrivals > 0 {
					prio[i].Success = 100 * float64(prio[i].Booked) / float64(prio[i].Arrivals)
				}
				if prio[i].SurgeArrivals > 0 {
					prio[i].SurgeSuccess = 100 * float64(prio[i].SurgeBooked) / float64(prio[i].SurgeArrivals)
				}
				prio[i].P50, prio[i].P99 = nan0(pct(plat[i], 50)), nan0(pct(plat[i], 99))
			}
			r.Prio = prio
			if otherSurge > 0 {
				r.OtherSurgeSuccess = 100 * float64(otherSurgeOK) / float64(otherSurge)
			}
			expMu.Lock()
			// sample k is taken about k+1 s into the run
			for k := 1; k < len(expSamples) && k < nsec; k++ {
				secs[k].HoldsExpired = int(expSamples[k] - expSamples[k-1])
			}
			expMu.Unlock()
			r.Seconds = secs
			// recovery: first second after the surge from which every later second
			// (until 3 s before the end) books >= 90% of the passengers arriving in it
			// who meant to book
			recovery := func(arr, ok func(WorstSecond) int) float64 {
				const bar = 0.9
				for s := int(surgeEnd); s < nsec-3; s++ {
					good := true
					for k := s; k < nsec-3; k++ {
						if a := arr(secs[k]); a > 0 && float64(ok(secs[k])) < bar*float64(a) {
							good = false
							break
						}
					}
					if good {
						return float64(s) - surgeEnd
					}
				}
				return -1
			}
			r.HotRecoveryS = recovery(func(s WorstSecond) int { return s.WantHot }, func(s WorstSecond) int { return s.BookedHot })
			r.OtherRecoveryS = recovery(func(s WorstSecond) int { return s.WantOther }, func(s WorstSecond) int { return s.BookedOther })

			// ---- failover events ----
			var gevs []gateway.Event
			if resp, err := http.Get(cl.GatewayURL + "/events"); err == nil {
				_ = json.NewDecoder(resp.Body).Decode(&gevs)
				resp.Body.Close()
			}
			for _, ge := range gevs {
				if ge.Shard != 0 || ge.At.Before(faultTime) {
					continue
				}
				if ge.Kind == "leader_promoted" && r.PromotedAfter == 0 {
					r.PromotedAfter = float64(ge.At.Sub(faultTime).Microseconds()) / 1000
				}
				if ge.Kind == "failover_failed" {
					r.FailoverRefused++
				}
			}

			// ---- metrics ----
			r.Wasted = nan0(scrape(cl.GatewayURL, "gateway_wasted_work_total"))
			r.Rejected = nan0(scrape(cl.GatewayURL, `gateway_requests_total{route="hold",code="429"}`)) +
				nan0(scrape(cl.GatewayURL, `gateway_requests_total{route="confirm",code="429"}`))
			sumOK(&r.DeadlineDropped, scrape(cl.GatewayURL, "gateway_deadline_dropped_total"))
			r.Timeouts, r.Retries = c.Stats.Timeouts.Load(), c.Stats.Retries.Load()
			for _, g := range cl.Groups {
				for _, u := range g {
					sumOK(&r.HoldsExpired, scrape(u, "shard_holds_expired_total"))
					sumOK(&r.ReaperWrites, scrape(u, "shard_reaper_writes_total"))
					sumOK(&r.DeadlineDropped, scrape(u, "shard_deadline_dropped_total"))
					sumOK(&r.Stepdowns, scrape(u, "shard_stepdowns_total"))
					sumOK(&r.Resumes, scrape(u, "shard_resumes_total"))
				}
			}
			r.Truncated = nan0(scrape(reps[0], "shard_truncated_entries_total"))

			// ---- audit ----
			r.Lost, r.DoubleSold, r.DupPassengers = auditBookings(cl.GatewayURL, books)
			r.DivergentSeats = divergence(hc, reps)
			cl.Stop()

			log.Printf("worstcase admission=%v trial=%d arrivals=%d booked=%d hotSurgeBooked=%d otherSurge=%.0f%% recovery hot=%.0fs other=%.0fs promote=%.0fms stale=%d/%d catchup=%.0fms lost=%d double=%d dup=%d divergent=%d expired=%.0f wasted=%.0f 429=%.0f timeouts=%d stepdowns=%.0f P0=%.0f%% P1=%.0f%% P2=%.0f%% (surge P0=%.0f%% P2=%.0f%%)",
				adm, t, r.Arrivals, r.Booked, r.HotSurgeBooked, r.OtherSurgeSuccess, r.HotRecoveryS, r.OtherRecoveryS, r.PromotedAfter,
				r.StaleAcks, r.StaleAttempts, r.CatchupMs, r.Lost, r.DoubleSold, r.DupPassengers, r.DivergentSeats, r.HoldsExpired,
				r.Wasted, r.Rejected, r.Timeouts, r.Stepdowns, prio[0].Success, prio[1].Success, prio[2].Success, prio[0].SurgeSuccess, prio[2].SurgeSuccess)
			out = append(out, r)
		}
	}
	e.save("worstcase", out)
}

// auditBookings checks every acknowledged booking against the current leaders:
// lost = acked but not sold to that passenger; double = a seat acked to two
// passengers; dup = a passenger holding more than one sold seat.
func auditBookings(gatewayURL string, books []client.Booking) (lost, double, dup int) {
	var topo []struct {
		Shard  int    `json:"shard"`
		Leader string `json:"leader"`
	}
	if resp, err := http.Get(gatewayURL + "/topology"); err == nil {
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
	}
	ledger := map[string]map[string]bool{}
	for _, b := range books {
		k := fmt.Sprintf("%s#%d", b.Flight, b.Seat)
		if sold[k] != b.Passenger {
			lost++
		}
		if ledger[k] == nil {
			ledger[k] = map[string]bool{}
		}
		ledger[k][b.Passenger] = true
	}
	for _, ps := range ledger {
		if len(ps) > 1 {
			double++
		}
	}
	for _, cnt := range perPassenger {
		if cnt > 1 {
			dup++
		}
	}
	return
}
