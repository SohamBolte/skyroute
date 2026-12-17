package bench

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"skyreroute/internal/client"
	"skyreroute/internal/gateway"
	"skyreroute/internal/shard"
)

// ======================= E4b: old-leader rejoin and quorum loss =======================
//
// Three scenarios on shard 0 of a 4-shard cluster under open-loop load:
//   pause_resume  SIGSTOP the leader (alive but silent, like a partition or a long
//                 GC pause), let the gateway promote a follower, then SIGCONT it.
//                 It still believes it is leader at the old epoch. We send writes
//                 straight to it, bypassing the gateway: none may be acknowledged.
//                 It must then be fenced, drop any uncommitted tail, and catch up.
//   kill_restart  SIGKILL the leader, then restart it empty; it must catch up.
//   two_down      SIGKILL the leader and one follower. With 1 of 3 replicas left the
//                 shard must refuse writes (no unsafe promotion); other shards go on.

type RejoinTrial struct {
	Scenario         string  `json:"scenario"`
	Trial            int     `json:"trial"`
	FaultAt          float64 `json:"fault_at_s"`
	RecoverAt        float64 `json:"recover_at_s,omitempty"`
	PromotedAfter    float64 `json:"promoted_after_ms"`
	FailoverRefused  int     `json:"failover_refused"`
	StaleAttempts    int     `json:"stale_leader_write_attempts"`
	StaleAcks        int     `json:"stale_leader_write_acks"`
	CatchupMs        float64 `json:"catchup_ms"`
	Truncated        float64 `json:"truncated_entries"`
	Rejoins          float64 `json:"rejoins"`
	AckedBookings    int     `json:"acked_bookings"`
	Lost             int     `json:"lost_bookings"`
	DoubleSold       int     `json:"double_sold_seats"`
	DupPassengers    int     `json:"duplicate_bookings"`
	GaveUpShard0     int     `json:"gave_up_shard0"`
	DivergentSeats   int     `json:"replica_divergent_seats"`
	AckedAfterLoss   int     `json:"shard0_acked_after_quorum_loss"`
	OtherAfterFault  int     `json:"other_shards_booked_after_fault"`
	FinalLeaderEpoch int64   `json:"final_leader_epoch"`
}

type nodeStatus struct {
	Role      string `json:"role"`
	Epoch     int64  `json:"epoch"`
	LastIndex int64  `json:"last_index"`
	LastEpoch int64  `json:"last_epoch"`
}

func status(hc *http.Client, url string) (nodeStatus, bool) {
	var st nodeStatus
	resp, err := hc.Get(url + "/status")
	if err != nil {
		return st, false
	}
	defer resp.Body.Close()
	return st, json.NewDecoder(resp.Body).Decode(&st) == nil
}

func (e Env) Rejoin() {
	trials := 3
	dur, faultAt, recoverAfter := 25.0, 8.0, 3.0
	if e.Quick {
		trials, dur, faultAt = 1, 14, 4
	}
	const shards = 4
	capBps := readCapacity(e.Results, shards, 300)
	flights := make([]string, 4000)
	for i := range flights {
		flights[i] = fmt.Sprintf("FL%05d", i)
	}
	hc := &http.Client{Timeout: 300 * time.Millisecond}
	var out []RejoinTrial
	for _, scen := range []string{"pause_resume", "kill_restart", "two_down"} {
		for t := 0; t < trials; t++ {
			o := baseOpts(shards)
			o.Failover = true
			cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", fmt.Sprintf("rejoin-%s-%d", scen, t)), o)
			if err != nil {
				log.Fatal(err)
			}
			tr := RejoinTrial{Scenario: scen, Trial: t, CatchupMs: -1}
			reps := cl.Groups[0]
			start := time.Now()
			var faultTime, recoverTime time.Time
			var faultDone, recovered atomic.Bool
			var bg sync.WaitGroup

			bg.Add(1)
			go func() { // fault injection + recovery + stale-leader probe + catch-up timer
				defer bg.Done()
				time.Sleep(time.Duration(faultAt * float64(time.Second)))
				faultTime = time.Now()
				switch scen {
				case "pause_resume":
					cl.Pause(0, 0)
				case "kill_restart":
					cl.Kill(0, 0)
				case "two_down":
					cl.Kill(0, 0)
					cl.Kill(0, 1)
				}
				faultDone.Store(true)
				if scen == "two_down" {
					return
				}
				time.Sleep(time.Duration(recoverAfter * float64(time.Second)))
				var leaderAt int64
				for _, u := range reps[1:] {
					if st, ok := status(hc, u); ok && st.Role == "leader" {
						leaderAt = st.LastIndex
					}
				}
				recoverTime = time.Now()
				if scen == "pause_resume" {
					cl.Resume(0, 0)
				} else if err := cl.Restart(0, 0); err != nil {
					log.Printf("restart failed: %v", err)
				}
				recovered.Store(true)
				if scen == "pause_resume" {
					bg.Add(1)
					go func() {
						defer bg.Done()
						tr.StaleAttempts, tr.StaleAcks = staleWrites(reps[0], flights, shards, 1500*time.Millisecond)
					}()
				}
				deadline := time.Now().Add(15 * time.Second)
				for time.Now().Before(deadline) {
					old, ok1 := status(hc, reps[0])
					var lead nodeStatus
					for _, u := range reps[1:] {
						if st, ok := status(hc, u); ok && st.Role == "leader" {
							lead = st
						}
					}
					if ok1 && old.Role == "follower" && lead.Epoch > 0 && old.Epoch == lead.Epoch && old.LastIndex >= leaderAt {
						tr.CatchupMs = float64(time.Since(recoverTime).Microseconds()) / 1000
						return
					}
					time.Sleep(20 * time.Millisecond)
				}
			}()

			c := client.New(cl.GatewayURL, 1*time.Second, 12)
			c.BaseBackoff, c.MaxBackoff = 50*time.Millisecond, 500*time.Millisecond
			var mu sync.Mutex
			var books []client.Booking
			var dones []struct {
				s0   bool
				done time.Time
			}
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
						b, oc := c.Book(context.Background(), fmt.Sprintf("f%d", i), f, 2, false)
						s0 := gateway.ShardFor(f, shards) == 0
						mu.Lock()
						defer mu.Unlock()
						if oc == client.Booked {
							books = append(books, b)
							dones = append(dones, struct {
								s0   bool
								done time.Time
							}{s0, time.Now()})
						}
						if oc == client.GaveUp && s0 {
							tr.GaveUpShard0++
						}
					}()
				}
			}
			tick.Stop()
			wg.Wait()
			bg.Wait()
			time.Sleep(500 * time.Millisecond)

			tr.FaultAt = faultTime.Sub(start).Seconds()
			if recovered.Load() {
				tr.RecoverAt = recoverTime.Sub(start).Seconds()
			}
			var gevs []gateway.Event
			if resp, err := http.Get(cl.GatewayURL + "/events"); err == nil {
				_ = json.NewDecoder(resp.Body).Decode(&gevs)
				resp.Body.Close()
			}
			for _, ge := range gevs {
				if ge.Shard != 0 {
					continue
				}
				if ge.Kind == "leader_promoted" && tr.PromotedAfter == 0 {
					tr.PromotedAfter = float64(ge.At.Sub(faultTime).Microseconds()) / 1000
				}
				if ge.Kind == "failover_failed" {
					tr.FailoverRefused++
				}
			}
			for _, d := range dones {
				if d.done.Before(faultTime.Add(200 * time.Millisecond)) {
					continue
				}
				if d.s0 {
					tr.AckedAfterLoss++
				} else {
					tr.OtherAfterFault++
				}
			}
			if scen != "two_down" {
				tr.AckedAfterLoss = 0 // only meaningful when the shard lost its quorum
			}

			// ---- audit ----
			var topo []struct {
				Shard  int    `json:"shard"`
				Leader string `json:"leader"`
				Epoch  int64  `json:"epoch"`
			}
			if resp, err := http.Get(cl.GatewayURL + "/topology"); err == nil {
				_ = json.NewDecoder(resp.Body).Decode(&topo)
				resp.Body.Close()
			}
			sold := map[string]string{}
			perPassenger := map[string]int{}
			for _, tp := range topo {
				if tp.Shard == 0 {
					if st, ok := status(hc, tp.Leader); ok {
						tr.FinalLeaderEpoch = st.Epoch
					}
				}
				for _, s := range dump(tp.Leader) {
					if s.Status == "sold" {
						sold[fmt.Sprintf("%s#%d", s.Flight, s.Seat)] = s.Passenger
						perPassenger[s.Passenger]++
					}
				}
			}
			ledger := map[string]map[string]bool{}
			tr.AckedBookings = len(books)
			for _, b := range books {
				k := fmt.Sprintf("%s#%d", b.Flight, b.Seat)
				// with two of three shard-0 replicas dead there is no leader to audit against
				if !(scen == "two_down" && gateway.ShardFor(b.Flight, shards) == 0) && sold[k] != b.Passenger {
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
			if scen != "two_down" {
				tr.Truncated = scrape(reps[0], "shard_truncated_entries_total")
				tr.Rejoins = scrape(reps[0], "shard_rejoins_total")
				tr.DivergentSeats = divergence(hc, reps)
			}
			cl.Stop()
			log.Printf("rejoin %s trial=%d promote=%.0fms refused=%d stale=%d/%d catchup=%.0fms truncated=%.0f acked=%d lost=%d double=%d dup=%d divergent=%d s0AfterLoss=%d otherAfter=%d",
				scen, t, tr.PromotedAfter, tr.FailoverRefused, tr.StaleAcks, tr.StaleAttempts, tr.CatchupMs, tr.Truncated,
				tr.AckedBookings, tr.Lost, tr.DoubleSold, tr.DupPassengers, tr.DivergentSeats, tr.AckedAfterLoss, tr.OtherAfterFault)
			out = append(out, tr)
		}
	}
	e.save("rejoin", out)
}

// staleWrites sends holds straight to a (possibly deposed) replica, bypassing
// the gateway, and counts how many it acknowledged.
func staleWrites(url string, flights []string, shards int, d time.Duration) (attempts, acks int) {
	return staleWritesTo(url, flights, shards, 0, d)
}

func staleWritesTo(url string, flights []string, shards, target int, d time.Duration) (attempts, acks int) {
	hc := &http.Client{Timeout: 2 * time.Second}
	var s0 []string
	for _, f := range flights {
		if gateway.ShardFor(f, shards) == target {
			s0 = append(s0, f)
		}
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	end := time.Now().Add(d)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; time.Now().Before(end); i++ {
				body, _ := json.Marshal(map[string]string{"flight": s0[rand.IntN(len(s0))],
					"passenger": fmt.Sprintf("stale-%d-%d", w, i), "idem_key": fmt.Sprintf("stale-%d-%d", w, i)})
				resp, err := hc.Post(url+"/hold", "application/json", bytes.NewReader(body))
				mu.Lock()
				attempts++
				mu.Unlock()
				if err != nil {
					time.Sleep(20 * time.Millisecond)
					continue
				}
				var r shard.Result
				_ = json.NewDecoder(resp.Body).Decode(&r)
				resp.Body.Close()
				if resp.StatusCode == 200 && r.OK {
					mu.Lock()
					acks++
					mu.Unlock()
				}
			}
		}(w)
	}
	wg.Wait()
	return
}

// divergence waits for the shard's replicas to agree on log length, then counts
// seats whose state differs between any two replicas.
func divergence(hc *http.Client, reps []string) int {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var li []int64
		for _, u := range reps {
			if st, ok := status(hc, u); ok {
				li = append(li, st.LastIndex)
			}
		}
		if len(li) == len(reps) && li[0] == li[1] && li[1] == li[2] {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	views := make([]map[string]string, len(reps))
	keys := map[string]bool{}
	for i, u := range reps {
		views[i] = map[string]string{}
		for _, s := range dump(u) {
			k := fmt.Sprintf("%s#%d", s.Flight, s.Seat)
			views[i][k] = s.Status + "|" + s.Passenger + "|" + s.HoldID
			keys[k] = true
		}
	}
	diff := 0
	for k := range keys {
		for i := 1; i < len(views); i++ {
			if views[i][k] != views[0][k] {
				diff++
				break
			}
		}
	}
	return diff
}
