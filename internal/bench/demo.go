package bench

import (
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"skyreroute/internal/client"
)

// Demo starts a 4-shard cluster on the fixed ports the Prometheus config in
// deploy/observability scrapes, drives steady load, and plays a short script
// of incidents so the dashboards (and `skyreroute copilot watch`) have
// something to show. It runs until interrupted.
//
//	t=30s  surge to 1.8x capacity for 15 s
//	t=70s  shard 1 leader killed (crash failover)
//	t=100s shard 2 leader frozen for 3 s, then resumed (stale leader fenced)
//	t=130s steady load only
func (e Env) Demo() {
	const shards = 4
	capBps := readCapacity(e.Results, shards, 0)
	if capBps == 0 {
		capBps = readCapacity("results/after-fixes", shards, 300)
	}
	o := baseOpts(shards)
	o.Admission, o.Failover = os.Getenv("DEMO_NO_WAITING_ROOM") == "", true
	cl, err := StartCluster(e.Bin, filepath.Join(e.Results, "logs", "demo"), o)
	if err != nil {
		log.Fatal(err)
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-stop
		cl.Stop()
		os.Exit(0)
	}()
	fmt.Printf("gateway %s (waiting room=%v). Grafana: http://localhost:3000  Copilot: skyreroute copilot watch -gateway %s\n",
		cl.GatewayURL, o.Admission, cl.GatewayURL)

	flights := make([]string, 4000)
	for i := range flights {
		flights[i] = fmt.Sprintf("FL%05d", i)
	}
	start := time.Now()
	go func() {
		at := func(s float64) { time.Sleep(time.Until(start.Add(time.Duration(s * float64(time.Second))))) }
		at(30)
		log.Printf("demo: surge 1.8x for 15 s")
		at(70)
		log.Printf("demo: killing shard 1 leader")
		cl.Kill(1, 0)
		at(100)
		log.Printf("demo: freezing shard 2 leader for 3 s")
		cl.Pause(2, 0)
		at(103)
		cl.Resume(2, 0)
		log.Printf("demo: shard 2 old leader resumed")
	}()
	c := client.New(cl.GatewayURL, 2*time.Second, 4)
	c.BaseBackoff, c.MaxBackoff = 100*time.Millisecond, 2*time.Second
	for {
		profile := [][3]float64{{0, 30, 0.4 * capBps}, {30, 45, 1.8 * capBps}, {45, 600, 0.4 * capBps}}
		if time.Since(start) > 45*time.Second {
			profile = [][3]float64{{0, 600, 0.4 * capBps}}
		}
		loadOpen(c, func() string { return flights[rand.IntN(len(flights))] }, profile)
	}
}
