// skyreroute: one binary, three roles.
//
//	skyreroute shard   -id s0r0 -shard 0 -addr :7200 -peers http://...,http://... -leader
//	skyreroute gateway -addr :7100 -groups "u1,u2,u3;u4,u5,u6" -admission -failover
//	skyreroute bench   scaling|surge|contention|failover|rejoin|fairness|worstcase|all [-quick] [-shard-hosts ip,ip,... -gateway-host ip]
//	skyreroute bench   incidents|copilot-overhead   (E6: stage labelled incidents / measure copilot load)
//	skyreroute bench   demo   (cluster on fixed ports + scripted incidents, for Grafana and the copilot)
//	skyreroute agent   -addr 0.0.0.0:7000   (process control for multi-machine runs)
//	skyreroute copilot watch -gateway http://127.0.0.1:7100 [-backend rules|bedrock|anthropic -model ...]
//	skyreroute copilot eval  -incidents results/copilot/incidents.json -backend bedrock -model ... -out ...
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"skyreroute/internal/bench"
	"skyreroute/internal/copilot"
	"skyreroute/internal/gateway"
	"skyreroute/internal/shard"
)

func split(s, sep string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, sep)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: skyreroute shard|gateway|bench|agent|copilot ...")
		os.Exit(2)
	}
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	switch os.Args[1] {
	case "shard":
		fs := flag.NewFlagSet("shard", flag.ExitOnError)
		id := fs.String("id", "s0r0", "replica id")
		sid := fs.Int("shard", 0, "shard number")
		addr := fs.String("addr", "127.0.0.1:7200", "listen address")
		peers := fs.String("peers", "", "comma-separated peer base URLs")
		leader := fs.Bool("leader", false, "start as leader")
		mode := fs.String("mode", "safe", "safe|naive")
		seats := fs.Int("seats", 180, "seats per flight")
		commit := fs.Duration("commit", 5*time.Millisecond, "simulated durable-write latency")
		ttl := fs.Duration("ttl", 30*time.Second, "seat hold TTL")
		fs.Parse(os.Args[2:])
		n := shard.New(shard.Config{ID: *id, ShardID: *sid, Addr: *addr, Peers: split(*peers, ","), Leader: *leader,
			Mode: *mode, Seats: *seats, CommitDelay: *commit, HoldTTL: *ttl})
		log.Fatal(n.Run())
	case "gateway":
		fs := flag.NewFlagSet("gateway", flag.ExitOnError)
		addr := fs.String("addr", "127.0.0.1:7100", "listen address")
		groups := fs.String("groups", "", "shard groups: replicas comma-separated, groups semicolon-separated")
		mode := fs.String("mode", "safe", "safe|naive")
		adm := fs.Bool("admission", false, "enable waiting room")
		mi := fs.Int("max-inflight", 4, "per-shard in-flight limit")
		mq := fs.Int("max-queue", 100, "per-shard waiting-room size")
		mw := fs.Duration("max-wait", 750*time.Millisecond, "max time in waiting room")
		fo := fs.Bool("failover", false, "enable leader failure detection + promotion")
		hb := fs.Int("heartbeat-ms", 100, "heartbeat interval")
		ml := fs.Int("miss-limit", 3, "missed heartbeats before failover")
		fs.Parse(os.Args[2:])
		var gs [][]string
		for _, g := range split(*groups, ";") {
			gs = append(gs, split(g, ","))
		}
		gw := gateway.New(gateway.Config{Addr: *addr, Groups: gs, Mode: *mode, Admission: *adm, MaxInflight: *mi,
			MaxQueue: *mq, MaxWait: *mw, Failover: *fo, HeartbeatMs: *hb, MissLimit: *ml})
		log.Fatal(gw.Run())
	case "agent":
		fs := flag.NewFlagSet("agent", flag.ExitOnError)
		addr := fs.String("addr", "0.0.0.0:7000", "listen address")
		fs.Parse(os.Args[2:])
		self, _ := os.Executable()
		log.Fatal(bench.RunAgent(*addr, self))
	case "bench":
		fs := flag.NewFlagSet("bench", flag.ExitOnError)
		quick := fs.Bool("quick", false, "short runs for smoke testing")
		results := fs.String("results", "results", "output directory")
		shardHosts := fs.String("shard-hosts", "", "run replicas on these agent hosts (comma-separated; a multiple of 3, host i in zone i%3)")
		gwHost := fs.String("gateway-host", "", "agent host for the gateway (with -shard-hosts)")
		if len(os.Args) < 3 {
			log.Fatal("bench needs an experiment name")
		}
		exp := os.Args[2]
		fs.Parse(os.Args[3:])
		if *shardHosts != "" {
			bench.Hosts = &bench.HostPlan{ShardHosts: split(*shardHosts, ","), GatewayHost: *gwHost}
		}
		self, _ := os.Executable()
		self, _ = filepath.Abs(self)
		env := bench.Env{Bin: self, Results: *results, Quick: *quick}
		run := map[string]func(){"scaling": env.Scaling, "surge": env.Surge, "contention": env.Contention,
			"failover": env.Failover, "rejoin": env.Rejoin, "fairness": env.Fairness, "worstcase": env.WorstCase,
			"incidents": env.Incidents, "copilot-overhead": env.CopilotOverhead, "demo": env.Demo}
		if exp == "all" {
			for _, k := range []string{"scaling", "surge", "contention", "failover", "rejoin", "fairness", "worstcase"} {
				run[k]()
			}
			return
		}
		f, ok := run[exp]
		if !ok {
			log.Fatalf("unknown experiment %q", exp)
		}
		f()
	case "copilot":
		runCopilot(os.Args[2:])
	default:
		log.Fatalf("unknown command %q", os.Args[1])
	}
}

func runCopilot(args []string) {
	if len(args) < 1 {
		log.Fatal("copilot needs watch or eval")
	}
	fs := flag.NewFlagSet("copilot", flag.ExitOnError)
	backend := fs.String("backend", "rules", "rules | bedrock | anthropic | openai (any /v1/chat/completions server) | broken (simulated outage)")
	baseURL := fs.String("base-url", "http://127.0.0.1:8080", "server for -backend openai")
	model := fs.String("model", "", "model id (Bedrock model or inference-profile id, or Anthropic model)")
	region := fs.String("region", "us-west-2", "Bedrock region")
	timeout := fs.Duration("timeout", 10*time.Second, "give up on the model after this long and use the rules")
	maxTok := fs.Int("max-tokens", 400, "output token cap per call")
	budget := fs.Float64("budget", 1.0, "stop calling the model after spending this many USD")
	inPrice := fs.Float64("in-price", 0.80, "USD per million input tokens")
	outPrice := fs.Float64("out-price", 4.00, "USD per million output tokens")
	gw := fs.String("gateway", "http://127.0.0.1:7100", "gateway URL (watch)")
	every := fs.Duration("every", 5*time.Second, "analysis interval (watch)")
	window := fs.Duration("window", 30*time.Second, "digest window (watch)")
	incPath := fs.String("incidents", "results/copilot/incidents.json", "labelled incidents (eval)")
	out := fs.String("out", "", "write the evaluation JSON here (eval)")
	fs.Parse(args[1:])

	cp := &copilot.Copilot{Timeout: *timeout, MaxTokens: *maxTok, BudgetUSD: *budget, InPerMTok: *inPrice, OutPerMTok: *outPrice}
	switch *backend {
	case "rules":
	case "bedrock":
		cp.Model = &copilot.Bedrock{Region: *region, Model: *model}
	case "anthropic":
		cp.Model = &copilot.Anthropic{Model: *model}
	case "openai":
		cp.Model = &copilot.OpenAICompat{BaseURL: *baseURL, Model: *model}
	case "broken":
		cp.Model = copilot.Broken{Delay: time.Hour}
	default:
		log.Fatalf("unknown backend %q", *backend)
	}
	ctx := context.Background()
	switch args[0] {
	case "watch":
		col := copilot.NewCollector(*gw, time.Second, int(window.Seconds())+10)
		go col.Run(ctx)
		for range time.Tick(*every) {
			r := cp.Analyze(ctx, col.Digest(*window, 5*time.Second))
			b, _ := json.Marshal(r)
			fmt.Println(string(b))
		}
	case "eval":
		incs, err := copilot.LoadIncidents(*incPath)
		if err != nil {
			log.Fatal(err)
		}
		name := *backend
		if *model != "" {
			name += ":" + *model
		}
		res := copilot.Eval(ctx, cp, name, incs)
		for _, g := range res.Graded {
			log.Printf("%-30s truth=%v %v | got=%v %v actions=%v src=%s %.0fms %s", g.ID, g.Truth, g.TruthShards,
				g.Report.Conditions, g.Report.Shards, g.Report.Actions, g.Report.Source, g.Report.LatencyMs, g.Report.FallbackReason)
		}
		log.Printf("%s: exact %.0f%%, shards %.0f%%, actions %.0f%%, fallback %.0f%%, p50 %.0fms p95 %.0fms, %.0f in / %.0f out tokens, $%.5f per incident ($%.4f total)",
			name, res.ExactPct, res.ShardsPct, res.ActionsPct, res.FallbackPct, res.P50Ms, res.P95Ms, res.MeanInTok, res.MeanOutTok, res.CostPerInc, res.TotalCost)
		if *out != "" {
			b, _ := json.MarshalIndent(res, "", "  ")
			if err := os.WriteFile(*out, b, 0o644); err != nil {
				log.Fatal(err)
			}
			log.Printf("wrote %s", *out)
		}
	default:
		log.Fatalf("unknown copilot command %q", args[0])
	}
}
