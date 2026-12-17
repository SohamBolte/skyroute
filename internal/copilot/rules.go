package copilot

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// Conditions the copilot can report. An empty set means healthy.
const (
	Overload    = "overload"            // most shards get more than they can serve
	HotShard    = "hot_shard"           // one shard gets far more than its share and is struggling
	Failover    = "leader_failover"     // a shard leader was replaced
	StaleLeader = "stale_leader_rejoin" // the old leader came back and was fenced / caught up
	QuorumLoss  = "quorum_loss"         // a shard has no leader and cannot elect one
)

// Actions it can recommend.
const (
	ActNone        = "none"
	ActWaitingRoom = "enable_waiting_room"
	ActCapacity    = "add_capacity"
	ActSplitHot    = "split_hot_flight"
	ActReplace     = "replace_failed_replica"
	ActInspectOld  = "inspect_old_leader_host"
	ActRestore     = "restore_replicas"
)

var AllConditions = []string{Overload, HotShard, Failover, StaleLeader, QuorumLoss}
var AllActions = []string{ActNone, ActWaitingRoom, ActCapacity, ActSplitHot, ActReplace, ActInspectOld, ActRestore}

// Report is the copilot's answer for one digest.
type Report struct {
	Conditions []string `json:"conditions"`
	Shards     []int    `json:"affected_shards"`
	Severity   string   `json:"severity"` // info | warning | critical
	Summary    string   `json:"summary"`
	Actions    []string `json:"actions"`

	Source         string  `json:"source"` // llm | rules
	FallbackReason string  `json:"fallback_reason,omitempty"`
	LatencyMs      float64 `json:"latency_ms"`
	InputTokens    int     `json:"input_tokens"`
	OutputTokens   int     `json:"output_tokens"`
	CostUSD        float64 `json:"cost_usd"`
}

// ExpectedActions maps conditions to the actions an operator should take.
// The evaluation uses it to score recommendations.
func ExpectedActions(conds []string, admission bool) []string {
	set := map[string]bool{}
	for _, c := range conds {
		switch c {
		case Overload:
			if admission {
				set[ActCapacity] = true
			} else {
				set[ActWaitingRoom] = true
			}
		case HotShard:
			set[ActSplitHot] = true
		case Failover:
			set[ActReplace] = true
		case StaleLeader:
			set[ActInspectOld] = true
		case QuorumLoss:
			set[ActRestore] = true
		}
	}
	if len(set) == 0 {
		return []string{ActNone}
	}
	return keys(set)
}

// Rules is the deterministic fallback. It reads the same digest as the model.
func Rules(d Digest) Report {
	n := len(d.PerShard)
	cond := map[string]bool{}
	shards := map[int]bool{}
	if n == 0 {
		return Report{Severity: "info", Summary: "No data yet.", Actions: []string{ActNone}, Source: "rules"}
	}

	// failover history from the gateway's events
	promoted, failedLast := map[int]bool{}, map[int]bool{}
	for _, e := range d.Events {
		switch e.Kind {
		case "leader_promoted", "leader_recovered":
			if e.Kind == "leader_promoted" {
				promoted[e.Shard] = true
			}
			failedLast[e.Shard] = false
		case "failover_failed":
			failedLast[e.Shard] = true
		}
	}
	faulted := map[int]bool{}
	for _, s := range d.PerShard {
		if failedLast[s.Shard] || (s.DownNow && !promoted[s.Shard]) {
			cond[QuorumLoss], shards[s.Shard], faulted[s.Shard] = true, true, true
			continue
		}
		if promoted[s.Shard] {
			cond[Failover], shards[s.Shard], faulted[s.Shard] = true, true, true
			if s.Rejoins > 0 || s.Truncated > 0 || s.FencedAppends > 0 {
				cond[StaleLeader] = true
			}
		}
	}

	// load: how stressed is each shard, and how much of the traffic does it get?
	stress := make([]float64, n)
	for i, s := range d.PerShard {
		ok, bad := sum(s.OK), sum(s.Shed429)+sum(s.Err5xx)
		if ok+bad > 0 {
			stress[i] = bad / (ok + bad)
		}
		if sum(s.CommitTimeouts) > 0 || maxf(s.QueueMax) >= 50 {
			stress[i] = math.Max(stress[i], 0.2)
		}
	}
	stressed := 0
	for i, s := range d.PerShard {
		if !faulted[s.Shard] && stress[i] >= 0.1 {
			stressed++
		}
	}
	gp99 := 0.0
	for _, g := range d.Global {
		gp99 = math.Max(gp99, g.P99Ms)
	}
	hot := -1
	for i, s := range d.PerShard {
		if s.ReqShare >= 1.6/float64(n) && stress[i] >= 0.1 {
			if hot < 0 || s.ReqShare > d.PerShard[hot].ReqShare {
				hot = i
			}
		}
	}
	healthyOthers := n - stressed - len(faulted)
	if hot >= 0 && (stressed <= n/2 || healthyOthers > 0) {
		cond[HotShard], shards[d.PerShard[hot].Shard] = true, true
	} else if stressed > n/2 || (stressed >= 1 && gp99 >= 1000 && hot < 0) {
		cond[Overload] = true
	}

	r := Report{Conditions: keys(cond), Shards: intKeys(shards), Source: "rules"}
	r.Actions = ExpectedActions(r.Conditions, d.Admission)
	switch {
	case cond[QuorumLoss]:
		r.Severity = "critical"
	case len(cond) > 0:
		r.Severity = "warning"
	default:
		r.Severity = "info"
	}
	r.Summary = ruleSummary(d, r, stress)
	return r
}

func ruleSummary(d Digest, r Report, stress []float64) string {
	if len(r.Conditions) == 0 {
		return "All shards healthy: no failovers, and almost every request succeeded."
	}
	var parts []string
	for _, c := range r.Conditions {
		switch c {
		case QuorumLoss:
			parts = append(parts, fmt.Sprintf("shard(s) %v lost their leader and could not fence a majority, so they are refusing writes", r.Shards))
		case Failover:
			parts = append(parts, "a shard leader was replaced by a fenced follower")
		case StaleLeader:
			parts = append(parts, "the old leader came back, was fenced and rejoined as a follower")
		case HotShard:
			parts = append(parts, "one shard is getting far more than its share of traffic and is shedding or timing out")
		case Overload:
			parts = append(parts, "demand exceeds capacity on most shards")
		}
	}
	return strings.ToUpper(parts[0][:1]) + parts[0][1:] + joinRest(parts[1:]) + "."
}

func joinRest(p []string) string {
	if len(p) == 0 {
		return ""
	}
	return "; " + strings.Join(p, "; ")
}

func sum(xs []float64) float64 {
	t := 0.0
	for _, x := range xs {
		t += x
	}
	return t
}

func maxf(xs []float64) float64 {
	m := 0.0
	for _, x := range xs {
		m = math.Max(m, x)
	}
	return m
}

func keys(m map[string]bool) []string {
	out := []string{}
	for k, v := range m {
		if v {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func intKeys(m map[int]bool) []int {
	out := []int{}
	for k := range m {
		out = append(out, k)
	}
	sort.Ints(out)
	return out
}
