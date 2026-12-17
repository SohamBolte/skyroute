package copilot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// SystemPrompt explains the system and fixes the output format. Everything
// the model may answer is an enum, so the answer can be checked and scored.
const SystemPrompt = `You are the on-call copilot for SkyReroute, an airline seat-booking service.

Architecture: an API gateway routes each booking (hold, then confirm) to one of N shards by flight. Each shard has 3 replicas; one leader takes writes and a write is acknowledged once a majority stores it. The gateway sends heartbeats to every leader; after 3 missed beats it fences the replicas to a higher epoch and promotes the most up-to-date follower (event "leader_promoted"). If it cannot fence a majority it refuses ("failover_failed") and the shard takes no writes until replicas return. An old leader that comes back is fenced (its appends are rejected), truncates any uncommitted tail and rejoins as a follower. An optional waiting room at the gateway caps in-flight requests per shard and answers 429 when its queue is full.

You get a JSON digest of the last window: global gateway rates, per-shard series (one value per bucket), and gateway events. Rates are per second; a booking is a hold plus a confirm, so responses_2xx_per_s is about twice the bookings. share_of_requests is the shard's fraction of all gateway responses (an even spread is 1/N). replicas_unreachable counts replicas whose metrics could not be read.

Report which of these conditions are present (zero or more):
- overload: demand exceeds capacity on most shards (high 429s with the waiting room, or timeouts / 5xx / high latency without it).
- hot_shard: one shard gets far more than its share of requests and is shedding or timing out while the others are fine.
- leader_failover: a shard leader was replaced (leader_promoted).
- stale_leader_rejoin: after a failover, the old leader came back and was fenced or rejoined (stale appends rejected, divergent entries truncated, or old_leader_rejoins > 0).
- quorum_loss: a shard has no leader and failover was refused for lack of a majority.
No condition means healthy. A shard's brief errors during its own failover are part of leader_failover, not overload or hot_shard.

Recommend actions, only from this list:
- none (healthy)
- enable_waiting_room (overload while the waiting room is off)
- add_capacity (overload while the waiting room is already on)
- split_hot_flight (hot_shard)
- replace_failed_replica (leader_failover)
- inspect_old_leader_host (stale_leader_rejoin)
- restore_replicas (quorum_loss)

Work from evidence, not guesses. First fill in "evidence" by reading the digest literally, then decide:
- promoted_shards: shards with a "leader_promoted" event. leader_failover is present only if this list is non-empty.
- refused_shards: shards whose last failover event is "failover_failed". quorum_loss is present only if this list is non-empty.
- rejoin_shards: shards with old_leader_rejoins, stale_appends_rejected or divergent_entries_truncated above 0. stale_leader_rejoin is present only if this list is non-empty.
- stressed_shards: shards where shed_429_per_s plus errors_5xx_per_s is more than a tenth of responses_2xx_per_s in some bucket, or waiting_room_depth_max is 50 or more, ignoring a shard's own failover bucket.
- busiest_shard_share: the highest share_of_requests.
hot_shard needs busiest_shard_share of at least 1.6/N and that shard stressed while most others are not. overload needs most shards stressed. If every list is empty and nothing is stressed, the system is healthy: conditions [], actions ["none"].

Reply with JSON only, no prose around it:
{"evidence": {"promoted_shards": [...], "refused_shards": [...], "rejoin_shards": [...], "stressed_shards": [...], "busiest_shard_share": 0.0}, "conditions": [...], "affected_shards": [shard numbers that are hot or had a leader problem], "severity": "info"|"warning"|"critical", "summary": "at most 3 sentences for an operator, citing the key numbers", "actions": [...]}`

// Copilot wraps a model with a timeout, a token cap, a spending cap and the
// rule-based fallback. Analyze always returns a report.
type Copilot struct {
	Model       LLM // nil: rules only
	Timeout     time.Duration
	MaxTokens   int
	BudgetUSD   float64 // stop calling the model once this much is spent
	InPerMTok   float64 // USD per million input tokens
	OutPerMTok  float64 // USD per million output tokens
	mu          sync.Mutex
	spent       float64
	Calls, Fall int
}

func (c *Copilot) Spent() float64 { c.mu.Lock(); defer c.mu.Unlock(); return c.spent }

func (c *Copilot) Analyze(ctx context.Context, d Digest) Report {
	start := time.Now()
	fallback := func(reason string, in, out int, cost float64) Report {
		r := Rules(d)
		r.FallbackReason = reason
		r.InputTokens, r.OutputTokens, r.CostUSD = in, out, cost
		r.LatencyMs = ms(time.Since(start))
		c.mu.Lock()
		c.Fall++
		c.mu.Unlock()
		return r
	}
	if c.Model == nil {
		r := Rules(d)
		r.LatencyMs = ms(time.Since(start))
		return r
	}
	c.mu.Lock()
	over := c.BudgetUSD > 0 && c.spent >= c.BudgetUSD
	c.Calls++
	c.mu.Unlock()
	if over {
		return fallback("budget exhausted", 0, 0, 0)
	}
	dj, _ := json.Marshal(d)
	cctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	text, in, out, err := c.Model.Complete(cctx, SystemPrompt, "Digest:\n"+string(dj), c.MaxTokens)
	cost := float64(in)*c.InPerMTok/1e6 + float64(out)*c.OutPerMTok/1e6
	c.mu.Lock()
	c.spent += cost
	c.mu.Unlock()
	if err != nil {
		reason := "model error: " + truncate(err.Error(), 120)
		if errors.Is(err, context.DeadlineExceeded) || cctx.Err() != nil {
			reason = "model timeout"
		}
		return fallback(reason, in, out, cost)
	}
	r, err := parseReport(text)
	if err != nil {
		return fallback("unusable answer: "+err.Error(), in, out, cost)
	}
	r.Source, r.InputTokens, r.OutputTokens, r.CostUSD = "llm", in, out, cost
	r.LatencyMs = ms(time.Since(start))
	return r
}

func parseReport(text string) (Report, error) {
	var r Report
	i, j := strings.IndexByte(text, '{'), strings.LastIndexByte(text, '}')
	if i < 0 || j < i {
		return r, errors.New("no JSON object")
	}
	if err := json.Unmarshal([]byte(text[i:j+1]), &r); err != nil {
		return r, err
	}
	okC, okA := set(AllConditions), set(AllActions)
	var conds, acts []string
	for _, c := range r.Conditions {
		c = strings.TrimSpace(strings.ToLower(c))
		if c == "healthy" || c == "none" {
			continue
		}
		if !okC[c] {
			return r, fmt.Errorf("unknown condition %q", c)
		}
		conds = append(conds, c)
	}
	for _, a := range r.Actions {
		a = strings.TrimSpace(strings.ToLower(a))
		if !okA[a] {
			return r, fmt.Errorf("unknown action %q", a)
		}
		acts = append(acts, a)
	}
	if len(acts) == 0 {
		acts = []string{ActNone}
	}
	r.Conditions, r.Actions = dedupe(conds), dedupe(acts)
	if r.Summary == "" {
		return r, errors.New("empty summary")
	}
	return r, nil
}

func set(xs []string) map[string]bool {
	m := map[string]bool{}
	for _, x := range xs {
		m[x] = true
	}
	return m
}

func dedupe(xs []string) []string {
	m := map[string]bool{}
	for _, x := range xs {
		m[x] = true
	}
	return keys(m)
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
