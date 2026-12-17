package copilot

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"sort"
)

// Labelled is one staged incident (written by `bench incidents`).
type Labelled struct {
	ID         string   `json:"id"`
	Scenario   string   `json:"scenario"`
	Admission  bool     `json:"admission"`
	Conditions []string `json:"conditions"`
	Shards     []int    `json:"affected_shards"`
	Actions    []string `json:"expected_actions"`
	Digest     Digest   `json:"digest"`
}

type Graded struct {
	ID          string   `json:"id"`
	Scenario    string   `json:"scenario"`
	Truth       []string `json:"truth"`
	TruthShards []int    `json:"truth_shards"`
	Report      Report   `json:"report"`
	ExactConds  bool     `json:"exact_conditions"`
	ShardsOK    bool     `json:"shards_ok"`
	ActionsOK   bool     `json:"actions_ok"` // every expected action recommended, nothing contradictory
}

type CondScore struct {
	Condition string  `json:"condition"`
	TP        int     `json:"tp"`
	FP        int     `json:"fp"`
	FN        int     `json:"fn"`
	Precision float64 `json:"precision"`
	Recall    float64 `json:"recall"`
}

type EvalResult struct {
	Backend      string      `json:"backend"`
	Incidents    int         `json:"incidents"`
	ExactPct     float64     `json:"exact_conditions_pct"`
	ShardsPct    float64     `json:"affected_shards_pct"`
	ActionsPct   float64     `json:"actions_pct"`
	FallbackPct  float64     `json:"fallback_pct"`
	ModelExact   float64     `json:"model_answered_exact_pct"` // accuracy on the answers the model itself gave
	ModelActions float64     `json:"model_answered_actions_pct"`
	P50Ms        float64     `json:"latency_p50_ms"`
	P95Ms        float64     `json:"latency_p95_ms"`
	MaxMs        float64     `json:"latency_max_ms"`
	MeanInTok    float64     `json:"mean_input_tokens"`
	MeanOutTok   float64     `json:"mean_output_tokens"`
	CostPerInc   float64     `json:"cost_per_incident_usd"`
	TotalCost    float64     `json:"total_cost_usd"`
	PerCondition []CondScore `json:"per_condition"`
	Graded       []Graded    `json:"graded"`
}

func LoadIncidents(path string) ([]Labelled, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []Labelled
	return out, json.Unmarshal(b, &out)
}

// Eval runs every incident through cp and scores the reports.
func Eval(ctx context.Context, cp *Copilot, backend string, incs []Labelled) EvalResult {
	res := EvalResult{Backend: backend, Incidents: len(incs)}
	cs := map[string]*CondScore{}
	for _, c := range AllConditions {
		cs[c] = &CondScore{Condition: c}
	}
	var lat []float64
	in, out, cost := 0.0, 0.0, 0.0
	exact, shardsOK, actsOK, fell := 0, 0, 0, 0
	mN, mExact, mActs := 0, 0, 0
	for _, inc := range incs {
		r := cp.Analyze(ctx, inc.Digest)
		g := Graded{ID: inc.ID, Scenario: inc.Scenario, Truth: inc.Conditions, TruthShards: inc.Shards, Report: r}
		truth, got := set(inc.Conditions), set(r.Conditions)
		g.ExactConds = len(truth) == len(got)
		for c := range truth {
			if !got[c] {
				g.ExactConds = false
			}
		}
		for _, c := range AllConditions {
			switch {
			case truth[c] && got[c]:
				cs[c].TP++
			case got[c]:
				cs[c].FP++
			case truth[c]:
				cs[c].FN++
			}
		}
		g.ShardsOK = sameInts(inc.Shards, r.Shards)
		exp, rec := set(inc.Actions), set(r.Actions)
		g.ActionsOK = true
		for a := range exp {
			if !rec[a] {
				g.ActionsOK = false
			}
		}
		if rec[ActNone] && !exp[ActNone] || (exp[ActNone] && len(rec) > 1) {
			g.ActionsOK = false
		}
		if rec[ActWaitingRoom] && inc.Admission || rec[ActCapacity] && !inc.Admission && !exp[ActCapacity] {
			g.ActionsOK = false // contradicts the current configuration
		}
		if g.ExactConds {
			exact++
		}
		if g.ShardsOK {
			shardsOK++
		}
		if g.ActionsOK {
			actsOK++
		}
		if r.Source != "llm" && backend != "rules" {
			fell++
		}
		if r.Source == "llm" {
			mN++
			if g.ExactConds {
				mExact++
			}
			if g.ActionsOK {
				mActs++
			}
		}
		lat = append(lat, r.LatencyMs)
		in += float64(r.InputTokens)
		out += float64(r.OutputTokens)
		cost += r.CostUSD
		res.Graded = append(res.Graded, g)
	}
	n := float64(len(incs))
	if n == 0 {
		return res
	}
	res.ExactPct, res.ShardsPct, res.ActionsPct = 100*float64(exact)/n, 100*float64(shardsOK)/n, 100*float64(actsOK)/n
	res.FallbackPct = 100 * float64(fell) / n
	if mN > 0 {
		res.ModelExact, res.ModelActions = 100*float64(mExact)/float64(mN), 100*float64(mActs)/float64(mN)
	}
	sort.Float64s(lat)
	res.P50Ms, res.P95Ms, res.MaxMs = q(lat, 0.5), q(lat, 0.95), lat[len(lat)-1]
	res.MeanInTok, res.MeanOutTok, res.CostPerInc, res.TotalCost = in/n, out/n, cost/n, cost
	for _, c := range AllConditions {
		s := cs[c]
		s.Precision, s.Recall = ratio(s.TP, s.TP+s.FP), ratio(s.TP, s.TP+s.FN)
		res.PerCondition = append(res.PerCondition, *s)
	}
	return res
}

func sameInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	x, y := append([]int{}, a...), append([]int{}, b...)
	sort.Ints(x)
	sort.Ints(y)
	for i := range x {
		if x[i] != y[i] {
			return false
		}
	}
	return true
}

func ratio(a, b int) float64 {
	if b == 0 {
		return -1 // undefined (no positives)
	}
	return math.Round(1000*float64(a)/float64(b)) / 1000
}

func q(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(sorted)))) - 1
	if i < 0 {
		i = 0
	}
	return sorted[i]
}
