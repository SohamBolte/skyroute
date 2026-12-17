// Package copilot is the Disruption Copilot: a read-only process that watches
// the gateway and shard metrics, turns the last few seconds into a compact
// incident digest, and asks an LLM (or, as a fallback, a set of rules) what is
// going on and what operators should do.
//
// It never sits in the booking path. It only issues GETs against /metrics,
// /events and /topology, so a slow or failing model cannot delay a booking.
package copilot

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Topo is one entry of the gateway's /topology.
type Topo struct {
	Shard     int      `json:"shard"`
	Leader    string   `json:"leader"`
	Epoch     int64    `json:"epoch"`
	Down      bool     `json:"down"`
	Replicas  []string `json:"replicas"`
	Admission bool     `json:"admission"`
}

// Event is one entry of the gateway's /events.
type Event struct {
	At    time.Time `json:"at"`
	Shard int       `json:"shard"`
	Kind  string    `json:"kind"`
	Info  string    `json:"info"`
}

type sample struct {
	at   time.Time
	gw   map[string]float64
	reps map[string]map[string]float64 // replica URL -> metrics; nil = unreachable
	topo []Topo
}

// Collector polls the system once per interval and keeps a bounded history.
type Collector struct {
	Gateway string
	Every   time.Duration
	Keep    int

	hc      *http.Client
	mu      sync.Mutex
	samples []sample
	events  []Event
	Scrapes int // HTTP GETs issued, to report the copilot's own load
}

func NewCollector(gatewayURL string, every time.Duration, keep int) *Collector {
	return &Collector{Gateway: gatewayURL, Every: every, Keep: keep, hc: &http.Client{Timeout: 300 * time.Millisecond}}
}

// Run polls until ctx is cancelled.
func (c *Collector) Run(ctx context.Context) {
	t := time.NewTicker(c.Every)
	defer t.Stop()
	c.poll()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.poll()
		}
	}
}

func (c *Collector) get(url string, v any) bool {
	c.mu.Lock()
	c.Scrapes++
	c.mu.Unlock()
	resp, err := c.hc.Get(url)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return false
	}
	switch out := v.(type) {
	case *map[string]float64:
		*out = ParseMetrics(resp.Body)
		return true
	default:
		return json.NewDecoder(resp.Body).Decode(v) == nil
	}
}

func (c *Collector) poll() {
	s := sample{at: time.Now(), reps: map[string]map[string]float64{}}
	if !c.get(c.Gateway+"/topology", &s.topo) {
		return // gateway down: nothing to attribute
	}
	c.get(c.Gateway+"/metrics", &s.gw)
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, t := range s.topo {
		for _, u := range t.Replicas {
			wg.Add(1)
			go func(u string) {
				defer wg.Done()
				var m map[string]float64
				ok := c.get(u+"/metrics", &m)
				mu.Lock()
				if ok {
					s.reps[u] = m
				} else {
					s.reps[u] = nil
				}
				mu.Unlock()
			}(u)
		}
	}
	wg.Wait()
	var evs []Event
	c.get(c.Gateway+"/events", &evs)
	c.mu.Lock()
	c.samples = append(c.samples, s)
	if len(c.samples) > c.Keep {
		c.samples = c.samples[len(c.samples)-c.Keep:]
	}
	c.events = evs
	c.mu.Unlock()
}

// ParseMetrics reads the Prometheus text format into name{labels} -> value.
func ParseMetrics(r io.Reader) map[string]float64 {
	m := map[string]float64{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if i < 0 {
			continue
		}
		v, err := strconv.ParseFloat(line[i+1:], 64)
		if err != nil {
			continue
		}
		m[line[:i]] = v
	}
	return m
}

// ---------------- digest ----------------

// Digest is what the model (and the rules) see: per-second rates averaged
// over fixed buckets, per shard, plus the gateway's failover events. It is
// small (a few KB) on purpose: the token budget is part of the design.
type Digest struct {
	WindowS   int           `json:"window_s"`
	BucketS   int           `json:"bucket_s"`
	Shards    int           `json:"shards"`
	Admission bool          `json:"waiting_room_enabled"`
	Global    []GlobalPoint `json:"global"`
	PerShard  []ShardSeries `json:"per_shard"`
	Events    []DigestEvent `json:"events"`
}

// GlobalPoint holds gateway-wide rates (per second) for one bucket.
type GlobalPoint struct {
	T           int     `json:"t"`
	OK          float64 `json:"bookings_confirmed_per_s"`
	Shed429     float64 `json:"shed_429_per_s"`
	Unavail503  float64 `json:"unavailable_503_per_s"`
	Timeout504  float64 `json:"timeout_504_per_s"`
	Wasted      float64 `json:"wasted_work_per_s"`
	DeadlineDrp float64 `json:"deadline_dropped_per_s"`
	P99Ms       float64 `json:"gateway_p99_ms"`
}

// ShardSeries holds one value per bucket for each signal of one shard.
type ShardSeries struct {
	Shard          int       `json:"shard"`
	LeaderReplica  int       `json:"leader_replica"`
	Epoch          int64     `json:"epoch"`
	DownNow        bool      `json:"no_leader_now"`
	ReqShare       float64   `json:"share_of_requests"`
	Committed      []float64 `json:"committed_ops_per_s"`
	OK             []float64 `json:"responses_2xx_per_s"`
	Shed429        []float64 `json:"shed_429_per_s"`
	Err5xx         []float64 `json:"errors_5xx_per_s"`
	QueueMax       []float64 `json:"waiting_room_depth_max"`
	CommitTimeouts []float64 `json:"commit_timeouts_per_s"`
	HoldsExpired   []float64 `json:"holds_expired_per_s"`
	Unreachable    []int     `json:"replicas_unreachable"`
	Stepdowns      int       `json:"leader_stepdowns"`
	FencedAppends  int       `json:"stale_appends_rejected"`
	Truncated      int       `json:"divergent_entries_truncated"`
	Rejoins        int       `json:"old_leader_rejoins"`
}

type DigestEvent struct {
	T     float64 `json:"t"`
	Shard int     `json:"shard"`
	Kind  string  `json:"kind"`
	Info  string  `json:"info,omitempty"`
}

// Digest summarises the last window of samples.
func (c *Collector) Digest(window, bucket time.Duration) Digest {
	c.mu.Lock()
	ss := append([]sample(nil), c.samples...)
	evs := append([]Event(nil), c.events...)
	c.mu.Unlock()
	return buildDigest(ss, evs, window, bucket)
}

func buildDigest(ss []sample, evs []Event, window, bucket time.Duration) Digest {
	var d Digest
	if len(ss) < 2 {
		return d
	}
	end := ss[len(ss)-1].at
	start := end.Add(-window)
	i0 := 0
	for i0 < len(ss)-1 && ss[i0].at.Before(start) {
		i0++
	}
	if i0 > 0 {
		i0-- // keep one sample before the window as the delta base
	}
	ss = ss[i0:]
	last := ss[len(ss)-1]
	nb := int(math.Ceil(window.Seconds() / bucket.Seconds()))
	d.WindowS, d.BucketS, d.Shards = int(window.Seconds()), int(bucket.Seconds()), len(last.topo)
	if len(last.topo) > 0 {
		d.Admission = last.topo[0].Admission
	}
	bidx := func(t time.Time) int {
		b := int(t.Sub(start).Seconds() / bucket.Seconds())
		if b < 0 {
			b = 0
		}
		if b >= nb {
			b = nb - 1
		}
		return b
	}
	secs := bucket.Seconds()

	// gateway deltas
	d.Global = make([]GlobalPoint, nb)
	hist := make([]map[string]float64, nb)
	for b := range d.Global {
		d.Global[b].T = b * d.BucketS
		hist[b] = map[string]float64{}
	}
	shardResp := make([]map[string][]float64, d.Shards) // code class -> per bucket
	for s := range shardResp {
		shardResp[s] = map[string][]float64{"ok": make([]float64, nb), "429": make([]float64, nb), "5xx": make([]float64, nb)}
	}
	totalReq := make([]float64, d.Shards)
	for i := 1; i < len(ss); i++ {
		a, z := ss[i-1].gw, ss[i].gw
		if a == nil || z == nil {
			continue
		}
		b := bidx(ss[i].at)
		g := &d.Global[b]
		for k, v := range z {
			dv := v - a[k]
			if dv < 0 {
				dv = v
			}
			if dv == 0 {
				continue
			}
			switch {
			case strings.HasPrefix(k, "gateway_requests_total{"):
				switch {
				case strings.Contains(k, `code="200"`):
					if strings.Contains(k, `route="confirm"`) {
						g.OK += dv
					}
				case strings.Contains(k, `code="429"`):
					g.Shed429 += dv
				case strings.Contains(k, `code="503"`), strings.Contains(k, `code="502"`):
					g.Unavail503 += dv
				case strings.Contains(k, `code="504"`):
					g.Timeout504 += dv
				}
			case k == "gateway_wasted_work_total":
				g.Wasted += dv
			case k == "gateway_deadline_dropped_total":
				g.DeadlineDrp += dv
			case strings.HasPrefix(k, "gateway_request_seconds_bucket"):
				hist[b][k] += dv
			case strings.HasPrefix(k, "gateway_shard_responses_total{"):
				s := labelInt(k, "shard")
				if s < 0 || s >= d.Shards {
					continue
				}
				code := label(k, "code")
				totalReq[s] += dv
				switch {
				case code == "200":
					shardResp[s]["ok"][b] += dv
				case code == "429":
					shardResp[s]["429"][b] += dv
				case strings.HasPrefix(code, "5"):
					shardResp[s]["5xx"][b] += dv
				}
			}
		}
	}
	for b := range d.Global {
		g := &d.Global[b]
		g.OK, g.Shed429, g.Unavail503, g.Timeout504 = r1(g.OK/secs), r1(g.Shed429/secs), r1(g.Unavail503/secs), r1(g.Timeout504/secs)
		g.Wasted, g.DeadlineDrp = r1(g.Wasted/secs), r1(g.DeadlineDrp/secs)
		g.P99Ms = r1(histP99(hist[b]) * 1000)
	}
	sumReq := 0.0
	for _, v := range totalReq {
		sumReq += v
	}

	// shard deltas (summed over replicas; only the leader commits or reaps)
	for s, t := range last.topo {
		sr := ShardSeries{Shard: t.Shard, Epoch: t.Epoch, DownNow: t.Down,
			Committed: make([]float64, nb), CommitTimeouts: make([]float64, nb), HoldsExpired: make([]float64, nb),
			QueueMax: make([]float64, nb), Unreachable: make([]int, nb)}
		for i, u := range t.Replicas {
			if u == t.Leader {
				sr.LeaderReplica = i
			}
		}
		if sumReq > 0 {
			sr.ReqShare = r2(totalReq[s] / sumReq)
		}
		sr.OK, sr.Shed429, sr.Err5xx = perSec(shardResp[s]["ok"], secs), perSec(shardResp[s]["429"], secs), perSec(shardResp[s]["5xx"], secs)
		qkey := `gateway_waiting_room_depth{shard="` + strconv.Itoa(t.Shard) + `"}`
		for i := 1; i < len(ss); i++ {
			b := bidx(ss[i].at)
			if ss[i].gw != nil {
				sr.QueueMax[b] = math.Max(sr.QueueMax[b], ss[i].gw[qkey])
			}
			down := 0
			for _, u := range t.Replicas {
				z, ok := ss[i].reps[u]
				if ok && z == nil {
					down++
				}
				if z == nil {
					continue
				}
				a := lastKnown(ss[:i], u)
				delta := func(k string) float64 {
					dv := z[k] - a[k]
					if dv < 0 {
						dv = z[k] // restarted
					}
					return dv
				}
				sr.Committed[b] += delta(`shard_ops_total{op="confirm"}`)
				sr.CommitTimeouts[b] += delta("shard_commit_timeouts_total")
				sr.HoldsExpired[b] += delta("shard_holds_expired_total")
				sr.Stepdowns += int(delta("shard_stepdowns_total"))
				sr.FencedAppends += int(delta("shard_fenced_appends_total"))
				sr.Truncated += int(delta("shard_truncated_entries_total"))
				sr.Rejoins += int(delta("shard_rejoins_total"))
			}
			if down > sr.Unreachable[b] {
				sr.Unreachable[b] = down
			}
		}
		sr.Committed, sr.CommitTimeouts, sr.HoldsExpired = perSec(sr.Committed, secs), perSec(sr.CommitTimeouts, secs), perSec(sr.HoldsExpired, secs)
		d.PerShard = append(d.PerShard, sr)
	}
	sort.Slice(d.PerShard, func(i, j int) bool { return d.PerShard[i].Shard < d.PerShard[j].Shard })

	for _, e := range evs {
		if e.At.Before(start) || e.At.After(end) {
			continue
		}
		d.Events = append(d.Events, DigestEvent{T: r1(e.At.Sub(start).Seconds()), Shard: e.Shard, Kind: e.Kind, Info: shortInfo(e.Info)})
	}
	return d
}

func lastKnown(ss []sample, u string) map[string]float64 {
	for i := len(ss) - 1; i >= 0; i-- {
		if m := ss[i].reps[u]; m != nil {
			return m
		}
	}
	return map[string]float64{}
}

// shortInfo drops replica URLs from event text: they cost tokens and say
// nothing the replica index does not.
func shortInfo(s string) string {
	f := strings.Fields(s)
	out := f[:0]
	for _, w := range f {
		if strings.HasPrefix(w, "http://") || strings.HasPrefix(w, "https://") {
			continue
		}
		out = append(out, w)
	}
	return strings.Join(out, " ")
}

func histP99(h map[string]float64) float64 {
	type bk struct{ le, n float64 }
	var bs []bk
	total := 0.0
	for k, v := range h {
		le := label(k, "le")
		if le == "+Inf" {
			total = v
			continue
		}
		f, err := strconv.ParseFloat(le, 64)
		if err == nil {
			bs = append(bs, bk{f, v})
		}
	}
	if total == 0 {
		return 0
	}
	sort.Slice(bs, func(i, j int) bool { return bs[i].le < bs[j].le })
	for _, b := range bs {
		if b.n >= 0.99*total {
			return b.le
		}
	}
	return 10 // beyond the largest bucket (5 s)
}

func label(k, name string) string {
	i := strings.Index(k, name+`="`)
	if i < 0 {
		return ""
	}
	rest := k[i+len(name)+2:]
	j := strings.IndexByte(rest, '"')
	if j < 0 {
		return ""
	}
	return rest[:j]
}

func labelInt(k, name string) int {
	v, err := strconv.Atoi(label(k, name))
	if err != nil {
		return -1
	}
	return v
}

func perSec(xs []float64, secs float64) []float64 {
	out := make([]float64, len(xs))
	for i, x := range xs {
		out[i] = r1(x / secs)
	}
	return out
}

func r1(x float64) float64 { return math.Round(x*10) / 10 }
func r2(x float64) float64 { return math.Round(x*100) / 100 }
