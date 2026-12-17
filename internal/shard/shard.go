// Package shard implements one replica of a seat-inventory shard.
//
// Safe mode (the SkyReroute design): a single leader per shard validates every
// request, appends an *effect* entry to a replicated log, and replies only after
// a majority of the replica group (leader + 1 of 2 followers) has durably stored
// it. Followers fence stale leaders by epoch. Idempotency keys are part of the
// replicated state, so a client retry after failover returns the original answer.
//
// Naive mode (baseline): every replica accepts writes locally and gossips them
// asynchronously, last-writer-wins. This is the "available but not consistent"
// design we compare against in the contention experiment.
package shard

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"skyreroute/internal/metrics"
)

const (
	seatFree uint8 = iota
	seatHeld
	seatSold
)

type Result struct {
	OK        bool   `json:"ok"`
	Status    string `json:"status"`
	Flight    string `json:"flight,omitempty"`
	Seat      int    `json:"seat"`
	HoldID    string `json:"hold_id,omitempty"`
	Passenger string `json:"passenger,omitempty"`
	Node      string `json:"node,omitempty"`
}

// Release names one held seat to free. A release_batch op carries many, so
// the reaper can free hundreds of expired holds with one replicated write.
type Release struct {
	Flight string `json:"flight"`
	Seat   int    `json:"seat"`
	HoldID string `json:"hold_id"`
}

// Reaper limits: at most reapBatch seats per log entry and reapPerTick entries
// per 200 ms tick, so expiring holds can never take a shard's whole write
// capacity (E2's "expiry storm").
const (
	reapBatch   = 128
	reapPerTick = 4
	reapTick    = 200 * time.Millisecond
)

// Op is a deterministic effect; followers apply it without re-validating.
type Op struct {
	Index     int64     `json:"index"`
	Epoch     int64     `json:"epoch"`
	Type      string    `json:"type"` // hold | confirm | release | release_batch
	Releases  []Release `json:"releases,omitempty"`
	Flight    string    `json:"flight"`
	Seat      int       `json:"seat"`
	HoldID    string    `json:"hold_id"`
	Passenger string    `json:"passenger"`
	Expiry    int64     `json:"expiry"`
	IdemKey   string    `json:"idem_key"`
	Result    *Result   `json:"result,omitempty"`
}

type seat struct {
	status    uint8
	holdID    string
	passenger string
	expiry    int64
}

type flight struct {
	seats []seat
	hint  int
}

type holdRef struct {
	flight string
	seat   int
}

type Config struct {
	ID          string
	ShardID     int
	Addr        string
	Peers       []string // other replicas of this shard (base URLs)
	Leader      bool
	Mode        string // safe | naive
	Seats       int
	CommitDelay time.Duration // models a durable (fsync / cross-AZ) write
	HoldTTL     time.Duration
	// CheckQuorum: a leader gives up leadership only if it has heard from no
	// majority for this long (or has seen a newer epoch). Slow acks alone are
	// not a reason to abdicate. Default 3s.
	CheckQuorum time.Duration
}

var (
	// errPending: the write is in the log and applied here, but a majority has
	// not confirmed it yet. The client must not treat it as done; its retry (same
	// idempotency key) is answered once the entry commits.
	errPending = errors.New("commit pending")
	// errNoMajority: this node stopped leading; the write was discarded.
	errNoMajority = errors.New("no majority")
)

type entryWait struct {
	acks chan struct{}
}

type peer struct {
	url   string
	epoch int64 // the leader epoch this sender was started for; never changes
	next  int64 // next log index to send
	acked int64 // highest index already signalled to waiters
	// match: highest index known to match on the follower (0 until it replies).
	// contact: last time the follower answered us (unix ns). Both are read
	// without n.mu by commit-status checks.
	match   atomic.Int64
	contact atomic.Int64
	// lastSent: when the sender last sent anything (sender goroutine only).
	lastSent time.Time
	notify   chan struct{}
	stopped  chan struct{}
}

type Node struct {
	cfg Config

	mu      sync.Mutex // serialises the state machine (single writer per shard)
	role    string     // leader | follower | stepped_down
	epoch   int64
	flights map[string]*flight
	holds   map[string]holdRef
	idem    map[string]*Result
	idemIdx map[string]int64 // log index of the entry that produced idem[key]
	holdSeq int64

	logMu   sync.RWMutex
	log     []Op // log[i] has Index i+1
	waiters map[int64]*entryWait

	peers []*peer
	// peersA mirrors peers for lock-free reads (nil when not leading).
	peersA atomic.Pointer[[]*peer]
	// epochA mirrors epoch for lock-free reads by replication goroutines
	// (the leader holds mu while it waits for their acks).
	epochA atomic.Int64
	// roleA mirrors role so /status can answer while a write holds mu.
	roleA  atomic.Value
	fenced atomic.Bool
	http   *http.Client
	reg    *metrics.Registry
}

func New(cfg Config) *Node {
	n := &Node{
		cfg:     cfg,
		role:    "follower",
		epoch:   1,
		flights: map[string]*flight{},
		holds:   map[string]holdRef{},
		idem:    map[string]*Result{},
		idemIdx: map[string]int64{},
		waiters: map[int64]*entryWait{},
		http: &http.Client{Timeout: 500 * time.Millisecond, Transport: &http.Transport{
			MaxIdleConnsPerHost: 64, MaxConnsPerHost: 64}},
		reg: metrics.NewRegistry(),
	}
	n.setRole(n.role)
	if cfg.Leader {
		n.setRole("leader")
	}
	if n.cfg.CheckQuorum <= 0 {
		n.cfg.CheckQuorum = 3 * time.Second
	}
	n.epochA.Store(1)
	return n
}

func (n *Node) getFlight(id string) *flight {
	f := n.flights[id]
	if f == nil {
		f = &flight{seats: make([]seat, n.cfg.Seats)}
		n.flights[id] = f
	}
	return f
}

// apply mutates the state machine. Caller holds n.mu.
func (n *Node) apply(op *Op) {
	var f *flight
	if op.Type == "hold" || op.Type == "confirm" || op.Type == "release" {
		f = n.getFlight(op.Flight)
	}
	switch op.Type {
	case "hold":
		f.seats[op.Seat] = seat{status: seatHeld, holdID: op.HoldID, passenger: op.Passenger, expiry: op.Expiry}
		n.holds[op.HoldID] = holdRef{op.Flight, op.Seat}
	case "confirm":
		s := &f.seats[op.Seat]
		s.status, s.holdID, s.passenger = seatSold, op.HoldID, op.Passenger
		n.holds[op.HoldID] = holdRef{op.Flight, op.Seat}
	case "release":
		s := &f.seats[op.Seat]
		if s.status == seatHeld && s.holdID == op.HoldID {
			*s = seat{}
		}
	case "release_batch":
		for _, r := range op.Releases {
			s := &n.getFlight(r.Flight).seats[r.Seat]
			if s.status == seatHeld && s.holdID == r.HoldID {
				*s = seat{}
			}
		}
	}
	if op.IdemKey != "" && op.Result != nil {
		n.idem[op.IdemKey] = op.Result
		n.idemIdx[op.IdemKey] = op.Index
	}
}

func (n *Node) lastIndex() int64 {
	n.logMu.RLock()
	defer n.logMu.RUnlock()
	return int64(len(n.log))
}

// commit appends op to the log, replicates to a majority, and applies it.
// Caller holds n.mu, which is what makes this shard a single serial writer.
func (n *Node) commit(op *Op) error {
	op.Epoch = n.epoch
	w := &entryWait{acks: make(chan struct{}, len(n.peers)+1)}
	n.logMu.Lock()
	op.Index = int64(len(n.log)) + 1
	n.log = append(n.log, *op)
	n.waiters[op.Index] = w
	n.logMu.Unlock()
	for _, p := range n.peers {
		select {
		case p.notify <- struct{}{}:
		default:
		}
	}
	time.Sleep(n.cfg.CommitDelay)      // leader's own durable write, overlaps replication
	need := (len(n.peers)+1)/2 + 1 - 1 // majority minus the leader itself
	timeout := time.After(750 * time.Millisecond)
	for got := 0; got < need; {
		select {
		case <-w.acks:
			got++
		case <-timeout:
			n.logMu.Lock()
			delete(n.waiters, op.Index)
			if n.fenced.Load() {
				// A newer epoch exists: we will never lead this epoch again. The
				// entry was never acknowledged nor applied here, so drop it; if a
				// follower stored it, the next leader sends it back.
				if int64(len(n.log)) == op.Index {
					n.log = n.log[:op.Index-1]
				}
				n.logMu.Unlock()
				n.stepDown("stepped_down")
				n.reg.Counter("shard_stepdowns_total", "leader step-downs").Inc()
				return fmt.Errorf("%w for index %d", errNoMajority, op.Index)
			}
			// No newer epoch: followers are slow or unreachable. Raft leaders do
			// not abdicate over slow acks. Keep the entry (a follower may already
			// have it, and we may lead this epoch again, so it must never be
			// replaced by a different entry at the same index and epoch), apply it
			// so that "state == apply(log)" holds, and keep replicating. The
			// client is told "pending", not "done".
			n.logMu.Unlock()
			n.apply(op)
			n.reg.Counter("shard_commit_timeouts_total", "writes not confirmed by a majority in time (kept, still replicating)").Inc()
			if !n.quorumContact() {
				// Nothing heard from a majority within CheckQuorum: stop taking
				// writes so the coordinator can fail over, but keep the senders
				// running; maybeResume brings us back if the majority returns
				// and nobody has superseded us.
				n.setRole("stepped_down")
				n.reg.Counter("shard_stepdowns_total", "leader step-downs").Inc()
			}
			return errPending
		}
	}
	n.logMu.Lock()
	delete(n.waiters, op.Index)
	n.logMu.Unlock()
	n.apply(op)
	return nil
}

// ---------- replication (leader side) ----------

// replicateReq follows Raft's AppendEntries: Entries start right after
// PrevIndex, and the follower only accepts them if its own entry at PrevIndex
// has epoch PrevEpoch (so both logs share the same prefix).
type replicateReq struct {
	Epoch     int64 `json:"epoch"`
	PrevIndex int64 `json:"prev_index"`
	PrevEpoch int64 `json:"prev_epoch"`
	Entries   []Op  `json:"entries"`
}

// On success LastIndex is the highest index known to match the leader's log
// (PrevIndex + len(Entries)), not the follower's raw log length: a follower may
// still hold a longer, stale tail that must not count as an acknowledgement.
// On failure it is a hint for where the leader should resume sending.
type replicateResp struct {
	OK        bool  `json:"ok"`
	Epoch     int64 `json:"epoch"`
	LastIndex int64 `json:"last_index"`
}

func (n *Node) stopPeers() {
	for _, p := range n.peers {
		close(p.stopped)
	}
	n.peers = nil
	n.peersA.Store(nil)
}

// heartbeatEvery: an idle leader still contacts each follower this often, so
// check-quorum does not mistake a quiet shard for a lost majority.
func (n *Node) heartbeatEvery() time.Duration {
	return min(time.Second, n.cfg.CheckQuorum/3)
}

func (n *Node) majority() int { return (len(n.cfg.Peers)+1)/2 + 1 }

// quorumContact: have we heard from enough followers (with ourselves, a
// majority) within CheckQuorum?
func (n *Node) quorumContact() bool {
	ps := n.peersA.Load()
	if ps == nil {
		return false
	}
	cut := time.Now().Add(-n.cfg.CheckQuorum).UnixNano()
	got := 1
	for _, p := range *ps {
		if p.contact.Load() >= cut {
			got++
		}
	}
	return got >= n.majority()
}

// committed reports whether log index idx is committed under the current
// leadership: some entry at or after idx from the *current* epoch is stored on
// a majority (Raft's commit rule; an older-epoch entry on a majority is not
// enough on its own). Safe to call without n.mu.
func (n *Node) committed(idx int64) bool {
	ps := n.peersA.Load()
	if ps == nil {
		return false
	}
	matches := []int64{n.lastIndex()}
	for _, p := range *ps {
		matches = append(matches, p.match.Load())
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	need := n.majority()
	if need > len(matches) {
		return false
	}
	m := matches[need-1]
	if m < idx {
		return false
	}
	n.logMu.RLock()
	defer n.logMu.RUnlock()
	return n.epochAt(m) == n.epochA.Load()
}

// replay answers a retried request from the idempotency cache, but only once
// the original write has committed. Caller holds n.mu; replay releases it.
func (n *Node) replay(w http.ResponseWriter, key string, res *Result, dl time.Time, hasDL bool) {
	idx := n.idemIdx[key]
	n.mu.Unlock()
	until := time.Now().Add(750 * time.Millisecond)
	if hasDL && dl.Before(until) {
		until = dl
	}
	for !n.committed(idx) {
		if time.Now().After(until) {
			n.reg.Counter("shard_replay_pending_total", "retries refused because the original write had not committed yet").Inc()
			w.Header().Set("Retry-After", "1")
			writeJSON(w, http.StatusServiceUnavailable, Result{Status: "commit_pending", Node: n.cfg.ID})
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	n.reg.Counter("shard_idempotent_replays_total", "requests answered from idempotency cache").Inc()
	writeJSON(w, 200, res)
}

// maybeResume: a leader that stopped taking writes because it lost contact
// with its followers (not because it saw a newer epoch) resumes once a
// majority answers it again at its own epoch. Caller holds n.mu.
func (n *Node) maybeResume() {
	if n.role == "stepped_down" && !n.fenced.Load() && n.peersA.Load() != nil && n.quorumContact() {
		n.setRole("leader")
		n.reg.Counter("shard_resumes_total", "leaders that resumed after regaining a quorum").Inc()
		log.Printf("[%s] regained quorum, resuming leadership at epoch %d", n.cfg.ID, n.epoch)
	}
}

// writeFailed maps a failed write to a response. Caller has released n.mu.
func (n *Node) writeFailed(w http.ResponseWriter, err error) {
	if errors.Is(err, errPending) {
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, Result{Status: "commit_pending", Node: n.cfg.ID})
		return
	}
	n.notLeader(w)
}

// setRole changes the role and its lock-free mirror. Caller holds n.mu.
func (n *Node) setRole(r string) {
	n.role = r
	n.roleA.Store(r)
}

// stepDown stops replicating and gives up leadership. Caller holds n.mu.
func (n *Node) stepDown(role string) {
	n.stopPeers()
	n.setRole(role)
}

func (n *Node) startPeers(urls []string) {
	n.stopPeers()
	li := n.lastIndex()
	ep := n.epoch
	for _, u := range urls {
		p := &peer{url: u, epoch: ep, next: li + 1, acked: li, notify: make(chan struct{}, 1), stopped: make(chan struct{})}
		n.peers = append(n.peers, p)
		go n.sender(p)
	}
	ps := append([]*peer(nil), n.peers...)
	n.peersA.Store(&ps)
}

// epochAt returns the epoch of log entry i (0 for i == 0). Caller holds logMu.
func (n *Node) epochAt(i int64) int64 {
	if i <= 0 || i > int64(len(n.log)) {
		return 0
	}
	return n.log[i-1].Epoch
}

func (n *Node) lastEpoch() int64 {
	n.logMu.RLock()
	defer n.logMu.RUnlock()
	return n.epochAt(int64(len(n.log)))
}

// rebuild recomputes the state machine from the log. Caller holds n.mu.
func (n *Node) rebuild() {
	n.flights = map[string]*flight{}
	n.holds = map[string]holdRef{}
	n.idem = map[string]*Result{}
	n.idemIdx = map[string]int64{}
	n.logMu.RLock()
	ops := append([]Op(nil), n.log...)
	n.logMu.RUnlock()
	for i := range ops {
		n.apply(&ops[i])
	}
}

func (n *Node) sender(p *peer) {
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-p.stopped:
			return
		case <-p.notify:
		case <-tick.C:
		}
		for {
			select {
			case <-p.stopped:
				return
			default:
			}
			n.logMu.RLock()
			if p.next < 1 {
				p.next = 1
			}
			if p.next > int64(len(n.log))+1 {
				p.next = int64(len(n.log)) + 1
			}
			prev := p.next - 1
			prevEpoch := n.epochAt(prev)
			end := int64(len(n.log))
			if end-p.next > 256 {
				end = p.next + 255
			}
			batch := append([]Op(nil), n.log[p.next-1:end]...)
			n.logMu.RUnlock()
			// A follower that is fully caught up only needs a heartbeat when it
			// might not know our prefix yet (just after promotion), or when we
			// have been quiet for heartbeatEvery() (keeps check-quorum contact fresh).
			if len(batch) == 0 && p.match.Load() >= prev && time.Since(p.lastSent) < n.heartbeatEvery() {
				break
			}
			p.lastSent = time.Now()

			// Always the epoch we were started for: if this node has since been
			// demoted and learned a newer epoch, a sender that has not stopped yet
			// must not stamp its stale log with that newer epoch.
			ep := p.epoch
			body, _ := json.Marshal(replicateReq{Epoch: ep, PrevIndex: prev, PrevEpoch: prevEpoch, Entries: batch})
			resp, err := n.http.Post(p.url+"/replicate", "application/json", bytes.NewReader(body))
			if err != nil {
				time.Sleep(20 * time.Millisecond)
				select {
				case <-p.stopped:
					return
				default:
				}
				continue
			}
			var rr replicateResp
			_ = json.NewDecoder(resp.Body).Decode(&rr)
			resp.Body.Close()
			if rr.Epoch > ep { // fenced by a newer leader
				n.fenced.Store(true)
				return
			}
			if rr.Epoch == ep {
				p.contact.Store(time.Now().UnixNano())
			}
			if !rr.OK {
				// prefix mismatch or gap: back up to the follower's hint
				if rr.LastIndex+1 < p.next {
					p.next = rr.LastIndex + 1
				} else {
					p.next--
				}
				continue
			}
			p.next = rr.LastIndex + 1
			p.match.Store(rr.LastIndex)
			n.logMu.RLock()
			for i := p.acked + 1; i <= rr.LastIndex; i++ {
				if w := n.waiters[i]; w != nil {
					select {
					case w.acks <- struct{}{}:
					default:
					}
				}
			}
			n.logMu.RUnlock()
			if rr.LastIndex > p.acked {
				p.acked = rr.LastIndex
			}
		}
	}
}

// ---------- HTTP ----------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

type holdReq struct {
	Flight    string `json:"flight"`
	Passenger string `json:"passenger"`
	IdemKey   string `json:"idem_key"`
}

type confirmReq struct {
	Flight    string `json:"flight"`
	HoldID    string `json:"hold_id"`
	Passenger string `json:"passenger"`
	IdemKey   string `json:"idem_key"`
}

// TimeoutHeader carries the caller's remaining time budget in milliseconds.
// Each hop turns it into a local deadline on arrival (no clock sync needed).
const TimeoutHeader = "X-Request-Timeout-Ms"

func deadlineOf(r *http.Request) (time.Time, bool) {
	ms, err := strconv.ParseInt(r.Header.Get(TimeoutHeader), 10, 64)
	if err != nil || ms <= 0 {
		return time.Time{}, false
	}
	return time.Now().Add(time.Duration(ms) * time.Millisecond), true
}

// expired reports whether the caller has stopped waiting, so the shard can
// skip work nobody will see (most of the queueing happens waiting for n.mu).
func expired(r *http.Request, dl time.Time, has bool) bool {
	return r.Context().Err() != nil || (has && time.Now().After(dl))
}

func (n *Node) dropLate(w http.ResponseWriter) {
	n.reg.Counter("shard_deadline_dropped_total", "requests skipped because the caller's deadline had passed").Inc()
	writeJSON(w, http.StatusGatewayTimeout, Result{Status: "deadline_exceeded", Node: n.cfg.ID})
}

func (n *Node) noteLate(dl time.Time, has bool) {
	if has && time.Now().After(dl) {
		n.reg.Counter("shard_late_commits_total", "writes committed after the caller's deadline (wasted work)").Inc()
	}
}

func (n *Node) notLeader(w http.ResponseWriter) {
	n.reg.Counter(`shard_rejected_total{reason="not_leader"}`, "rejected requests").Inc()
	writeJSON(w, http.StatusServiceUnavailable, Result{Status: "not_leader", Node: n.cfg.ID})
}

func (n *Node) handleHold(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var req holdReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, Result{Status: "bad_request"})
		return
	}
	dl, hasDL := deadlineOf(r)
	n.mu.Lock()
	n.maybeResume()
	if n.cfg.Mode == "safe" && (n.role != "leader" || n.fenced.Load()) {
		n.mu.Unlock()
		n.notLeader(w)
		return
	}
	if expired(r, dl, hasDL) {
		n.mu.Unlock()
		n.dropLate(w)
		return
	}
	if res, ok := n.idem[req.IdemKey]; ok && req.IdemKey != "" {
		if n.cfg.Mode != "safe" {
			n.mu.Unlock()
			writeJSON(w, 200, res)
			return
		}
		n.replay(w, req.IdemKey, res, dl, hasDL)
		return
	}
	f := n.getFlight(req.Flight)
	idx := -1
	for k := 0; k < len(f.seats); k++ {
		i := (f.hint + k) % len(f.seats)
		if f.seats[i].status == seatFree {
			idx = i
			break
		}
	}
	if idx < 0 {
		n.mu.Unlock()
		writeJSON(w, 200, Result{OK: false, Status: "sold_out", Flight: req.Flight, Node: n.cfg.ID})
		return
	}
	f.hint = idx + 1
	n.holdSeq++
	holdID := fmt.Sprintf("%d.%s.%d.%d", n.cfg.ShardID, n.cfg.ID, n.epoch, n.holdSeq)
	res := &Result{OK: true, Status: "held", Flight: req.Flight, Seat: idx, HoldID: holdID, Passenger: req.Passenger, Node: n.cfg.ID}
	op := &Op{Type: "hold", Flight: req.Flight, Seat: idx, HoldID: holdID, Passenger: req.Passenger,
		Expiry: time.Now().Add(n.cfg.HoldTTL).UnixNano(), IdemKey: req.IdemKey, Result: res}
	if err := n.write(op); err != nil {
		n.mu.Unlock()
		n.writeFailed(w, err)
		return
	}
	n.mu.Unlock()
	n.noteLate(dl, hasDL)
	n.reg.Histogram("shard_write_seconds", "hold/confirm latency inside shard").Observe(time.Since(start))
	n.reg.Counter(`shard_ops_total{op="hold"}`, "committed ops").Inc()
	writeJSON(w, 200, res)
}

func (n *Node) handleConfirm(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var req confirmReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, Result{Status: "bad_request"})
		return
	}
	dl, hasDL := deadlineOf(r)
	n.mu.Lock()
	n.maybeResume()
	if n.cfg.Mode == "safe" && (n.role != "leader" || n.fenced.Load()) {
		n.mu.Unlock()
		n.notLeader(w)
		return
	}
	if expired(r, dl, hasDL) {
		n.mu.Unlock()
		n.dropLate(w)
		return
	}
	if res, ok := n.idem[req.IdemKey]; ok && req.IdemKey != "" {
		if n.cfg.Mode != "safe" {
			n.mu.Unlock()
			writeJSON(w, 200, res)
			return
		}
		n.replay(w, req.IdemKey, res, dl, hasDL)
		return
	}
	ref, ok := n.holds[req.HoldID]
	if !ok {
		n.mu.Unlock()
		writeJSON(w, 200, Result{Status: "unknown_hold"})
		return
	}
	s := n.getFlight(ref.flight).seats[ref.seat]
	if s.holdID != req.HoldID || s.status == seatFree {
		n.mu.Unlock()
		writeJSON(w, 200, Result{Status: "hold_expired"})
		return
	}
	if s.status == seatHeld && s.expiry < time.Now().UnixNano() {
		n.mu.Unlock()
		writeJSON(w, 200, Result{Status: "hold_expired"})
		return
	}
	res := &Result{OK: true, Status: "confirmed", Flight: ref.flight, Seat: ref.seat, HoldID: req.HoldID, Passenger: s.passenger, Node: n.cfg.ID}
	op := &Op{Type: "confirm", Flight: ref.flight, Seat: ref.seat, HoldID: req.HoldID, Passenger: s.passenger, IdemKey: req.IdemKey, Result: res}
	if err := n.write(op); err != nil {
		n.mu.Unlock()
		n.writeFailed(w, err)
		return
	}
	n.mu.Unlock()
	n.noteLate(dl, hasDL)
	n.reg.Histogram("shard_write_seconds", "hold/confirm latency inside shard").Observe(time.Since(start))
	n.reg.Counter(`shard_ops_total{op="confirm"}`, "committed ops").Inc()
	writeJSON(w, 200, res)
}

type releaseReq struct {
	Flight  string `json:"flight"`
	HoldID  string `json:"hold_id"`
	HoldKey string `json:"hold_idem_key"` // idempotency key of the hold, if the client never saw its reply
}

// handleRelease frees a hold early when its client gives up, instead of
// leaving the seat locked until the TTL expires. Releasing a seat that is no
// longer held (expired, confirmed, or never held) is a harmless no-op.
func (n *Node) handleRelease(w http.ResponseWriter, r *http.Request) {
	var req releaseReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, 400, Result{Status: "bad_request"})
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.maybeResume()
	if n.cfg.Mode == "safe" && (n.role != "leader" || n.fenced.Load()) {
		n.notLeader(w)
		return
	}
	holdID := req.HoldID
	if holdID == "" && req.HoldKey != "" {
		if res, ok := n.idem[req.HoldKey]; ok {
			holdID = res.HoldID
		}
	}
	ref, ok := n.holds[holdID]
	if !ok || holdID == "" {
		writeJSON(w, 200, Result{Status: "not_held"})
		return
	}
	s := n.getFlight(ref.flight).seats[ref.seat]
	if s.status != seatHeld || s.holdID != holdID {
		writeJSON(w, 200, Result{Status: "not_held", Flight: ref.flight, Seat: ref.seat})
		return
	}
	if err := n.write(&Op{Type: "release", Flight: ref.flight, Seat: ref.seat, HoldID: holdID}); err != nil {
		n.writeFailed(w, err) // pending: 503 commit_pending, like hold and confirm
		return
	}
	n.reg.Counter("shard_holds_released_total", "holds released early by their client").Inc()
	writeJSON(w, 200, Result{OK: true, Status: "released", Flight: ref.flight, Seat: ref.seat, HoldID: holdID})
}

// write routes an op through consensus (safe) or local-apply + gossip (naive).
func (n *Node) write(op *Op) error {
	if n.cfg.Mode == "safe" {
		return n.commit(op)
	}
	time.Sleep(n.cfg.CommitDelay)
	n.apply(op)
	body, _ := json.Marshal(op)
	for _, u := range n.cfg.Peers {
		go func(u string) {
			resp, err := n.http.Post(u+"/gossip", "application/json", bytes.NewReader(body))
			if err == nil {
				resp.Body.Close()
			}
		}(u)
	}
	return nil
}

func (n *Node) handleGossip(w http.ResponseWriter, r *http.Request) {
	var op Op
	if err := json.NewDecoder(r.Body).Decode(&op); err != nil {
		w.WriteHeader(400)
		return
	}
	n.mu.Lock()
	n.apply(&op) // last writer wins
	n.mu.Unlock()
	w.WriteHeader(204)
}

func (n *Node) handleReplicate(w http.ResponseWriter, r *http.Request) {
	var req replicateReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(400)
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if req.Epoch < n.epoch {
		n.reg.Counter("shard_fenced_appends_total", "appends rejected from stale epochs").Inc()
		writeJSON(w, 200, replicateResp{OK: false, Epoch: n.epoch, LastIndex: n.lastIndex()})
		return
	}
	if req.Epoch > n.epoch || n.role != "follower" {
		// A newer leader exists (or we are a stepped-down / fenced old leader
		// hearing from the current one): become a plain follower and stop any
		// replication goroutines left over from our own leadership.
		if n.role != "follower" {
			log.Printf("[%s] rejoining as follower: epoch %d -> %d", n.cfg.ID, n.epoch, req.Epoch)
			n.reg.Counter("shard_rejoins_total", "times this replica rejoined as a follower").Inc()
		}
		n.epoch = req.Epoch
		n.epochA.Store(req.Epoch)
		n.stepDown("follower")
		n.fenced.Store(false)
	}

	n.logMu.Lock()
	li := int64(len(n.log))
	if req.PrevIndex > li {
		n.logMu.Unlock()
		writeJSON(w, 200, replicateResp{OK: false, Epoch: n.epoch, LastIndex: li})
		return
	}
	if pe := n.epochAt(req.PrevIndex); pe != req.PrevEpoch {
		// Our entry at PrevIndex came from a different leader. Skip back over
		// the whole conflicting epoch so the leader converges quickly.
		hint := req.PrevIndex - 1
		for hint > 0 && n.epochAt(hint) == pe {
			hint--
		}
		n.logMu.Unlock()
		writeJSON(w, 200, replicateResp{OK: false, Epoch: n.epoch, LastIndex: hint})
		return
	}
	truncated := int64(0)
	var appended []Op
	for i := range req.Entries {
		e := req.Entries[i]
		if e.Index > int64(len(n.log))+1 {
			break // not contiguous; leader will resend from our matched point
		}
		if e.Index <= int64(len(n.log)) {
			if n.log[e.Index-1].Epoch == e.Epoch {
				continue // already have it (same index and epoch => same entry)
			}
			// Divergent tail from a deposed leader: it was never committed, so
			// throw it away and take the current leader's entries instead.
			truncated += int64(len(n.log)) - e.Index + 1
			n.log = n.log[:e.Index-1]
		}
		n.log = append(n.log, e)
		appended = append(appended, e)
	}
	n.logMu.Unlock()
	if len(appended) > 0 || truncated > 0 {
		time.Sleep(n.cfg.CommitDelay) // follower durable write (one per batch)
	}
	if truncated > 0 {
		log.Printf("[%s] truncated %d divergent log entries", n.cfg.ID, truncated)
		n.reg.Counter("shard_truncated_entries_total", "divergent log entries discarded on rejoin").Add(truncated)
		n.rebuild()
	} else {
		for i := range appended {
			n.apply(&appended[i])
		}
	}
	matched := req.PrevIndex
	if k := len(req.Entries); k > 0 && req.Entries[k-1].Index <= n.lastIndex() {
		matched = req.Entries[k-1].Index
	}
	writeJSON(w, 200, replicateResp{OK: true, Epoch: n.epoch, LastIndex: matched})
}

type promoteReq struct {
	Epoch int64    `json:"epoch"`
	Peers []string `json:"peers"`
}

func (n *Node) handlePromote(w http.ResponseWriter, r *http.Request) {
	var req promoteReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(400)
		return
	}
	n.mu.Lock()
	// The coordinator fences a majority at the new epoch first (see
	// handleFence), so the chosen replica may already be at req.Epoch.
	if req.Epoch < n.epoch || (req.Epoch == n.epoch && n.role == "leader") {
		n.mu.Unlock()
		writeJSON(w, 409, map[string]any{"ok": false, "epoch": n.epoch})
		return
	}
	n.epoch = req.Epoch
	n.epochA.Store(req.Epoch)
	n.fenced.Store(false)
	n.setRole("leader")
	n.startPeers(req.Peers)
	n.mu.Unlock()
	// Raft's no-op: entries inherited from earlier epochs only count as
	// committed once an entry of our own epoch commits after them.
	go func() {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.role == "leader" && n.epoch == req.Epoch {
			_ = n.commit(&Op{Type: "noop"})
		}
	}()
	log.Printf("[%s] promoted to leader epoch=%d last_index=%d", n.cfg.ID, req.Epoch, n.lastIndex())
	writeJSON(w, 200, map[string]any{"ok": true, "epoch": req.Epoch})
}

// handleFence is the coordinator's equivalent of a Raft vote: the replica
// adopts the new epoch (so it rejects every append from older leaders from now
// on) and reports its log position. Once a majority has been fenced, no older
// leader can commit anything, so the most up-to-date fenced replica holds
// every committed entry and is safe to promote.
func (n *Node) handleFence(w http.ResponseWriter, r *http.Request) {
	var req promoteReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(400)
		return
	}
	n.mu.Lock()
	ok := req.Epoch > n.epoch
	if ok {
		if n.role != "follower" {
			log.Printf("[%s] fenced at epoch %d (was %s at %d)", n.cfg.ID, req.Epoch, n.role, n.epoch)
		}
		n.epoch = req.Epoch
		n.epochA.Store(req.Epoch)
		n.stepDown("follower")
		n.fenced.Store(false)
	}
	st := map[string]any{"ok": ok, "id": n.cfg.ID, "role": n.role, "epoch": n.epoch, "last_index": n.lastIndex(), "last_epoch": n.lastEpoch()}
	n.mu.Unlock()
	writeJSON(w, 200, st)
}

func (n *Node) handleStatus(w http.ResponseWriter, _ *http.Request) {
	// Never wait for n.mu here: a leader holds it for the whole of a write, and
	// under load the coordinator's 100 ms heartbeat would time out and trigger a
	// needless failover of a leader that is slow but healthy.
	if n.mu.TryLock() {
		n.maybeResume()
		n.mu.Unlock()
	}
	role, _ := n.roleA.Load().(string)
	if role == "leader" && n.fenced.Load() {
		role = "fenced"
	}
	st := map[string]any{"id": n.cfg.ID, "role": role, "epoch": n.epochA.Load(), "last_index": n.lastIndex(), "last_epoch": n.lastEpoch()}
	writeJSON(w, 200, st)
}

type SeatRecord struct {
	Flight    string `json:"flight"`
	Seat      int    `json:"seat"`
	Status    string `json:"status"`
	Passenger string `json:"passenger"`
	HoldID    string `json:"hold_id"`
}

func (n *Node) handleDump(w http.ResponseWriter, _ *http.Request) {
	n.mu.Lock()
	var out []SeatRecord
	for fid, f := range n.flights {
		for i, s := range f.seats {
			if s.status == seatFree {
				continue
			}
			st := "held"
			if s.status == seatSold {
				st = "sold"
			}
			out = append(out, SeatRecord{fid, i, st, s.passenger, s.holdID})
		}
	}
	n.mu.Unlock()
	writeJSON(w, 200, out)
}

// reaper releases expired holds through the same commit path, so followers
// see the release too and a seat is never silently lost. Expired holds are
// released in batches (one log entry frees up to reapBatch seats) and at most
// reapPerTick entries per tick, dropping n.mu between them so client writes
// interleave. Without this, a surge's orphaned holds all expire together and
// their one-write-per-seat releases starve new bookings (E2's second collapse).
func (n *Node) reaper() {
	t := time.NewTicker(reapTick)
	for range t.C {
		for k := 0; k < reapPerTick; k++ {
			if !n.reapOnce() {
				break
			}
		}
	}
}

// reapOnce commits one batch of expired-hold releases; false when nothing is
// left to do (or this node is not the leader).
func (n *Node) reapOnce() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.maybeResume()
	if n.cfg.Mode == "safe" && (n.role != "leader" || n.fenced.Load()) {
		return false
	}
	now := time.Now().UnixNano()
	var rel []Release
scan:
	for fid, f := range n.flights {
		for i, s := range f.seats {
			if s.status == seatHeld && s.expiry < now {
				rel = append(rel, Release{Flight: fid, Seat: i, HoldID: s.holdID})
				if len(rel) == reapBatch {
					break scan
				}
			}
		}
	}
	if len(rel) == 0 {
		return false
	}
	if n.cfg.Mode != "safe" { // naive baseline keeps its original per-seat gossip
		for _, r := range rel {
			_ = n.write(&Op{Type: "release", Flight: r.Flight, Seat: r.Seat, HoldID: r.HoldID})
		}
	} else if err := n.write(&Op{Type: "release_batch", Releases: rel}); err != nil && !errors.Is(err, errPending) {
		return false // stepped down; pending batches are applied and keep replicating
	}
	n.reg.Counter("shard_holds_expired_total", "holds released by TTL").Add(int64(len(rel)))
	n.reg.Counter("shard_reaper_writes_total", "replicated writes spent on expiry").Inc()
	return len(rel) == reapBatch
}

// Handler starts the node's background work and returns its HTTP API.
func (n *Node) Handler() http.Handler {
	n.mu.Lock()
	if n.role == "leader" && n.cfg.Mode == "safe" {
		n.startPeers(n.cfg.Peers)
	}
	n.mu.Unlock()
	go n.reaper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hold", n.handleHold)
	mux.HandleFunc("POST /confirm", n.handleConfirm)
	mux.HandleFunc("POST /release", n.handleRelease)
	mux.HandleFunc("POST /replicate", n.handleReplicate)
	mux.HandleFunc("POST /gossip", n.handleGossip)
	mux.HandleFunc("POST /promote", n.handlePromote)
	mux.HandleFunc("POST /fence", n.handleFence)
	mux.HandleFunc("GET /status", n.handleStatus)
	mux.HandleFunc("GET /dump", n.handleDump)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /metrics", n.reg.Handler())
	return mux
}

func (n *Node) Run() error {
	h := n.Handler()
	log.Printf("[%s] shard=%d mode=%s leader=%v listening on %s", n.cfg.ID, n.cfg.ShardID, n.cfg.Mode, n.cfg.Leader, n.cfg.Addr)
	return http.ListenAndServe(n.cfg.Addr, h)
}
