package shard

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// swappable lets us create servers (and so know their URLs) before the nodes
// that need those URLs as peers, and lets a test "partition" a node.
type swappable struct {
	h     atomic.Pointer[http.Handler]
	down  atomic.Bool
	delay atomic.Int64 // ns added before handling, to model an overloaded node
}

func (s *swappable) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if d := s.delay.Load(); d > 0 {
		time.Sleep(time.Duration(d))
	}
	if s.down.Load() {
		http.Error(w, "partitioned", http.StatusServiceUnavailable)
		return
	}
	(*s.h.Load()).ServeHTTP(w, r)
}

type replica struct {
	node *Node
	url  string
	sw   *swappable
}

func newGroup(t *testing.T, n int) []*replica {
	return newGroupOpts(t, n, time.Minute, 400*time.Millisecond)
}

func newGroupTTL(t *testing.T, n int, ttl time.Duration) []*replica {
	return newGroupOpts(t, n, ttl, 400*time.Millisecond)
}

func newGroupOpts(t *testing.T, n int, ttl, checkQuorum time.Duration) []*replica {
	t.Helper()
	reps := make([]*replica, n)
	for i := range reps {
		sw := &swappable{}
		srv := httptest.NewServer(sw)
		t.Cleanup(srv.Close)
		reps[i] = &replica{url: srv.URL, sw: sw}
	}
	for i, r := range reps {
		var peers []string
		for j, o := range reps {
			if j != i {
				peers = append(peers, o.url)
			}
		}
		r.node = New(Config{ID: fmt.Sprintf("r%d", i), Peers: peers, Leader: i == 0, Mode: "safe",
			Seats: 20, CommitDelay: time.Millisecond, HoldTTL: ttl, CheckQuorum: checkQuorum})
		h := r.node.Handler()
		r.sw.h.Store(&h)
	}
	return reps
}

func post(t *testing.T, url string, v any) (int, Result) {
	t.Helper()
	b, _ := json.Marshal(v)
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}
	defer resp.Body.Close()
	var r Result
	_ = json.NewDecoder(resp.Body).Decode(&r)
	return resp.StatusCode, r
}

func book(t *testing.T, url, passenger string) (Result, bool) {
	code, h := post(t, url+"/hold", holdReq{Flight: "F1", Passenger: passenger, IdemKey: passenger + "|h"})
	if code != 200 || !h.OK {
		return h, false
	}
	code, c := post(t, url+"/confirm", confirmReq{Flight: "F1", HoldID: h.HoldID, Passenger: passenger, IdemKey: passenger + "|c"})
	return c, code == 200 && c.OK
}

func promote(t *testing.T, r *replica, epoch int64, peers ...*replica) {
	t.Helper()
	var urls []string
	for _, p := range peers {
		urls = append(urls, p.url)
	}
	b, _ := json.Marshal(promoteReq{Epoch: epoch, Peers: urls})
	resp, err := http.Post(r.url+"/promote", "application/json", bytes.NewReader(b))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("promote: %v %v", err, resp)
	}
	resp.Body.Close()
}

func seats(n *Node) []SeatRecord {
	rec := httptest.NewRecorder()
	n.handleDump(rec, nil)
	var out []SeatRecord
	_ = json.NewDecoder(rec.Body).Decode(&out)
	sort.Slice(out, func(i, j int) bool { return out[i].Seat < out[j].Seat })
	return out
}

func waitConverged(t *testing.T, reps []*replica) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		same := true
		first := seats(reps[0].node)
		li := reps[0].node.lastIndex()
		for _, r := range reps[1:] {
			if r.node.lastIndex() != li || !reflect.DeepEqual(seats(r.node), first) {
				same = false
			}
		}
		if same {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, r := range reps {
		t.Logf("%s last_index=%d seats=%v", r.node.cfg.ID, r.node.lastIndex(), seats(r.node))
	}
	t.Fatal("replicas did not converge")
}

// A deposed leader that comes back must not acknowledge anything, and must end
// up identical to the new leader.
func TestStaleLeaderFencedThenRejoins(t *testing.T) {
	g := newGroup(t, 3)
	for i := 0; i < 5; i++ {
		if _, ok := book(t, g[0].url, fmt.Sprintf("p%d", i)); !ok {
			t.Fatalf("booking %d failed", i)
		}
	}
	waitConverged(t, g)

	// Partition the old leader from everyone, promote r1.
	g[0].sw.down.Store(true)
	promote(t, g[1], 2, g[2], g[0])
	for i := 5; i < 10; i++ {
		if _, ok := book(t, g[1].url, fmt.Sprintf("p%d", i)); !ok {
			t.Fatalf("booking %d on new leader failed", i)
		}
	}

	// The old leader still thinks it leads epoch 1. Talk to it directly (it can
	// reach its peers again, but clients' writes must still be refused).
	g[0].sw.down.Store(false)
	var acked atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			code, r := post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: fmt.Sprintf("stale%d", i), IdemKey: fmt.Sprintf("stale%d", i)})
			if code == 200 && r.OK {
				acked.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if acked.Load() != 0 {
		t.Fatalf("stale leader acknowledged %d writes", acked.Load())
	}

	// More writes on the new leader drive the old one to rejoin and catch up.
	for i := 10; i < 12; i++ {
		if _, ok := book(t, g[1].url, fmt.Sprintf("p%d", i)); !ok {
			t.Fatalf("booking %d after rejoin failed", i)
		}
	}
	waitConverged(t, g)
	g[0].node.mu.Lock()
	role, ep := g[0].node.role, g[0].node.epoch
	g[0].node.mu.Unlock()
	if role != "follower" || ep != 2 {
		t.Fatalf("old leader role=%s epoch=%d, want follower/2", role, ep)
	}
	sold := 0
	for _, s := range seats(g[1].node) {
		if s.Status == "sold" {
			sold++
		}
	}
	if sold != 12 {
		t.Fatalf("sold=%d want 12", sold)
	}
}

// A follower holding a divergent, uncommitted tail from an old epoch must
// discard it and rebuild its state from the new leader's log.
func TestFollowerTruncatesDivergentTail(t *testing.T) {
	f := New(Config{ID: "f", Mode: "safe", Seats: 10, HoldTTL: time.Minute})
	h := f.Handler()
	send := func(req replicateReq) replicateResp {
		b, _ := json.Marshal(req)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/replicate", bytes.NewReader(b)))
		var rr replicateResp
		_ = json.NewDecoder(rec.Body).Decode(&rr)
		return rr
	}
	hold := func(idx, ep int64, seat int, who string) Op {
		return Op{Index: idx, Epoch: ep, Type: "hold", Flight: "F", Seat: seat, HoldID: who, Passenger: who,
			Expiry: time.Now().Add(time.Minute).UnixNano(), IdemKey: who, Result: &Result{OK: true, HoldID: who}}
	}
	// epoch 1: entries 1..3; entry 3 was never committed by the old leader
	if rr := send(replicateReq{Epoch: 1, Entries: []Op{hold(1, 1, 0, "a"), hold(2, 1, 1, "b"), hold(3, 1, 2, "stale")}}); !rr.OK || rr.LastIndex != 3 {
		t.Fatalf("initial append: %+v", rr)
	}
	// epoch 2 leader with a log matching 1..2 sends an epoch-2 entry at 3 and 4
	rr := send(replicateReq{Epoch: 2, PrevIndex: 2, PrevEpoch: 1, Entries: []Op{hold(3, 2, 5, "c"), hold(4, 2, 6, "d")}})
	if !rr.OK || rr.LastIndex != 4 {
		t.Fatalf("conflicting append: %+v", rr)
	}
	got := map[int]string{}
	for _, s := range seats(f) {
		got[s.Seat] = s.Passenger
	}
	want := map[int]string{0: "a", 1: "b", 5: "c", 6: "d"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("state after truncation = %v, want %v", got, want)
	}
	f.mu.Lock()
	_, staleIdem := f.idem["stale"]
	f.mu.Unlock()
	if staleIdem {
		t.Fatal("idempotency entry from the discarded tail survived")
	}
	if v := f.reg.Counter("shard_truncated_entries_total", "").Value(); v != 1 {
		t.Fatalf("truncated counter=%d want 1", v)
	}
}

func TestPrefixMismatchAndStaleEpochRejected(t *testing.T) {
	f := New(Config{ID: "f", Mode: "safe", Seats: 10, HoldTTL: time.Minute})
	h := f.Handler()
	send := func(req replicateReq) replicateResp {
		b, _ := json.Marshal(req)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("POST", "/replicate", bytes.NewReader(b)))
		var rr replicateResp
		_ = json.NewDecoder(rec.Body).Decode(&rr)
		return rr
	}
	op := func(i, ep int64) Op { return Op{Index: i, Epoch: ep, Type: "release", Flight: "F"} }
	send(replicateReq{Epoch: 1, Entries: []Op{op(1, 1), op(2, 1), op(3, 1)}})
	send(replicateReq{Epoch: 2, PrevIndex: 3, PrevEpoch: 1, Entries: []Op{op(4, 2)}})

	// gap: leader thinks we have index 9
	if rr := send(replicateReq{Epoch: 2, PrevIndex: 9, PrevEpoch: 2}); rr.OK || rr.LastIndex != 4 {
		t.Fatalf("gap: %+v", rr)
	}
	// epoch-3 leader whose entry 4 has epoch 3: we must reject and hint before our epoch-2 run
	if rr := send(replicateReq{Epoch: 3, PrevIndex: 4, PrevEpoch: 3}); rr.OK || rr.LastIndex != 3 {
		t.Fatalf("mismatch: %+v", rr)
	}
	// an old epoch-1 leader is fenced
	if rr := send(replicateReq{Epoch: 1, PrevIndex: 4, PrevEpoch: 2}); rr.OK || rr.Epoch != 3 {
		t.Fatalf("stale epoch: %+v", rr)
	}
	// a heartbeat reporting success must not claim our unmatched tail
	if rr := send(replicateReq{Epoch: 3, PrevIndex: 2, PrevEpoch: 1}); !rr.OK || rr.LastIndex != 2 {
		t.Fatalf("heartbeat matched index: %+v", rr)
	}
}

// A leader that cannot reach a majority must not ack. Once it has heard from
// no majority for CheckQuorum it stops taking writes, keeping the unconfirmed
// entry (applied, still replicating). When the followers return, and nobody
// has superseded it, it resumes leading and the entry commits.
func TestLostQuorumStepsDownThenResumes(t *testing.T) {
	g := newGroup(t, 3) // CheckQuorum 400ms
	if _, ok := book(t, g[0].url, "p0"); !ok {
		t.Fatal("first booking failed")
	}
	waitConverged(t, g)
	g[1].sw.down.Store(true)
	g[2].sw.down.Store(true)
	time.Sleep(500 * time.Millisecond) // let the last contact age past CheckQuorum
	before := g[0].node.lastIndex()
	code, r := post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: "p1", IdemKey: "p1|h"})
	if code == 200 && r.OK {
		t.Fatal("hold acknowledged without a majority")
	}
	if li := g[0].node.lastIndex(); li != before+1 {
		t.Fatalf("unconfirmed entry should stay in the log: last_index %d -> %d", before, li)
	}
	g[0].node.mu.Lock()
	role := g[0].node.role
	g[0].node.mu.Unlock()
	if role != "stepped_down" {
		t.Fatalf("role=%s want stepped_down", role)
	}
	if code, _ := post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: "p9", IdemKey: "p9"}); code == 200 {
		t.Fatal("stepped-down leader accepted a new write")
	}
	g[1].sw.down.Store(false)
	g[2].sw.down.Store(false)
	deadline := time.Now().Add(3 * time.Second)
	for {
		g[0].node.mu.Lock()
		g[0].node.maybeResume()
		role = g[0].node.role
		g[0].node.mu.Unlock()
		if role == "leader" || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if role != "leader" {
		t.Fatalf("did not resume after followers returned: role=%s", role)
	}
	// the client's retry now gets its (committed) hold
	code, r = post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: "p1", IdemKey: "p1|h"})
	if code != 200 || !r.OK {
		t.Fatalf("retry after resume: %d %+v", code, r)
	}
	if _, ok := book(t, g[0].url, "p2"); !ok {
		t.Fatal("booking after resume failed")
	}
	waitConverged(t, g)
}

// The coordinator fences a majority before promoting. From that moment the
// old leader, even though it is alive and believes it leads, cannot commit.
func TestFenceBlocksOldLeaderBeforePromotion(t *testing.T) {
	g := newGroup(t, 3)
	if _, ok := book(t, g[0].url, "p0"); !ok {
		t.Fatal("booking failed")
	}
	for _, r := range g[1:] {
		b, _ := json.Marshal(promoteReq{Epoch: 2})
		resp, err := http.Post(r.url+"/fence", "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		var st struct {
			OK    bool  `json:"ok"`
			Epoch int64 `json:"epoch"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		if !st.OK || st.Epoch != 2 {
			t.Fatalf("fence %s: %+v", r.node.cfg.ID, st)
		}
	}
	code, r := post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: "late", IdemKey: "late"})
	if code == 200 && r.OK {
		t.Fatal("old leader committed after a majority was fenced")
	}
	promote(t, g[1], 2, g[0], g[2]) // same epoch as the fence: allowed
	if _, ok := book(t, g[1].url, "p1"); !ok {
		t.Fatal("booking on new leader failed")
	}
	waitConverged(t, g)
	for _, s := range seats(g[0].node) {
		if s.Passenger == "late" {
			t.Fatal("write from the fenced leader survived")
		}
	}
}

// Overload, not failure: followers answer, but slower than the commit timeout.
// The leader must keep leading, must not report the write as done, and must
// answer the client's retry once the write has really committed.
func TestSlowFollowersKeepLeaderAndRetryWaitsForCommit(t *testing.T) {
	g := newGroupOpts(t, 3, time.Minute, 3*time.Second)
	if _, ok := book(t, g[0].url, "p0"); !ok {
		t.Fatal("first booking failed")
	}
	g[1].sw.delay.Store(int64(900 * time.Millisecond))
	g[2].sw.delay.Store(int64(900 * time.Millisecond))
	code, r := post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: "p1", IdemKey: "p1|h"})
	if code != http.StatusServiceUnavailable || r.Status != "commit_pending" {
		t.Fatalf("slow commit: got %d %+v, want 503 commit_pending", code, r)
	}
	g[0].node.mu.Lock()
	role := g[0].node.role
	g[0].node.mu.Unlock()
	if role != "leader" {
		t.Fatalf("leader abdicated over slow acks: role=%s", role)
	}
	g[1].sw.delay.Store(0)
	g[2].sw.delay.Store(0)
	code, r = post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: "p1", IdemKey: "p1|h"})
	if code != 200 || !r.OK {
		t.Fatalf("retry after commit: %d %+v", code, r)
	}
	if !g[0].node.committed(g[0].node.lastIndex()) {
		t.Fatal("retry answered before the entry committed")
	}
	waitConverged(t, g)
	n := 0
	for _, s := range seats(g[2].node) {
		if s.Passenger == "p1" {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("p1 holds %d seats, want exactly 1", n)
	}
}

// A promoted leader's inherited entries are not "committed" until an entry
// of its own epoch (the no-op) commits; then replays of them are allowed.
func TestPromotionNoopCommitsInheritedEntries(t *testing.T) {
	g := newGroup(t, 3)
	if _, ok := book(t, g[0].url, "p0"); !ok {
		t.Fatal("booking failed")
	}
	waitConverged(t, g)
	g[0].sw.down.Store(true)
	promote(t, g[1], 2, g[2], g[0])
	deadline := time.Now().Add(2 * time.Second)
	for !g[1].node.committed(g[1].node.lastIndex()) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !g[1].node.committed(g[1].node.lastIndex()) {
		t.Fatal("new leader never committed its no-op")
	}
	// the original client retries its confirm against the new leader
	code, r := post(t, g[1].url+"/confirm", confirmReq{Flight: "F1", IdemKey: "p0|c"})
	if code != 200 || !r.OK || r.Status != "confirmed" {
		t.Fatalf("replay on new leader: %d %+v", code, r)
	}
}

// Hundreds of holds expiring together must be released in a few batched
// writes, on every replica.
func TestReaperBatchesExpiry(t *testing.T) {
	g := newGroupTTL(t, 3, 300*time.Millisecond)
	const holds = 300 // 15 flights x 20 seats
	for i := 0; i < holds; i++ {
		code, r := post(t, g[0].url+"/hold", holdReq{Flight: fmt.Sprintf("F%d", i/20), Passenger: fmt.Sprintf("p%d", i), IdemKey: fmt.Sprintf("k%d", i)})
		if code != 200 || !r.OK {
			t.Fatalf("hold %d: %d %+v", i, code, r)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && g[0].node.reg.Counter("shard_holds_expired_total", "").Value() < holds {
		time.Sleep(20 * time.Millisecond)
	}
	if v := g[0].node.reg.Counter("shard_holds_expired_total", "").Value(); v != holds {
		t.Fatalf("expired=%d want %d", v, holds)
	}
	// The holds are created over a few hundred ms, so their expiries can land
	// on several reaper ticks and some batches are partial. What matters is
	// that release is batched at all: far fewer writes than one per seat.
	if w := g[0].node.reg.Counter("shard_reaper_writes_total", "").Value(); w > holds/20 {
		t.Fatalf("reaper used %d writes for %d holds; want batching", w, holds)
	}
	waitConverged(t, g)
	for _, r := range g {
		if n := len(seats(r.node)); n != 0 {
			t.Fatalf("%s still has %d non-free seats", r.node.cfg.ID, n)
		}
	}
}

// A client that gives up can release its hold by the hold's idempotency key
// (it may never have seen the hold ID). Releasing a sold seat is a no-op.
func TestReleaseByIdempotencyKey(t *testing.T) {
	g := newGroup(t, 3)
	code, h := post(t, g[0].url+"/hold", holdReq{Flight: "F1", Passenger: "a", IdemKey: "a|F1|hold"})
	if code != 200 || !h.OK {
		t.Fatalf("hold: %d %+v", code, h)
	}
	if _, r := post(t, g[0].url+"/release", releaseReq{Flight: "F1", HoldKey: "a|F1|hold"}); r.Status != "released" {
		t.Fatalf("release: %+v", r)
	}
	if _, r := post(t, g[0].url+"/release", releaseReq{Flight: "F1", HoldKey: "a|F1|hold"}); r.Status != "not_held" {
		t.Fatalf("second release: %+v", r)
	}
	b, ok := book(t, g[0].url, "b")
	if !ok {
		t.Fatal("booking b failed")
	}
	if _, r := post(t, g[0].url+"/release", releaseReq{Flight: "F1", HoldID: b.HoldID}); r.Status != "not_held" {
		t.Fatalf("release of a sold seat: %+v", r)
	}
	waitConverged(t, g)
	got := seats(g[2].node)
	if len(got) != 1 || got[0].Status != "sold" || got[0].Passenger != "b" {
		t.Fatalf("follower state %+v, want only b's sold seat", got)
	}
}

// A request whose caller's deadline passes while it waits for the shard lock
// is skipped: no seat is taken and nothing is written.
func TestDeadlineDroppedWhileQueued(t *testing.T) {
	g := newGroup(t, 3)
	n := g[0].node
	before := n.lastIndex()
	n.mu.Lock()
	type res struct {
		code int
		r    Result
	}
	ch := make(chan res, 1)
	go func() {
		b, _ := json.Marshal(holdReq{Flight: "F1", Passenger: "late", IdemKey: "late"})
		req, _ := http.NewRequest("POST", g[0].url+"/hold", bytes.NewReader(b))
		req.Header.Set(TimeoutHeader, "20")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			ch <- res{}
			return
		}
		defer resp.Body.Close()
		var r Result
		_ = json.NewDecoder(resp.Body).Decode(&r)
		ch <- res{resp.StatusCode, r}
	}()
	time.Sleep(100 * time.Millisecond)
	n.mu.Unlock()
	out := <-ch
	if out.code != http.StatusGatewayTimeout || out.r.Status != "deadline_exceeded" {
		t.Fatalf("got %d %+v, want 504 deadline_exceeded", out.code, out.r)
	}
	if li := n.lastIndex(); li != before {
		t.Fatalf("log grew %d -> %d for a dropped request", before, li)
	}
	if v := n.reg.Counter("shard_deadline_dropped_total", "").Value(); v != 1 {
		t.Fatalf("deadline_dropped=%d want 1", v)
	}
	// with time to spare the same request succeeds
	b, _ := json.Marshal(holdReq{Flight: "F1", Passenger: "ok", IdemKey: "ok"})
	req, _ := http.NewRequest("POST", g[0].url+"/hold", bytes.NewReader(b))
	req.Header.Set(TimeoutHeader, "2000")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("timely request failed: %v %v", err, resp)
	}
	resp.Body.Close()
}

// An idle leader keeps sending heartbeats, so check-quorum does not treat a
// quiet shard as one that has lost its majority.
func TestIdleLeaderKeepsQuorumContact(t *testing.T) {
	g := newGroup(t, 3) // CheckQuorum 400ms
	if _, ok := book(t, g[0].url, "p0"); !ok {
		t.Fatal("booking failed")
	}
	waitConverged(t, g)
	time.Sleep(1200 * time.Millisecond) // three CheckQuorum windows with no writes
	if !g[0].node.quorumContact() {
		t.Fatal("idle leader lost quorum contact")
	}
}

// /status must answer while a write holds n.mu, or the coordinator's short
// heartbeat times out and fails over a leader that is only busy.
func TestStatusAnswersWhileLockHeld(t *testing.T) {
	g := newGroup(t, 3)
	g[0].node.mu.Lock()
	defer g[0].node.mu.Unlock()
	c := &http.Client{Timeout: 200 * time.Millisecond}
	resp, err := c.Get(g[0].url + "/status")
	if err != nil {
		t.Fatalf("status blocked behind the write lock: %v", err)
	}
	defer resp.Body.Close()
	var st struct{ Role string }
	_ = json.NewDecoder(resp.Body).Decode(&st)
	if st.Role != "leader" {
		t.Fatalf("role=%q want leader", st.Role)
	}
}
