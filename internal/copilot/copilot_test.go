package copilot

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

// The example request from the AWS SigV4 documentation (IAM ListUsers).
func TestSignV4MatchesAWSExample(t *testing.T) {
	req, _ := http.NewRequest("GET", "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08", nil)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
	now, _ := time.Parse("20060102T150405Z", "20150830T123600Z")
	signV4(req, nil, "us-east-1", "iam", "AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "", now)
	want := "Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
	if got := req.Header.Get("Authorization"); !strings.HasSuffix(got, want) {
		t.Fatalf("authorization = %s", got)
	}
}

// Bedrock model ids contain ':'; the canonical path must be encoded twice.
func TestSignV4DoubleEncodesPath(t *testing.T) {
	if got := awsEscape("anthropic.claude-x-v1%3A0"); got != "anthropic.claude-x-v1%253A0" {
		t.Fatal(got)
	}
}

type fixed struct {
	text string
	in   int
}

func (f fixed) Name() string { return "fixed" }
func (f fixed) Complete(context.Context, string, string, int) (string, int, int, error) {
	return f.text, f.in, 50, nil
}

func failoverDigest() Digest {
	d := Digest{Shards: 2, PerShard: []ShardSeries{
		{Shard: 0, ReqShare: 0.5, OK: []float64{40, 40}, Shed429: []float64{0, 0}, Err5xx: []float64{0, 0}},
		{Shard: 1, ReqShare: 0.5, OK: []float64{40, 30}, Shed429: []float64{0, 0}, Err5xx: []float64{0, 2}},
	}}
	d.Events = []DigestEvent{{T: 10, Shard: 1, Kind: "leader_suspected"}, {T: 10.3, Shard: 1, Kind: "leader_promoted"}}
	return d
}

func TestRulesSeeFailoverAndQuorumLoss(t *testing.T) {
	r := Rules(failoverDigest())
	if strings.Join(r.Conditions, ",") != Failover || len(r.Shards) != 1 || r.Shards[0] != 1 {
		t.Fatalf("got %+v", r)
	}
	d := failoverDigest()
	d.Events = []DigestEvent{{T: 10, Shard: 1, Kind: "leader_suspected"}, {T: 10.4, Shard: 1, Kind: "failover_failed"}}
	d.PerShard[1].DownNow = true
	r = Rules(d)
	if strings.Join(r.Conditions, ",") != QuorumLoss || r.Severity != "critical" || r.Actions[0] != ActRestore {
		t.Fatalf("got %+v", r)
	}
}

// A hung model must not hold the answer past the timeout, and the answer
// must still come (from the rules).
func TestTimeoutFallsBackToRules(t *testing.T) {
	cp := &Copilot{Model: Broken{Delay: time.Hour}, Timeout: 50 * time.Millisecond}
	start := time.Now()
	r := cp.Analyze(context.Background(), failoverDigest())
	if el := time.Since(start); el > 500*time.Millisecond {
		t.Fatalf("took %v", el)
	}
	if r.Source != "rules" || r.FallbackReason != "model timeout" || r.Conditions[0] != Failover {
		t.Fatalf("got %+v", r)
	}
}

func TestInvalidAnswersFallBack(t *testing.T) {
	for _, text := range []string{
		"I think shard 1 had a problem.",
		`{"conditions":["meltdown"],"affected_shards":[1],"severity":"warning","summary":"x","actions":["none"]}`,
		`{"conditions":["leader_failover"],"affected_shards":[1],"severity":"warning","summary":"x","actions":["reboot_everything"]}`,
	} {
		cp := &Copilot{Model: fixed{text: text}, Timeout: time.Second}
		if r := cp.Analyze(context.Background(), failoverDigest()); r.Source != "rules" {
			t.Fatalf("%q accepted: %+v", text, r)
		}
	}
	cp := &Copilot{Model: fixed{text: "```json\n" + `{"conditions":["leader_failover"],"affected_shards":[1],"severity":"warning","summary":"Shard 1 failed over in 300 ms.","actions":["replace_failed_replica"]}` + "\n```", in: 1000},
		Timeout: time.Second, InPerMTok: 1, OutPerMTok: 5}
	r := cp.Analyze(context.Background(), failoverDigest())
	if r.Source != "llm" || r.Conditions[0] != Failover || r.CostUSD != 0.00125 {
		t.Fatalf("got %+v", r)
	}
}

func TestBudgetStopsModelCalls(t *testing.T) {
	ok := `{"conditions":[],"affected_shards":[],"severity":"info","summary":"healthy","actions":["none"]}`
	cp := &Copilot{Model: fixed{text: ok, in: 1_000_000}, Timeout: time.Second, InPerMTok: 1, BudgetUSD: 1}
	if r := cp.Analyze(context.Background(), failoverDigest()); r.Source != "llm" {
		t.Fatalf("first call: %+v", r)
	}
	if r := cp.Analyze(context.Background(), failoverDigest()); r.FallbackReason != "budget exhausted" {
		t.Fatalf("second call: %+v", r)
	}
}
