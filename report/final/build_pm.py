"""Build the project-management write-up: report/final/SkyReroute_Project_Management.pdf"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import Doc, OUTDIR

d = Doc(os.path.join(OUTDIR, "SkyReroute_Project_Management.pdf"), "SkyReroute: Project Management",
        "SkyReroute · CS6650 Final Project · Project Management")
P, H1, H2 = d.P, d.H1, d.H2

d.story += []
P("SkyReroute: Project Management", "title")
P("How we went from the HW9 design to the final system · Ankit Baral and Soham Santra · December 2026", "sub")
d.space(6)

H1("1. How we broke the problem down")
P("We started from the three ways airline booking systems fail during a mass cancellation, and gave each one a component, an "
  "owner and an experiment that would prove or disprove our fix. Each of us was also the <b>secondary owner</b> (reviewer and "
  "backup) of the other's components, and every change to the other person's code went through a pull request.")
d.table([["Failure mode", "What we built", "Owner (reviewer)", "Experiments"],
         ["<b>Overselling</b>: replicas disagree on who owns a seat",
          "Sharded seat inventory; one leader per shard; majority-acknowledged replicated log; seat holds with TTL; idempotency cache; epoch fencing and fence-then-promote failover; old-leader rejoin",
          "Soham (Ankit)", "E3 contention, E4 failover, E4b rejoin, E7 worst case"],
         ["<b>Collapse</b>: queues and retries push the core past capacity",
          "Gateway with flight→shard routing and a priority waiting room; deadline propagation; batched hold expiry; client with idempotent retries and jittered backoff",
          "Ankit (Soham)", "E1 scaling, E2 surge, E7"],
         ["<b>Unfairness</b>: the fastest refresher wins",
          "Cancellation event stream with consumer groups; priority rebooking engine; notifications as a consumer",
          "Ankit (Soham)", "E5 fairness"],
         ["<b>Operating it</b>: seeing and explaining an incident",
          "Prometheus metrics on every process, trace ids, failover events; Prometheus + Grafana stack; Disruption Copilot (LLM with rule fallback); AWS multi-AZ bench",
          "Ankit (Soham)", "E6 Copilot, all AWS runs"]],
        [1.55, 3.0, 1.0, 1.55])

H1("2. Timeline: plan vs. what happened")
d.table([["Dates", "HW9 plan", "What actually happened", "Who"],
         ["Nov 4–15", "Proposal for 3 people", "Team went from three to two. We re-scoped: Raft replaced by majority replication + fencing, notification service folded into the event stream, combined worst-case run made a stretch goal.", "Both"],
         ["Nov 16–22", "Local prototype; E1–E5", "Done on plan. Go, standard library only, one binary (shard / gateway / bench). E1–E5 ran locally with up to 25 processes. HW9 report built from the result JSON.", "Ankit: gateway, waiting room, event log, rebooking, bench, plots, report. Soham: replica, replication, fencing, failover audit"],
         ["Nov 23–29", "etcd leader election; rejoin; deadlines; observability stack", "Soham built old-leader rejoin and log truncation, and found that the prototype's failover was unsafe with a <i>slow</i> (not dead) leader. Instead of etcd he moved safety into the replicas (fence-then-promote; Section 4).", "Soham (PR #2, opened Dec 1)"],
         ["Nov 30–Dec 6", "AWS deployment (Terraform, ALB, Kinesis); E1/E2/E5 on AWS", "Soham fixed the E2 hold-expiry relapse, added deadline propagation and check-quorum (PR #3). The AWS deployment slipped to Dec 12.", "Soham (PR #3)"],
         ["Dec 12", "Combined run, report, demo", "Ankit reviewed PRs #2 and #3 and fixed what the review found (idle heartbeats, a /status lock stall, a release error path), merged them, and built the multi-host bench (<font face='Courier'>skyreroute agent</font> + <font face='Courier'>deploy/aws-bench.sh</font>). Full suite on AWS: 8 × c5.large over 3 AZs, ~$0.30.", "Ankit"],
         ["Dec 12–13", "", "Soham ran E7 (hot spot + surge + frozen leader + abandoned holds at once), a second independent AWS run, and wrote the inventory/resilience report sections (PR #4). Ankit built the Copilot and its evaluation (E6: 33 staged incidents, dev/test split), verified the Prometheus/Grafana stack with a scripted demo, and built the final reports and slides.", "Soham (PR #4), Ankit"]],
        [0.75, 1.45, 3.65, 1.25])

H1("3. Who worked on what")
d.table([["", "Ankit Baral", "Soham Santra"],
         ["Code", "Gateway (routing, waiting room, failure detector), client library, event stream, rebooking engine, metrics library, bench harness and E1/E2/E5, multi-host agent and AWS script, Disruption Copilot (collector, rules, Bedrock/Anthropic clients, evaluation), demo mode, Prometheus/Grafana config, analysis and report scripts",
          "Shard replica (state machine, replicated log, holds, reaper, idempotency), epoch fencing, fence-then-promote, log matching and truncation, check-quorum, commit_pending, batched reaper, deadline handling in the shard, E3/E4/E4b/E7 harnesses, unit tests for the replication rules"],
         ["Experiments", "E1, E2, E5, E6; both AWS deployments' tooling; first AWS run", "E3, E4, E4b, E7; second AWS run"],
         ["Review", "Reviewed PRs #2, #3, #4; fixed review findings on #3", "Reviewer of the gateway, the Copilot and the AWS tooling"],
         ["Writing", "HW9 report build; final experiments report (E1, E2, E5, E6, setup); this document; slides", "Design note on fencing vs. etcd; E3, E4, E4b, E7 sections"]],
        [0.85, 3.1, 3.15])

H1("4. Design changes, and why")
d.table([["Planned (HW9)", "Final", "Why we changed"],
         ["Leased leader election in etcd", "Fence-then-promote: the gateway detects, the replicas enforce (epochs as Raft terms, majority fence, most up-to-date replica wins, no-op on promotion)",
          "Same safety for our failure model, measured (0 stale writes acknowledged out of ~64k on AWS); failover in ~250 ms instead of a multi-second lease; no second cluster to run. Cost: the gateway is still a single coordinator (documented)."],
         ["Terraform + ALB + Kinesis/MSK on AWS", "One script (<font face='Courier'>deploy/aws-bench.sh</font>) that starts 8 EC2 instances over 3 AZs, runs the suite from a separate load-generator host and tears everything down",
          "The experiments need process-level fault injection (SIGKILL/SIGSTOP of one replica), which the agent gives us directly. Learner Lab limits instance types and roles; a script that always tears down kept the first full run to about $0.30."],
         ["OpenTelemetry → Jaeger tracing; k6 load scripts", "Trace ids stamped by the gateway and forwarded to shards; Prometheus + Grafana dashboard; our own open-loop Go load generator",
          "E2 and E7 need exact open-loop arrival schedules and per-request outcomes for the audits, which k6 does not give us easily. Tracing across 13 processes was less useful than per-shard metrics and failover events, so we cut it."],
         ["Copilot reads metrics and suggests waiting-room settings", "Copilot reads a compact metrics digest and the failover events, returns conditions, affected shards and actions from a fixed list; deterministic rules as fallback",
          "Fixed enums make the answer checkable, so we could score it on labelled incidents (E6) and fall back safely when the model is slow or wrong."]],
        [1.5, 2.6, 3.0])

H1("5. Problems we ran into")
d.bullets([
    "<b>Deadlock in generated code (Nov).</b> The first replication sender took the shard lock the leader holds while waiting for acks. Found in review; fixed with lock-free epoch reads. It set our rule that every change is reviewed by the other person and run under <font face='Courier'>go test -race</font>.",
    "<b>Unsafe failover with a slow leader (late Nov).</b> A frozen leader that came back could still commit with one follower while the gateway promoted the other. This is what turned the etcd plan into fence-then-promote, and it produced E4b.",
    "<b>Surge recovered, then collapsed again (E2).</b> On the laptop the system recovered from the surge and relapsed 20 s later when thousands of orphaned holds expired at once. Fixed by batching expiry (128 seats per log entry, rate-limited) and by not abdicating leadership over slow acks.",
    "<b>Review findings on PR #3.</b> An idle leader sent no heartbeats, so check-quorum stepped it down on a quiet shard; <font face='Courier'>/status</font> could stall behind the main lock and trigger a false failover; <font face='Courier'>/release</font> swallowed an error. All three got tests.",
    "<b>Laptop limits.</b> The no-admission surge ran out of ephemeral ports on one machine, which capped arrivals. Moving the load generator to its own EC2 host removed it.",
    "<b>Environment friction.</b> Learner Lab allows only *.large instances; macOS bash 3.2 split an inline JSON argument in the AWS script; a reaper test was flaky under <font face='Courier'>-race</font>. Each cost an hour or two.",
    "<b>Bedrock blocked (Dec 13).</b> The Copilot was designed for Claude on Bedrock, but our Learner Lab role cannot invoke any Bedrock model. Because the Copilot talks to models through a small interface with a timeout and a rule fallback, we swapped in a 4-bit 3B open model served locally (OpenAI-compatible API) and reported that limitation in E6.",
    "<b>Schedule.</b> The AWS and observability work slipped by about a week. We cut Kinesis, Terraform and Jaeger rather than the experiments, and kept the combined worst-case run, which we had marked as a stretch goal.",
])

H1("6. How we worked")
d.bullets([
    "<b>Repository:</b> one shared repo; each feature on a branch with a pull request (#1–#4 and later), squash-merged with a written summary. Issues track the final-phase work.",
    "<b>Evidence rule:</b> every number in a report is read from a JSON file in <font face='Courier'>results/</font> by a script; nothing is typed in by hand. Raw results and the code that produced them are committed together.",
    "<b>Communication:</b> a team chat for day-to-day coordination; design decisions written into PR descriptions and the report.",
    "<b>Cost control on AWS:</b> every instance shuts itself down after 3 hours and <font face='Courier'>aws-bench.sh down</font> deletes everything by tag; the first full suite cost about $0.30.",
])
d.build()
print("wrote", d.out)
