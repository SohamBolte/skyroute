# SkyRoute

**A seat-booking and rebooking service built to survive an airline meltdown.**

An airline can cancel hundreds of flights at once: Southwest in December 2022, or Delta after the CrowdStrike outage in July 2024. When that happens, booking systems fail exactly when people need them most. Thousands of stranded passengers all retry within the same few minutes, and three things go wrong:

- **Overselling.** Replicas disagree about who owns a seat, so one seat gets sold twice.
- **Collapse.** Queues and retries push the core past capacity, so throughput *falls* as load rises.
- **Unfairness.** Whoever refreshes fastest gets the scarce seats, not whoever needs them most.

SkyRoute treats that disruption as the main design case, not an edge case. Every failure mode is measured on AWS, with each shard's replicas spread across three availability zones.

Built by Soham Santra and Ankit Baral.

## Architecture

```
 clients ──► gateway ──► shard 0: leader + 2 followers   (majority-acknowledged replicated log)
            │ routing     shard 1: leader + 2 followers
            │ waiting room ...
            │ failure detector ── fence a majority at epoch+1 ──► promote the most up-to-date follower
            └─ /metrics /events /topology ──► Disruption Copilot (read-only) ──► "what is wrong, what to do"
 cancellation stream ──► priority rebooking engine ──► notifications
```

- **Inventory core** (`internal/shard`). Seats are sharded by flight, and each shard has three replicas.
  - One leader takes writes and acknowledges a write only once a majority has stored it.
  - Log entries are deterministic effects, and followers use Raft-style log matching (`prev_index` / `prev_epoch`) to stay in step.
  - Seat holds carry a TTL. A rate-limited reaper releases expired holds in batches of up to 128 seats per log entry, so cleanup can never use up a shard's write capacity.
  - The idempotency cache is part of the replicated state, so a client retry, even one that lands on a new leader after failover, returns the original answer. A retry is answered only once the original write has committed.
  - Check-quorum: a leader stops taking writes if it can't reach a majority for 3 s.
  - A `naive` mode (any replica writes, gossip, last-writer-wins) serves as the baseline for comparison.
- **Fence-then-promote failover.**
  - The gateway sends a heartbeat to each leader every 100 ms. After 3 misses it asks every replica to adopt epoch+1.
  - A replica grants only a strictly higher epoch, so each epoch is granted at most once, like a vote.
  - With a fenced majority, the gateway promotes the most up-to-date replica, which then commits a no-op.
  - A deposed leader, even one that was only paused, can never reach a majority again. When it wakes, it truncates its uncommitted tail and rejoins as a follower. Without a fenced majority, the shard stays unavailable rather than risk losing a booking.
- **Gateway** (`internal/gateway`).
  - Routes each flight to its shard.
  - Runs a priority waiting room per shard that caps in-flight work and sheds excess load early with a 429.
  - Propagates deadlines (`X-Request-Timeout-Ms`) so shards skip work for clients that have already given up, and stamps trace IDs on requests.
- **Client** (`internal/client`). Idempotency keys, plus capped exponential backoff with full jitter.
- **Disruption path.** An event stream with consumer groups (`internal/eventlog`) feeds a priority rebooking engine (`internal/rebook`).
- **Disruption Copilot** (`internal/copilot`).
  - A read-only side process. It turns the last 30 s of metrics and failover events into a ~3.6 KB digest.
  - It asks an LLM (Bedrock, Anthropic, or any OpenAI-compatible server) for conditions, affected shards and actions, chosen from fixed lists so every answer can be checked.
  - If the model is slow, returns an invalid answer, or runs over budget, deterministic rules answer instead. The Copilot is never on the booking path.
- **Observability.** Every process exposes Prometheus metrics. A Prometheus + Grafana stack and dashboard are in `deploy/observability`.
- **Bench** (`internal/bench`).
  - Starts real multi-process clusters, locally or across EC2 hosts through `skyreroute agent`.
  - Generates open-loop or closed-loop load.
  - Injects faults: SIGKILL, SIGSTOP/SIGCONT, and restarts.
  - Audits every acknowledged booking afterwards for lost writes, double sales and replica divergence.

One Go binary, standard library only.

## Results

These come from AWS: 8 × c5.large in us-west-2, each shard's replicas in 3 AZs, and a separate load-generator host. The two independent runs agree within about 3%.

| Experiment | Result |
|---|---|
| Scaling | 87 → 661 bookings/s from 1 to 8 shards (95% of linear). A hot spot stays at one shard's capacity |
| Cancellation surge (3×) | With the waiting room: 0 timeouts, healthy 4 s after the surge. Without it: ~58k timeouts and 18 s to recover |
| Contention | 0 seats sold twice in 10 trials. The any-replica baseline sold 129–158 seats twice per trial |
| Leader crash | New leader in 252–276 ms; client gap under 0.35 s; 0 of ~50k acknowledged bookings lost |
| Paused (stale) leader | 0 of ~64k writes sent directly to a resumed old leader were acknowledged. With 2 of 3 replicas down, promotion is refused |
| Priority rebooking | Top-priority passengers 100% rebooked same-day, vs. ~39% first-come-first-served |
| Copilot | On 33 labelled incidents: rules 100% exact; a local 3B LLM 30% (p50 12.7 s). A hung model falls back within the timeout, and polling 10×/s left booking p99 unchanged |
| Everything at once | Hot spot + 2× surge + paused leader: still 0 lost and 0 double-sold. Top-priority surge success stays ~48%, because one leader owns each hot flight; splitting hot flights across leaders is the next step |

Every replicated write includes a **simulated 5 ms durable-write delay**, so absolute capacity reflects that delay, not the hardware. The comparisons are what matter.

Detailed write-ups, including the reasoning behind fence-then-promote and each experiment's setup and limitations, are in [`report/final/`](report/final/).

## Running it

```sh
go build -o bin/skyreroute ./cmd/skyreroute
go test -race ./...
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

./bin/skyreroute bench all -results results            # full local suite (~15 min, ports 7100–7300)
./bin/skyreroute bench scaling|surge|contention|failover|rejoin|fairness|worstcase [-quick]
.venv/bin/python analysis/plots.py results figures      # figures + results/summary.json
.venv/bin/python analysis/worstcase.py results/aws-final figures/aws-final
```

`surge`, `failover`, `rejoin`, `worstcase` and `incidents` read capacity from `<results>/scaling.json`, so run `scaling` first.

**Copilot**

```sh
./bin/skyreroute bench incidents -results results/copilot          # stage 33 labelled incidents (~20 min)
./bin/skyreroute bench copilot-overhead -results results/copilot   # booking latency with and without the copilot
./bin/skyreroute copilot eval -backend rules  -out results/copilot/eval_rules.json
./bin/skyreroute copilot eval -backend broken -timeout 2s -out results/copilot/eval_broken.json   # model outage
# any OpenAI-compatible model server, e.g. a local one:
#   pip install mlx-lm && mlx_lm.server --model mlx-community/Qwen2.5-3B-Instruct-4bit --port 8080
./bin/skyreroute copilot eval -backend openai -base-url http://127.0.0.1:8080 -model mlx-community/Qwen2.5-3B-Instruct-4bit -timeout 60s -max-tokens 500 -in-price 0 -out-price 0 -out results/copilot/eval_llm.json
# or: -backend bedrock -model <bedrock model or inference-profile id>   |   -backend anthropic -model <model> (ANTHROPIC_API_KEY)
./bin/skyreroute copilot watch -gateway http://127.0.0.1:7100      # live, one JSON report every 5 s
```

**Demo with dashboards**

```sh
./bin/skyreroute bench demo                                   # 4-shard cluster: surge at 30 s, leader crash at 70 s, paused leader at 100 s
docker compose -f deploy/observability/docker-compose.yml up -d   # Grafana on http://localhost:3000 (dashboard "SkyReroute")
./bin/skyreroute copilot watch
```

**AWS**

`deploy/aws-bench.sh up | run [exp] | status | fetch | down` uses whatever AWS credentials are in the environment. It brings up 6 shard hosts (two per AZ across `us-west-2a/b/c`), a gateway host and a load-generator host, all `c5.large`. The load generator runs `skyreroute bench ... -shard-hosts ... -gateway-host ...` and controls processes on the other hosts through `skyreroute agent`. `OUT=<dir>` keeps a run apart from the others. Every instance terminates itself after 3 hours, and `down` deletes everything by tag. A full suite takes about 13 minutes and costs about $0.30.

## Repository map

| Path | What |
|---|---|
| `internal/shard` | Replica: seat state machine, replicated log, fencing, rejoin, reaper, idempotency |
| `internal/gateway` | Routing, waiting room, failure detector and fence-then-promote, `/metrics`, `/events`, `/topology` |
| `internal/copilot` | Metrics digest, rule fallback, Bedrock (SigV4, stdlib), Anthropic and OpenAI-compatible clients, evaluation |
| `internal/bench` | Cluster launcher (local and multi-host), experiments, incident staging, demo |
| `deploy/` | `aws-bench.sh`; `observability/` (Prometheus, Grafana, dashboard) |
| `results/` | Raw JSON for every run: `aws/` and `aws-final/` are two independent AWS runs, `copilot/` the Copilot evaluation |
| `figures/` | Plots generated from `results/` |
| `report/` | Design and experiment write-ups; every number in them is read from `results/` by the build scripts |

## Limitations

- The gateway is the only failover coordinator. If it is down, no failover happens, though no split brain can happen either.
- Only process faults (crashes and pauses) were tested, not network partitions.
- Storage durability is simulated with a fixed delay, not a real disk.
- A single hot flight is bounded by one leader's throughput.
