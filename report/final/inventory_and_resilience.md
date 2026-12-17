# SkyReroute final report: inventory core and resilience sections

Author: Soham Santra. Reviewer: Ankit Baral.

These sections are written to drop into the final report. Every number comes from a JSON file in the repo; the source file is named under each table. **AWS** means the Dec 12 run in `results/aws/` (8 × c5.large in us-west-2, each shard's three replicas in three different AZs, code at the merge of #3). **AWS run 2** is a second, independent full-suite run later the same day on fresh instances in `results/aws-final/` (same layout, this branch's code), which also includes E7. **Local** means a laptop run of the same code in `results/after-fixes/`. Both runs keep the 5 ms simulated commit delay per replicated write, so absolute throughput is set by that delay, not by the hardware.

---

## Design note: why we used fence-then-promote instead of etcd

**What the HW9 plan said.** Our HW9 timeline planned to "replace gateway-driven election with leased leader election (etcd)". The worry was that the first prototype's failover was unsafe: the gateway promoted a follower, but nothing stopped the old leader from carrying on if it was only slow or partitioned rather than dead.

**What we built instead.** We kept the gateway as the coordinator that *notices* a failure, and moved the *safety* into the replicas themselves, using the same rules Raft uses:

1. **Epochs work like Raft terms.** Every log entry records the epoch it was written in. A replica rejects any write from an epoch older than its own.
2. **Fence first, then promote.** Before promoting anyone, the gateway sends `/fence(epoch+1)` to all replicas of the shard in parallel. A replica accepts only if the new epoch is strictly higher than its own (so it grants each epoch at most once, like a Raft vote), steps down, and replies with its last log epoch and index. The gateway needs a **majority** of replies; without one it refuses to fail over (`failover_failed`) and the shard stops taking writes.
3. **Promote the most up-to-date replica** (highest last epoch, then highest last index), as Raft's election restriction does. The new leader immediately commits a no-op in its own epoch, so older entries become committed through it.
4. **A write is acknowledged only once a majority stores it in the current epoch.** A deposed leader cannot reach a majority, because a majority has already promised the higher epoch. So even if it wakes up still believing it is leader, it cannot acknowledge anything.
5. **Log matching and rejoin.** Replication carries `prev_index` and `prev_epoch`. A follower whose log disagrees truncates its divergent tail and rebuilds its seat state from the log; the old leader rejoins as a follower this way.
6. **Check-quorum.** A leader that has not heard from a majority for 3 s stops accepting writes, and resumes on its own once it has contact again.

**Why this instead of etcd.**

- **Same safety for our failure model.** What etcd would have given us is "at most one leader can commit in any epoch". Majority fencing gives that directly, and we measured it: on AWS, a frozen-then-resumed old leader acknowledged **0 of 36,688** writes sent straight to it (E4b below), and a shard with two of three replicas dead refused promotion every time instead of promoting an unsafe replica.
- **Faster failover.** etcd leases need a TTL of at least a few seconds to avoid false failovers. Our heartbeat detector promotes in about **250 ms** on AWS, and the fencing step is what makes a fast (and therefore sometimes wrong) suspicion safe.
- **Less to run.** etcd is another 3-node cluster to deploy, monitor and keep alive, and its availability would sit in front of every failover. With two people that time went into the expiry-storm and deadline fixes instead.

**What we gave up.** The gateway is still the only coordinator. If the gateway itself is down, no failover happens until it comes back: shards stay *safe* (no split brain, because the rules above live in the replicas) but a shard whose leader dies during that time is unavailable. Because a replica grants each epoch only once, two coordinators racing would not both win a majority, but we deployed and tested only one. Removing this single point of failure (several gateways, or a Raft group for the coordinator) remains future work.

---

## E3: Consistency under contention

**Question.** Is a seat ever sold to two people, and do abandoned holds return to inventory?

**Set-up.** One shard, 4 flights × 50 seats = 200 seats. 1,500 passengers are released at the same instant; 20% of them walk away after taking a hold (2 s hold TTL). After the holds expire, 300 more passengers arrive. Then the client's ledger of acknowledged bookings is compared with every replica's state. We compare SkyReroute (leader + majority acknowledgement) with a Dynamo-style baseline (any replica takes writes, gossip, last-writer-wins). 5 trials per mode.

| Per trial (range over 5 trials) | Naive (any replica, gossip, LWW) | SkyReroute |
|---|---|---|
| Seats available | 200 | 200 |
| Bookings acknowledged | 341–399 | **200** |
| **Seats sold to two or more passengers** | **129–158** | **0** |
| Oversold (acknowledged − seats) | 141–199 | 0 |
| Seats where replicas disagree at the end | 79–100 | 0 |
| Abandoned holds → resold to the second wave | 107–130 → 129–206 | 34–53 → 34–53 (every one) |
| Final state on the leader: sold / still held | 197–199 / 1–3 | 200 / 0 |

*Source: `results/aws/contention.json` (AWS). AWS run 2 (`results/aws-final/contention.json`) reproduces it: naive 135–152 double-sold per trial, SkyReroute 0 double-sold, 0 divergent, exactly 200 acknowledged, every abandoned hold resold. The local regression run in `results/after-fixes/contention.json` gives the same result: 0 double-sold in 5 of 5 trials, every abandoned hold resold.*

**Result.** On AWS, with replicas in three AZs, SkyReroute acknowledged exactly 200 bookings for 200 seats, sold no seat twice, and all three replicas ended in identical states. Every abandoned hold expired and was resold, so no seat was lost. The baseline acknowledged up to twice as many bookings as there are seats: two replicas regularly chose the same seat before gossip reached them, and last-writer-wins then silently took the seat away from one of the two passengers who had been told they had it. Its replicas also disagreed about 79–100 seats at the end, and a few seats stayed stuck as "held" because a release and a hold were applied in different orders on different replicas.

**Takeaway.** For seat ownership, choosing availability over consistency is not a small risk: under contention it oversells on every run. The cost of our choice shows up in E1 instead: every write waits for a majority, and one leader per shard caps per-shard throughput.

---

## E4: Leader crash under load

**Question.** When a shard leader crashes mid-load, how fast does the system recover, and is any booking lost or duplicated?

**Set-up.** 4 shards, open-loop load at 0.5× measured capacity for 30 s. At 10 s the shard-0 leader is killed with SIGKILL. Clients use a 1 s timeout, up to 12 attempts with jittered backoff, and the same idempotency key on every retry. After the run every acknowledged booking is checked against the current leaders. 5 trials.

| | AWS (3 AZs) |
|---|---|
| Crash detected after | 250–273 ms |
| Follower fenced and promoted after | 252–276 ms |
| Longest client-visible gap on shard 0 | 280–332 ms |
| Bookings acknowledged (per trial) | 4,976 |
| **Lost / seats sold twice / passengers with two seats** | **0 / 0 / 0** |
| Clients that gave up | 0 |

*Source: `results/aws/failover.json`. Figure: `figures/aws/e4_failover.png`. AWS run 2 (`results/aws-final/failover.json`): detection 250 ms, promotion 253 ms, gap 283–310 ms, 5,019 acknowledged per trial, 0 lost / 0 double / 0 duplicate, 0 gave up. The local run after the fixes promotes in 253–256 ms with 0 lost (`results/after-fixes/failover.json.gz`).*

**Result.** Detection takes three missed 100 ms heartbeats, and fencing plus promotion adds only 2–3 ms on top, because the gateway fences all replicas in parallel and decides as soon as a majority answers. Clients saw at most a third of a second without a successful booking on shard 0, and since that is well under their retry budget, none of them gave up. The other three shards were not affected. Retries after the crash reuse their idempotency keys, so a booking the old leader had committed but not yet answered is replayed from the replicated idempotency cache instead of taking a second seat (one such replay happened on AWS). A replay is only answered once the original entry is committed on a majority, so a client is never told "booked" for a write that a failover could still erase.

**What changed since HW9.** The HW9 version promoted without fencing. While building the rejoin experiment we found that a slow (not dead) old leader could still commit with one follower while the gateway promoted the other, which could lose a booking. Fence-then-promote closes that hole, and E4b tests it directly.

---

## E4b: Old-leader rejoin and quorum loss

**Question.** E4 covers a clean crash. What about the harder cases: a leader that is frozen and comes back still believing it is leader, a crashed leader that restarts empty, and a shard that loses two of its three replicas?

**Set-up.** 4 shards, 0.5× capacity open-loop load for 25 s, fault on shard 0 at 8 s, 3 trials per scenario.

- **pause_resume:** SIGSTOP the leader (alive but silent, like a long GC pause or a network partition). The gateway promotes a follower. 3 s later, SIGCONT the old leader: it wakes up still at the old epoch and still calling itself leader. For 1.5 s we then send holds **straight to it**, bypassing the gateway, as a confused client or a stale route would.
- **kill_restart:** SIGKILL the leader, then 3 s later restart it with an empty memory. It must catch up from the new leader.
- **two_down:** SIGKILL the leader and one follower. Only 1 of 3 replicas is left, so the shard must refuse to promote it.

| | pause_resume | kill_restart | two_down |
|---|---|---|---|
| Follower promoted after | 353–356 ms | 252–253 ms | refused (68–69 attempts, all refused) |
| Writes sent directly to the old leader / acknowledged | 8,209–19,597 / **0** | — | — |
| Old leader caught up as a follower after | 46–800 ms | 53 ms | — |
| Shard-0 bookings acknowledged after quorum loss | — | — | **0** |
| Other shards' bookings after the fault | ~2,050–2,100 | ~2,090–2,115 | ~2,050–2,130 |
| Lost / sold twice / two seats / replicas disagreeing | **0 / 0 / 0 / 0** | **0 / 0 / 0 / 0** | 0 / 0 / 0 / — |

*Source: `results/aws/rejoin.json`. AWS run 2 (`results/aws-final/rejoin.json`) reproduces every row: 0 of 27,614 stale-leader writes acknowledged, promotion 353–392 ms (pause) and 253 ms (crash), catch-up 778–782 ms and 54 ms, two_down refused 67–68 times with 0 shard-0 acknowledgements, and 0 lost / double / duplicate / divergent. Local: `results/after-fixes/rejoin.json` (0 of ~17k stale writes acknowledged).*

**Result.** All 36,688 writes sent to the stale leader on AWS were refused: it could not reach a majority at its old epoch, because the majority had already been fenced to the new one. As soon as it heard from the new leader it stepped down, matched its log, and caught up; in all trials its log and seat state ended identical to the other two replicas. Promotion takes about 100 ms longer here than after a crash, most likely because a frozen process still accepts TCP connections, so checks against it wait for a timeout instead of failing at once. A replica restarted empty catches up in about 50 ms. With two replicas down, the gateway tried to fail over 68–69 times and refused every time because it could not reach a majority; shard 0 acknowledged nothing (its clients got errors and 669–748 gave up), and the other three shards kept booking normally. This is the intended behaviour: when it cannot be both available and correct, the shard chooses correct, and the outage stays confined to that one shard.

**Why it holds.** These results follow from the rules in the design note: a deposed leader cannot get a majority (rule 4), the most up-to-date replica wins (rule 3), and a returning replica drops anything the majority never accepted (rule 5). The unit tests in `internal/shard/shard_test.go` check these rules one at a time against in-process replicas: a stale leader is fenced and rejoins (`TestStaleLeaderFencedThenRejoins`), a follower truncates a divergent tail (`TestFollowerTruncatesDivergentTail`), fencing blocks the old leader before promotion (`TestFenceBlocksOldLeaderBeforePromotion`), the promotion no-op commits inherited entries (`TestPromotionNoopCommitsInheritedEntries`), retries are answered only after commit (`TestSlowFollowersKeepLeaderAndRetryWaitsForCommit`), and a leader that loses its quorum stops and later resumes (`TestLostQuorumStepsDownThenResumes`).

---

## E7: Combined worst case (hub meltdown)

**Question.** Each of E1–E4 injects one problem at a time. In a real hub meltdown they arrive together. Does the system stay correct, and how much service does it keep?

**Set-up** (`bench worstcase`, 60 s per run, 2 trials per configuration):

- **Hot spot:** 60% of passengers want one of 40 flights that all live on shard 0; the rest spread over 4,000 flights.
- **Surge:** open-loop arrivals at 0.25× the measured 4-shard capacity (335 bookings/s on AWS), then **2× from 10 s to 25 s**, then back to 0.25×. With the hot spot, shard 0 alone gets about 400 booking attempts/s during the surge, against roughly 65/s it can actually serve.
- **Leader failure mid-surge:** at 15 s the shard-0 leader is frozen (SIGSTOP), the gateway promotes a follower, and at 18 s the old leader is resumed still believing it is leader. For 1.5 s we send writes straight to it.
- **Abandoned holds:** 15% of passengers walk away after taking a hold (30 s TTL), so the surge leaves orphaned holds that all expire in the 20 s after it ends.
- **Mixed priorities:** 15% P0, 35% P1, 50% P2 in the same queues.
- Clients: 2 s timeout, 4 attempts, jittered backoff. The same scenario runs without and with the waiting room; failover and all post-HW9 fixes are on in both.

![E7 combined worst case on AWS](../../figures/aws-final/e7_worstcase.png)

*Figure (AWS run 2, trial 1 of each configuration). Top: bookings completed per second on the hot shard and on the other three. Bottom: share of surge-time passengers (excluding those who walked away on purpose) who got a seat, by priority.*

| Per run, AWS (range over 2 trials) | No admission control | With waiting room |
|---|---|---|
| Arrivals / booked (whole run) | 13,807 / 6,073–6,193 | 13,806–13,807 / 6,629–6,716 |
| Hot shard: bookings/s during the surge (normal: ~49) | 13–14 average, under 10 for most of it | **48–50** (~65 except during the freeze) |
| Hot shard: surge passengers booked | 436–448 | **827–870** |
| Hot shard: back to normal goodput after the surge | 9 s | **0 s** |
| Shards 1–3: surge passengers booked | 100% | 100% |
| Surge passengers booked, P0 / P1 / P2 | 35–38% / 34–35% / 35–36% | **46–49% / 48–49%** / 32–33% |
| p99 latency of successful bookings, P0 / P2 | 15.0–15.3 s / 15.1–15.2 s | **1.1–1.2 s** / 2.3–2.4 s |
| Client timeouts / core work wasted on departed clients | 28,362–28,921 / 3,666–3,671 | 4 / 0 |
| Fast rejections (429) | 0 | 26,494–26,562 |
| Orphaned holds released by TTL | 2,922–2,964 | 1,111–1,203 |
| Promotion after the freeze | 353 ms | 353–366 ms |
| Writes sent to the resumed old leader / acknowledged | 1,802–1,997 / **0** | 2,081–2,098 / **0** |
| Old leader caught up as follower after | 813–816 ms | 754–755 ms |
| **Lost / sold twice / two seats / shard-0 replicas disagreeing** | **0 / 0 / 0 / 0** | **0 / 0 / 0 / 0** |

*Source: `results/aws-final/worstcase.json` (summary: `worstcase_summary.json`; plot: `analysis/worstcase.py results/aws-final figures/aws-final`). The local run (`results/after-fixes/worstcase.json`, figure `figures/e7_worstcase.png`) gives the same picture: 0 lost / double / duplicate / divergent and 0 of 6,328 stale writes acknowledged; hot-shard surge bookings 459–464 without vs 922–986 with the waiting room; P0 surge success 34–36% vs 52–53%.*

**Correctness held in every run.** With all four problems at once, on three AZs, no acknowledged booking was lost, no seat was sold twice, no passenger got two seats, all three shard-0 replicas ended identical, and the resumed old leader acknowledged none of the 7,978 writes sent to it. This is the main result: the safety rules from the design note do not depend on the system being lightly loaded.

**Without admission control the hot shard collapses, but it no longer relapses.** Shard 0's goodput falls from about 49 to under 10 bookings/s as queues fill, clients time out and retry, and the shard spends its capacity on requests nobody is still waiting for. Every priority does equally badly (about 35% of surge passengers booked, p99 over 15 s), because nothing in the path knows who is urgent. Goodput only returns 9 s after the surge ends, followed by a burst as the backlog drains. The ~2,900 orphaned holds then expire over the next 20 s (grey bars), but because the reaper now releases them in batches (up to 128 per log entry, rate-limited), goodput stays normal through the expiry wave. In the HW9 version this same wave caused a second collapse.

**With the waiting room the hot shard runs at its full capacity throughout,** except for the 3 s the leader was frozen and the ~355 ms to promote a replacement (the gap in the orange line), and it is back to normal the second the surge ends. It books about twice as many hot-shard surge passengers, with 4 timeouts instead of about 28,600. Because the waiting room serves P0 and P1 first, about half of urgent surge passengers get a seat with a p99 of about 1.2 s, while flexible P2 passengers mostly get a fast "try later" (429).

**What the waiting room cannot fix: the hot spot.** Even at full capacity, shard 0 can serve only about 65 of the ~400 booking attempts per second it receives, so at best about one in six hot-shard passengers is booked during the surge. P0 success (46–49%) stays far below the 95% target, because one shard leader handles every write for those 40 flights. More shards don't help (E1). What would help is splitting a hot flight's seats across several leaders (sub-sharding with escrowed seat counts; future work), or giving P0 a reserved share of capacity rather than just a better place in the queue.

**The rest of the system stays healthy.** In both configurations shards 1–3 booked 100% of their surge passengers while shard 0 was overloaded and failing over. The blast radius of a hot spot plus a leader failure is one shard.

*Caveats.* The 5 ms simulated commit delay is still on (as in every AWS run), so capacity is set by it rather than by the hardware. Two trials per configuration on AWS plus two locally show the same shape and the same safety result, but are not enough for tight confidence intervals.
