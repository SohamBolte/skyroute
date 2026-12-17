"""Build the HW9 proposal PDF. Every experimental number is read from results/summary.json."""
import json, os, statistics as st
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import letter
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import inch
from reportlab.platypus import (Image, KeepTogether, ListFlowable, ListItem, PageBreak, Paragraph,
                                SimpleDocTemplate, Spacer, Table, TableStyle)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
S = json.load(open(os.path.join(ROOT, "results", "summary.json")))
OUT = os.path.join(ROOT, "report", "SkyReroute_HW9_Project_Liftoff.pdf")

# ---------------------------------------------------------------- numbers
sc = {r["label"]: r for r in S["scaling"]}
u1, u2, u4, u8, hot = sc["uniform-1"], sc["uniform-2"], sc["uniform-4"], sc["uniform-8"], sc["hotspot-4"]
eff8 = u8["bookings_per_sec"] / (8 * u1["bookings_per_sec"]) * 100
sg = {("on" if r["admission"] else "off"): r for r in S["surge"]}
off, on = sg["off"], sg["on"]
ct = S["contention"]
nv, sf = ct["naive"], ct["safe"]
ntr = len(sf["trial"])
fo = S["failover"]
fair = S["fairness"]
fm = S["fairness_meta"]
ftr = len({m["trial"] for m in fm})

def f0(x): return f"{x:,.0f}"
def f1(x): return f"{x:,.1f}"
def rng(xs, fmt=f0):
    lo, hi = min(xs), max(xs)
    return fmt(lo) if lo == hi else f"{fmt(lo)}–{fmt(hi)}"
def fa(pol, p, k): return fair[f"{pol}_P{p}"][k][0]

detect = [x["detected_after_ms"] for x in fo]
promote = [x["promoted_after_ms"] for x in fo]
gap = [x["client_gap_ms"] for x in fo]
acked = sum(x["acked_bookings"] for x in fo)
lost = sum(x["lost_bookings"] for x in fo)
dbl = sum(x["double_sold_seats"] for x in fo)
dup = sum(x["duplicate_bookings"] for x in fo)
gave = sum(x["gave_up"] for x in fo)
replays = sum(x["idempotent_replays"] for x in fo)

def rec(r):
    if r["recovery_s_after_spike"] is not None:
        return f"{r['recovery_s_after_spike']:.0f} s, and stayed healthy"
    return (f"briefly after {r['first_healthy_s_after_spike']} s, then <b>relapsed</b> at t≈{r['relapse_at_s']} s and had not recovered by the end of the run")

# ---------------------------------------------------------------- styles
ss = getSampleStyleSheet()
INK = colors.HexColor("#0b0b0b"); INK2 = colors.HexColor("#52514e"); ACC = colors.HexColor("#2a78d6")
RULE = colors.HexColor("#d9d8d3"); TINT = colors.HexColor("#f3f2ee")
body = ParagraphStyle("body", parent=ss["Normal"], fontName="Helvetica", fontSize=9.6, leading=13.2, textColor=INK, spaceAfter=5)
small = ParagraphStyle("small", parent=body, fontSize=8.3, leading=10.8, textColor=INK2)
cell = ParagraphStyle("cell", parent=body, fontSize=8.3, leading=10.4, spaceAfter=0)
cellb = ParagraphStyle("cellb", parent=cell, fontName="Helvetica-Bold")
h1 = ParagraphStyle("h1", parent=body, fontName="Helvetica-Bold", fontSize=13.5, leading=17, spaceBefore=10, spaceAfter=5, textColor=INK, keepWithNext=1)
h2 = ParagraphStyle("h2", parent=body, fontName="Helvetica-Bold", fontSize=10.6, leading=14, spaceBefore=7, spaceAfter=3, textColor=ACC, keepWithNext=1)
title = ParagraphStyle("title", parent=body, fontName="Helvetica-Bold", fontSize=21, leading=25, alignment=TA_CENTER, spaceAfter=4)
sub = ParagraphStyle("sub", parent=body, fontSize=10.5, leading=14, alignment=TA_CENTER, textColor=INK2)
cap = ParagraphStyle("cap", parent=small, alignment=TA_CENTER, spaceBefore=2, spaceAfter=8)

story = []
P = lambda t, s=body: story.append(Paragraph(t, s))
H1 = lambda t: story.append(Paragraph(t, h1))
H2 = lambda t: story.append(Paragraph(t, h2))

def bullets(items, style=body):
    story.append(ListFlowable([ListItem(Paragraph(i, style), leftIndent=12, value="•") for i in items],
                              bulletType="bullet", start="•", leftIndent=12, bulletFontSize=8, spaceAfter=4))

def table(rows, widths, header=True, zebra=True):
    data = [[Paragraph(str(c), cellb if (header and i == 0) else cell) for c in r] for i, r in enumerate(rows)]
    t = Table(data, colWidths=[w * inch for w in widths], repeatRows=1 if header else 0)
    style = [("VALIGN", (0, 0), (-1, -1), "TOP"), ("LINEBELOW", (0, 0), (-1, 0), 0.8, INK2),
             ("LINEBELOW", (0, -1), (-1, -1), 0.5, RULE), ("TOPPADDING", (0, 0), (-1, -1), 3),
             ("BOTTOMPADDING", (0, 0), (-1, -1), 3), ("LEFTPADDING", (0, 0), (-1, -1), 4), ("RIGHTPADDING", (0, 0), (-1, -1), 4)]
    if zebra:
        for i in range(2, len(rows), 2):
            style.append(("BACKGROUND", (0, i), (-1, i), TINT))
    t.setStyle(TableStyle(style))
    story.append(t)
    story.append(Spacer(1, 6))

def fig(name, width, caption):
    p = os.path.join(ROOT, "figures", name)
    from reportlab.lib.utils import ImageReader
    iw, ih = ImageReader(p).getSize()
    head = [story.pop()] if story and isinstance(story[-1], Paragraph) and story[-1].style.name == "h2" else []
    story.append(KeepTogether(head + [Image(p, width=width * inch, height=width * inch * ih / iw), Paragraph(caption, cap)]))

# ================================================================ title
story += [Spacer(1, 4), Paragraph("SkyReroute", title),
          Paragraph("A disruption-first airline booking and rebooking service", sub),
          Paragraph("CS6650 Final Project · Homework 9: Project Liftoff · November 2026", sub), Spacer(1, 6)]
table([["Team member", "Owns", "Main deliverables"],
       ["<b>Ankit Baral</b><br/>baral.a@northeastern.edu", "Disruption path + platform",
        "Gateway and waiting room; cancellation event stream; priority rebooking engine; observability stack; load, surge and fairness experiments; AWS deployment; AI Disruption Copilot (E6)"],
       ["<b>Soham Santra</b><br/>santra.s@northeastern.edu", "Inventory core + resilience",
        "Sharded, replicated seat inventory; seat holds with expiry; no-double-sell guarantee; leader failover; failure-injection and consistency experiments"]],
      [1.55, 1.55, 3.9])
P("<i>This proposal revises our November 4 plan for a team of two (originally three). Section 2.3 lists what was "
  "merged, simplified or cut. All results in Section 6 come from a working prototype we built and ran locally in the project "
  "repository; nothing has been deployed to AWS yet.</i>", small)

# ================================================================ 1
H1("1. Problem, Team, and Overview of Experiments")
H2("1.1 Problem and why it matters")
P("When an airline cancels hundreds of flights at once, its booking and rebooking systems fail just when they are needed most. "
  "Stranded passengers all hit the system in the same few minutes, so it slows down, times out, or sells the same seat twice. "
  "Two well-known cases: Southwest Airlines' December 2022 holiday meltdown (roughly 16,900 cancelled flights, followed by a record "
  "$140M civil penalty from the U.S. DOT in December 2023), and Delta's multi-day recovery after the CrowdStrike outage in July 2024 "
  "(about 7,000 cancellations over five days, followed by a DOT investigation). In both cases the crew-scheduling and rebooking "
  "systems could not keep up with the surge.")
P("Today's systems treat rebooking as ordinary booking. Under a surge that causes three failures: <b>overselling</b> (replicas "
  "disagree on who owns a seat), <b>collapse</b> (queues and retries push the core past capacity, so throughput falls), and "
  "<b>unfairness</b> (whoever refreshes fastest gets the scarce seats, not whoever needs them most). <b>SkyReroute treats "
  "disruption as the main design case.</b> It admits traffic through a priority-aware waiting room, gives every seat exactly one "
  "owner (the leader of its replicated shard), and re-accommodates affected passengers in priority order.")
P("<b>Stakeholders.</b> <i>Stranded passengers</i> get shorter, predictable waits and no lost or duplicate bookings. "
  "<i>Airline operations</i> get bounded load on the inventory core and a system that keeps working through a node failure. "
  "<i>Customer-service staff</i> get fewer manual escalations from double-sold seats and missed connections. "
  "<i>Other engineers</i> (including classmates) get a reusable, measured pattern for any flash-crowd inventory system: concert "
  "tickets, vaccine appointments, course registration.")
H2("1.2 Team")
P("<b>Ankit Baral</b> (M.S. Computer Science, Northeastern, graduating Dec 2026). Owns everything on the disruption path and the platform: "
  "API gateway, waiting room, event stream, rebooking engine, observability stack, AWS deployment and the AI Disruption Copilot. Also owns the "
  "scaling, surge and fairness experiments. <i>Brings:</i> three years as a Senior Software Developer at Oracle, where he orchestrated 150+ "
  "ETL pipelines with data-quality checks and observability, and cut deployment effort by about 80% with distributed, containerized "
  "pipelines on OCI and Kubernetes. Hands-on DevOps experience (Docker, Kubernetes, Terraform, Ansible, Jenkins CI/CD), which maps directly "
  "onto our AWS deployment and observability work, and data-streaming experience (Spark, Airflow, data streams) for the event stream. "
  "His NLP and LLM work (fine-tuning BioBERT; a GPT-based honeypot tool shipped as a GitHub Action; LangChain) is the background for "
  "the Copilot. From his MathWorks internship he brings test engineering (system tests with near-100% coverage), which we use for the "
  "experiment harness and invariant audits.")
P("<b>Soham Santra</b> (M.S. Computer Science, Northeastern, graduating Dec 2027). Owns the consistency-critical inventory core: "
  "sharding, leader/follower replication, epoch fencing, seat holds, idempotency and failover. Also owns the consistency and "
  "failure-injection experiments. <i>Brings:</i> a current Software Engineering Co-op at Xometry. There he removed recurring 409 "
  "conflicts on a partner-transfer API by combining two writes into one atomic, idempotent, retry-on-conflict operation that recovers "
  "on its own under concurrent load. That is the same problem our seat holds and replicated idempotency cache solve. He has hands-on "
  "AWS and Terraform experience (EKS, RDS, S3), including a zero-downtime database right-sizing validated against 30 days of "
  "CloudWatch metrics, which he will use to provision shard nodes across three AZs. He also set up his team's first SLOs and "
  "burn-rate alerts, which informs our SLO alerting. He has written Go for the course assignments in Building Scalable Distributed "
  "Systems, the language our prototype is built in. From his internship at Bhabha Atomic Research Centre he brings multithreaded C++ "
  "systems work on Linux, which helps when reviewing lock ordering and concurrency in the replication code. He built a production "
  "agentic alert-investigation system with Claude on AWS Bedrock, which makes him a natural reviewer for the Copilot (E6). His "
  "deterministic, dependency-free testing work, such as the 19-fixture test suite in a hackathon project, carries over to our "
  "invariant audits and failure-injection harness.")
P("Each member is the <b>secondary owner</b> (reviewer and backup) of the other's components, so every component has two people who "
  "understand it. With only two of us, this is our main defence against one person being unavailable.")
H2("1.3 Overview of experiments")
table([["#", "Experiment", "Question", "Results evaluated"],
       ["E1", "Horizontal scaling", "Does throughput grow as we add shards? What happens with a hot spot?", "Bookings/s, p50/p95/p99 latency at 1, 2, 4, 8 shards; hot-spot throughput"],
       ["E2", "Surge (waiting room)", "Does admission control protect the core during a 3× cancellation spike?", "Goodput, error/timeout rate, p99, wasted work, recovery time; with vs. without admission control"],
       ["E3", "Consistency under contention", "Are seats ever sold twice? Do abandoned holds return to inventory?", "Double-sold seats (target 0), oversold count, replica divergence; vs. an eventually consistent baseline"],
       ["E4", "Failure injection", "Does the system recover when a shard leader dies under load?", "Detection and promotion time, client-visible gap, lost/duplicated bookings"],
       ["E5", "Fairness", "Does priority rebooking beat first-come-first-served?", "Same-day rebooking rate and wait time per priority group"],
       ["E6", "AI copilot (planned)", "Can an LLM summarise incidents usefully, within budget, and never block bookings?", "Summary accuracy on labelled incidents, latency, tokens per incident, fallback rate"]],
      [0.3, 1.35, 2.45, 2.9])
P("<b>Role of AI.</b> AI plays two roles. (1) <i>In development:</i> we use an AI coding assistant to scaffold services, write "
  "load generators and analysis scripts, and review concurrency code; every AI-generated change is reviewed by the secondary "
  "owner. (2) <i>In the system:</i> an optional <b>Disruption Copilot</b> reads the metrics and event stream and gives operations "
  "staff (a) a plain-language incident summary (\"shard 2 leader failed over in 260 ms; waiting room shedding 40% of new holds; "
  "P0 queue clear\") and (b) suggested waiting-room settings for a human to approve. AI is <b>never on the booking path</b>: seat "
  "ownership, priority scoring and admission are deterministic code. Section 3.2 explains how we control its cost and reliability.")
P("<b>Observability.</b> Every process already exports Prometheus-format metrics at <font face='Courier'>/metrics</font>, the gateway "
  "stamps an <font face='Courier'>X-Trace-Id</font> on every request and forwards it to the shard, failover decisions are recorded as "
  "timestamped events, and every replica exposes an audit endpoint that the experiments use to check invariants (no seat sold twice, "
  "no confirmed booking lost). We will add Prometheus + Grafana dashboards and OpenTelemetry tracing (Section 5.4).")

# ================================================================ 2
H1("2. Project Plan and Recent Progress")
H2("2.1 Recent progress (as of Nov 21)")
bullets([
    "<b>Working prototype in Go (standard library only)</b>, runnable locally with one command (<font face='Courier'>skyreroute bench all</font>). It has three roles in a single binary: "
    "<i>shard replica</i> (seat state machine, replicated log, epoch fencing, hold TTL reaper, idempotency cache), <i>gateway</i> (flight→shard routing, "
    "priority waiting room, heartbeat failure detector and follower promotion, trace IDs), and <i>bench</i> (starts a real multi-process cluster, "
    "generates load, kills processes, audits the result).",
    "<b>Event stream and rebooking engine</b>: an in-memory append-only log with independent consumer-group offsets (a local stand-in for Kafka), "
    "a priority rebooking engine, and a templated notification consumer.",
    "<b>All five planned experiments (E1–E5) run end to end</b> on a laptop with up to 25 processes (8 shards × 3 replicas + gateway). "
    "Results are in Section 6.",
    "<b>A real bug found in AI-generated code during review</b>: the first replication design had the background sender take the shard lock "
    "that the leader holds while waiting for acknowledgements, so the leader would deadlock. We fixed it with lock-free epoch reads. "
    "Section 2.4 discusses this kind of cost.",
])
H2("2.2 Timeline and task breakdown")
table([["Week", "Milestone", "Soham Santra (inventory core)", "Ankit Baral (disruption path + platform)"],
       ["Nov 4–15 (done)", "Proposal; architecture", "Inventory and consistency design", "Disruption-path design; experiment plan"],
       ["Nov 16–22 (done)", "Local prototype; E1–E5 preliminary results", "Shard replica, replication, fencing, failover audit; E3, E4", "Gateway, waiting room, event log, rebooking engine, plotting; E1, E2, E5"],
       ["Nov 23–29", "Hardening and observability", "Replace gateway-driven election with leased leader election (etcd); old-leader rejoin and log truncation; deadline propagation", "Docker Compose stack: Prometheus, Grafana, OpenTelemetry → Jaeger; k6 scripts; Copilot prototype and incident eval set"],
       ["Nov 30–Dec 6", "AWS deployment and experiments at scale", "Terraform for shard nodes over 3 AZs; failure injection on EC2 (instance stop, network partition)", "Gateway behind ALB; managed stream (Kinesis or MSK); E1/E2/E5 on AWS; cost tracking"],
       ["Dec 7–final", "Combined worst-case run, report, demo", "E3/E4 on AWS; combined surge + hot spot + failover run", "Final figures; classmate test day; Copilot evaluation (E6)"]],
      [1.05, 1.55, 2.2, 2.2])
P("Both members write the report together. Each person writes the sections for the components and experiments they own, and the "
  "other person edits them. Pull requests need the other member's review before merging.", small)
H2("2.3 What changed going from three members to two")
table([["Original 3-person plan", "Revised 2-person plan", "Why"],
       ["Separate platform/evaluation owner (Member 3)", "Each member runs the experiments for their own components; Ankit owns the shared platform", "Whoever built a component understands its failure modes best"],
       ["Full consensus (Raft) inside every shard", "Majority-acknowledged replication with epoch fencing; promotion run by a coordinator (implemented). Stretch: leased election via etcd", "Gives the same safety for our failure model at a fraction of the effort; the remaining gap (coordinator is a single point of failure) is documented and scheduled"],
       ["Separate notification service", "Notifications are a consumer group on the event stream that sends templated messages", "Shows the same fan-out property without another service to deploy"],
       ["Lamport clocks as a separate mechanism", "Per-shard log index + epoch number act as the logical clock and fencing token", "Same ordering guarantee; less code"],
       ["Five experiments plus extras", "Five core experiments + one AI experiment (E6); the combined worst-case run is a stretch goal", "Scope matched to ~2 × 10–12 hours/week"]],
      [2.0, 2.65, 2.35])
H2("2.4 How we use AI in the plan, and its costs and benefits")
P("<b>Where:</b> scaffolding service code and boilerplate HTTP handlers; writing load generators and audit checks; producing "
  "plotting and report scripts; summarising logs while debugging; and the in-product Disruption Copilot (Section 5.3).")
table([["Benefits we expect (and have seen)", "Costs and risks we expect (and have seen)"],
       ["Faster delivery: the whole local prototype and all five experiment harnesses were built in about a week, which matters with two people instead of three.",
        "Subtle concurrency bugs that look correct: we have already seen a lock-ordering deadlock. Mitigation: required human review of every change, race detector (<font face='Courier'>go test -race</font>), and invariant audits after every experiment."],
       ["More test coverage for the same effort: AI is good at writing many audit checks and edge-case tests.",
        "Review time: reading generated code carefully takes real time; we budget about 25% of coding hours for review."],
       ["Faster debugging: summarising logs from 25 processes saves time.",
        "Over-trust: an AI may confidently explain results incorrectly. Rule: every claim in the report must be backed by a figure or JSON file in the repo."],
       ["Copilot: less work for operators during an incident.",
        "Token spend, added latency and possible hallucination in production. Kept off the booking path with budgets and fallbacks (Section 3.2)."]],
      [3.5, 3.5])

# ================================================================ 3
H1("3. Objectives")
H2("3.1 Short-term objectives (by the end of the course)")
bullets([
    "<b>Correctness:</b> zero double-sold seats and zero lost confirmed bookings in every experiment, including under a leader crash, checked by the automated audit.",
    "<b>Scalability:</b> at least 80% scaling efficiency from 1 to 8 shards on AWS for uniform traffic, and a measured, explained limit for hot-spot traffic.",
    "<b>Resilience:</b> leader failover in under 1 s and a client-visible gap under 2 s on AWS; goodput during a 3× surge at least 90% of capacity when the waiting room is on.",
    "<b>Fairness:</b> at least 95% of priority-0 passengers on a same-day flight whenever same-day seats ≥ the size of the P0 group.",
    "<b>Observability:</b> a Grafana dashboard and trace view that let a reader see each experiment as it runs, plus alerts on the key SLOs.",
])
H2("3.2 Long-term vision and concrete future work")
P("Long term, SkyReroute is meant to be a <b>reference architecture for flash-crowd inventory</b>: any domain where many people compete "
  "for a fixed set of items during a sudden event. Concrete future work beyond the course:")
bullets([
    "<b>Remove the last single point of failure:</b> run the coordinator as a 3-node Raft group (or use etcd leases) so that losing the gateway does not stop failover.",
    "<b>Hot-spot mitigation:</b> split a hot flight's inventory into sub-shards (fare buckets) with escrowed seat counts, so one popular departure no longer limits throughput to a single leader (E1 shows why this is needed).",
    "<b>Group commit and batching</b> on the leader to raise per-shard throughput, which is currently one durable write at a time. This also fixes the hold-expiry storm found in E2.",
    "<b>Multi-region:</b> keep seat ownership in a home region per flight with read replicas elsewhere; measure cross-region latency against availability.",
    "<b>Richer priority policy</b> (loyalty tier, minimum connection time, accessibility needs, groups and families travelling together) with a published fairness audit.",
])
H2("3.3 Observability, and keeping AI reliable and affordable for operators")
P("<b>Observability as a deliverable.</b> Operators should be able to answer, during an incident and without reading code: <i>Is "
  "anything being double-sold? Which shard is struggling? How long is the waiting room? Did failover happen, and when?</i> "
  "SLO alerts: <font face='Courier'>oversold_seats &gt; 0</font> (page immediately), booking p99 above target for 5 minutes, waiting-room "
  "depth above 80% for 2 minutes, replication lag above 1 s, and any failover event.")
P("<b>AI performance, reliability and cost control.</b> For the Disruption Copilot:")
bullets([
    "<b>Off the critical path:</b> it reads from the event stream and metrics asynchronously. If it is slow or down, booking and rebooking are unaffected.",
    "<b>Bounded cost:</b> it is called once per incident window (for example every 60 s while an alert is firing), never once per passenger. Costs grow with the number of incidents, not with traffic. There is a hard token budget per incident and per day, set by the operator; once it is reached, the system falls back to template summaries.",
    "<b>Reliability:</b> output must match a JSON schema, and every number it states is checked against the metrics it was given. Any summary that fails the check is dropped and replaced by the template. Suggested settings only take effect after a human approves them.",
    "<b>Measured, not assumed:</b> we export <font face='Courier'>copilot_latency_seconds</font>, <font face='Courier'>copilot_tokens_total</font>, <font face='Courier'>copilot_fallback_total</font> and cost per incident, and evaluate accuracy on labelled incidents taken from our own experiment traces (E6).",
])

# ================================================================ 4
H1("4. Related Work")
P("<b>Time, ordering and replication.</b> Lamport's <i>Time, Clocks, and the Ordering of Events</i> (1978, course reading) is the basis for "
  "how we order competing requests: each shard's log index gives a total order of seat operations, and the epoch number works as a "
  "logical clock that fences off stale leaders. Our replication follows the structure of Raft (Ongaro and Ousterhout, 2014): "
  "majority-acknowledged log entries, terms/epochs, and promoting the replica with the most up-to-date log. In our version, a "
  "coordinator runs the election instead of the replicas, similar to systems that store configuration in ZooKeeper "
  "(Hunt et al., 2010) or Chubby (Burrows, 2006). Kleppmann's <i>Designing Data-Intensive Applications</i> (2017) motivates our "
  "use of fencing tokens and idempotency keys.")
P("<b>Consistency vs. availability.</b> Amazon's Dynamo (DeCandia et al., 2007, course reading) chose availability with eventual consistency "
  "and last-writer-wins reconciliation. That is the right choice for a shopping cart but the wrong one for seat ownership. Our "
  "<i>naive</i> baseline in E3 is a small Dynamo-style design, and we measure how badly it oversells. Gilbert and Lynch's proof of "
  "CAP (2002) frames the trade-off: we choose consistency for seat ownership and availability for notifications. Spanner (Corbett "
  "et al., 2012) shows strongly consistent inventory at global scale; we take a much narrower per-shard approach.")
P("<b>Scalability, overload and retries.</b> Gorton's <i>Foundations of Scalable Systems</i> (2022, course text) covers horizontal "
  "scaling, load balancing and the cost of coordination that E1 measures. Google's SRE book (Beyer et al., 2016, chapters on "
  "handling overload and cascading failures) argues for shedding load early and cheaply, which is what our waiting room does. "
  "Bronson et al.'s <i>Metastable Failures in Distributed Systems</i> (HotOS 2021) describes the retry-driven collapse that our "
  "no-admission-control run shows (Figure 2), and Brooker's AWS Builders' Library article on timeouts, retries and backoff with "
  "jitter is the basis for our client's retry policy.")
P("<b>Streams.</b> MapReduce (Dean and Ghemawat, 2004, course reading) and Kafka (Kreps et al., 2011) motivate our design of "
  "publishing each disruption once, as an event, and letting independent consumers (rebooking, notifications) process it in "
  "parallel at their own pace.")
P("<b>Industry practice.</b> Virtual waiting rooms (for example, Queue-it) are widely used for ticket sales. The November 2022 "
  "Ticketmaster presale failure for Taylor Swift's Eras Tour is a well-known example of a flash crowd overwhelming inventory. "
  "Airline inventory is traditionally held in global distribution and passenger-service systems (Sabre, Amadeus) that were built "
  "for steady booking traffic, not for correlated mass rebooking. SkyReroute brings these ideas together and is evaluated "
  "specifically under disruption. We will contact classmates' teams working on similar topics (ticketing, queues, rate limiting) "
  "to share workloads and cite their results.")

# ================================================================ 5
H1("5. Methodology")
H2("5.1 Architecture")
bullets([
    "<b>Gateway</b>: hashes the flight ID to a shard (FNV-1a), runs a per-shard waiting room, and forwards each request to that shard's current leader. Within each priority class, confirms of existing holds are admitted before new holds, so a passenger who already has a seat finishes before a new passenger starts.",
    "<b>Shard replica group</b> (3 processes per shard): only the leader validates requests. It appends an <i>effect</i> (hold, confirm or release, with the seat already chosen) to its log and replies only after one follower has also stored it durably, so a write survives the loss of any single replica. Followers reject entries from older epochs, so a stale leader cannot commit anything. The idempotency cache is part of the replicated state, so a client retry after failover gets the original answer instead of a second seat.",
    "<b>Seat holds</b>: a hold lasts a fixed TTL. The leader's reaper releases expired holds through the same replicated path, so seats are never lost.",
    "<b>Failover</b>: the gateway sends a heartbeat to each leader every 100 ms. After 3 misses it promotes the follower with the longest log under epoch + 1. While the promotion is in progress, requests get a fast 503 with Retry-After, and clients retry with capped exponential backoff and full jitter, reusing the same idempotency keys.",
    "<b>Event stream and rebooking engine</b>: a cancellation event lists the affected passengers. The rebooking engine orders them by policy (FCFS or priority) and books them through the normal API, trying same-day flights first and then next-day flights. The notification consumer reads the same events independently.",
])
H2("5.2 Experimental method")
P("Locally, every replica is a separate OS process communicating over HTTP on localhost. To keep a laptop from setting the "
  "limits, each durable write includes a simulated <b>5 ms commit delay</b> (standing in for an fsync or cross-AZ write). That "
  "makes per-shard capacity depend on the design, not on CPU contention. Absolute numbers are therefore illustrative; the "
  "<i>shape</i> of each result is what we test now and will check again on AWS. Every run starts a fresh cluster. The load "
  "generator is closed-loop for capacity (E1) and open-loop for surges and failures (E2, E4), since only open-loop load shows "
  "overload correctly. After every run, an audit compares the client's ledger of acknowledged bookings with every replica's "
  "state. On AWS we will use k6 or Locust as the load generator, put shard replicas on separate EC2 instances across 3 AZs, and "
  "remove the simulated delay.")
H2("5.3 How AI is used")
P("<b>Development:</b> AI-assisted coding with mandatory human review, the race detector, and invariant audits (Section 2.4). "
  "<b>Product:</b> the Disruption Copilot consumes (i) the gateway <font face='Courier'>/events</font> feed, (ii) a scrape of key metrics, and (iii) "
  "event-stream lag. It returns a structured summary and suggested waiting-room settings. <b>E6</b> will replay the incidents "
  "captured in our own experiments (surge, hot spot, failover) as a labelled evaluation set, and measure factual accuracy "
  "(checked against metrics), latency, tokens per incident and fallback rate. We will compare it with the template-only baseline "
  "to decide whether the AI is worth its cost.")
H2("5.4 Observability")
table([["Layer", "Implemented now", "Planned"],
       ["Metrics", "Prometheus text format on every process: request counts by route/code, gateway and shard latency histograms, waiting-room depth, 429s, wasted work, failovers, step-downs, fenced appends, idempotent replays, expired holds",
        "Prometheus + Grafana (Docker Compose locally, then AWS); per-experiment dashboards; SLO alerts (Section 3.3)"],
       ["Tracing", "X-Trace-Id created at the gateway, forwarded to the shard, returned to the client",
        "OpenTelemetry spans (gateway → waiting room → shard → replication) exported to Jaeger / AWS X-Ray"],
       ["Events / logs", "Timestamped failover events (suspected, promoted) at /events; per-process logs",
        "Structured JSON logs with the trace ID; CloudWatch Logs on AWS"],
       ["Invariants", "/dump audit on each replica; automated checks for double-sold, lost and duplicate bookings, and replica divergence",
        "Continuous invariant checker exported as the oversold_seats metric"]],
      [1.0, 3.1, 2.9])
H2("5.5 Experiments and the trade-offs they evaluate")
table([["Exp.", "Set-up", "Trade-off being evaluated"],
       ["E1", "1/2/4/8 shards × 3 replicas, 4,000 flights × 180 seats, 16 closed-loop clients per shard, 20 s; plus a hot spot (all traffic on one shard's flights)",
        "<b>Partitioning vs. coordination:</b> linear scale-out only holds while requests spread evenly; a single leader per shard is the price of strong consistency"],
       ["E2", "4 shards; open-loop 0.5× → 3× → 0.5× measured capacity; 2 s client timeout, 4 attempts, jittered backoff; waiting room off vs. on",
        "<b>Admission vs. availability:</b> rejecting some users quickly vs. letting everyone in and having the system collapse"],
       ["E3", f"1 shard, 4 flights × 50 seats; 1,500 simultaneous passengers (20% abandon their hold, 2 s TTL), then 300 more after expiry; {ntr} trials per mode",
        "<b>Consistency vs. latency/availability:</b> leader + majority acknowledgement vs. any-replica writes with gossip (Dynamo-style)"],
       ["E4", f"4 shards, open-loop 0.5× capacity for 30 s; SIGKILL shard-0 leader at 10 s; {len(fo)} trials",
        "<b>Failure-detection speed vs. false positives:</b> 100 ms × 3 heartbeats; retry aggressiveness vs. load"],
       ["E5", f"4 shards with waiting room; 5 cancelled flights → 900 passengers (15% P0, 35% P1, 50% P2); only 360 same-day seats; 16 rebooking workers; {ftr} trials × 2 policies",
        "<b>Fairness vs. average wait:</b> serving the most urgent passengers first vs. overall first-come-first-served"],
       ["E6", "Replay of E2/E4/hot-spot incidents through the Copilot", "<b>AI value vs. cost and latency</b>"]],
      [0.45, 3.4, 3.15])

# ================================================================ 6
H1("6. Preliminary Results")
P("All results below come from the local prototype (Apple-silicon laptop, 8 cores, 8 GB; up to 25 processes). Raw data is in "
  "<font face='Courier'>results/*.json</font> and is regenerated with <font face='Courier'>skyreroute bench all</font> followed by "
  "<font face='Courier'>analysis/plots.py</font>.", small)
H2("E1: Horizontal scaling")
fig("e1_scaling.png", 6.6,
    "Figure 1. Left: confirmed bookings per second (one booking = hold + confirm = two replicated writes). Right: end-to-end latency with the system saturated.")
P(f"Throughput grows almost linearly: {f0(u1['bookings_per_sec'])} → {f0(u2['bookings_per_sec'])} → {f0(u4['bookings_per_sec'])} → "
  f"{f0(u8['bookings_per_sec'])} bookings/s from 1 to 8 shards, with no failed bookings. 8 shards deliver {eff8:.0f}% of 8× the single-shard rate, "
  "which is linear within the run-to-run noise of a single laptop (the single-shard run is the noisiest baseline). "
  f"In the <b>hot-spot</b> run, where every request targets flights on one shard, 4 shards deliver only {f0(hot['bookings_per_sec'])} bookings/s "
  f"(about the same as a single shard), and p50 latency rises to {f0(hot['p50_ms'])} ms. Sharding does nothing when demand is correlated, and "
  f"mass rebooking produces this kind of correlated demand. Tail latency also grows with shard count (p99 {f0(u1['p99_ms'])} → {f0(u8['p99_ms'])} ms), "
  "because with the system saturated the latency is mostly queueing, and the replicas share one laptop's CPUs. <i>Still to do:</i> repeat on AWS with "
  "one replica per instance; add a latency-vs-offered-load curve below saturation; repeat each point 3× and add error bars.")
H2("E2: Surge with and without the waiting room")
fig("e2_surge.png", 6.6,
    f"Figure 2. Open-loop arrivals at 0.5×, then 3×, then 0.5× the measured 4-shard capacity ({f0(off['capacity_bps'])} bookings/s). Gaps in the right-hand line mean no booking that arrived in that second succeeded.")
table([["Metric", "No admission control", "With waiting room"],
       ["Passengers arriving during the surge / booked", f"{f0(off['spike_arrivals'])} / {f0(off['spike_booked'])}", f"{f0(on['spike_arrivals'])} / {f0(on['spike_booked'])}"],
       ["Passengers arriving after the surge / booked", f"{f0(off['post_arrivals'])} / {f0(off['post_booked'])}", f"{f0(on['post_arrivals'])} / {f0(on['post_booked'])}"],
       ["Peak goodput (bookings/s)", f0(off["peak_goodput"]), f0(on["peak_goodput"])],
       ["p99 latency of successful bookings during the surge", f"{f0(off['spike_p99_ms_booked'])} ms", f"{f0(on['spike_p99_ms_booked'])} ms"],
       ["Client timeouts", f0(off["client_timeouts"]), f0(on["client_timeouts"])],
       ["Core work done for clients that had already given up", f0(off["wasted_work"]), f0(on["wasted_work"])],
       ["Fast rejections (429) from the waiting room", f0(off["rejected_429"]), f0(on["rejected_429"])],
       ["Orphaned holds later released by TTL", f0(off["holds_expired"]), f0(on["holds_expired"])],
       ["Back to normal latency after the surge ends", rec(off), rec(on)]],
      [3.3, 1.85, 1.85])
P(f"Without admission control the system shows a <b>metastable failure</b>, and it happens twice. <b>First collapse (during the surge):</b> "
  "queues at the shard leaders grow, requests pass the client's 2 s timeout, clients retry, and the shards spend their capacity on "
  f"requests nobody is still waiting for ({f0(off['wasted_work'])} completed operations were thrown away). Goodput falls to zero "
  f"even though the core is fully busy: only {f0(off['spike_booked'])} of {f0(off['spike_arrivals'])} surge passengers were booked. "
  f"<b>Second collapse ({off['relapse_at_s'] - off['spike_end_s']:.0f} s after the surge ends):</b> we did not predict this one. Many passengers "
  f"got a seat hold but timed out before confirming, leaving <b>{f0(off['holds_expired'])} orphaned holds</b>. Their 30 s TTLs all ran out within "
  "a few seconds of each other, and the leaders' reapers released them through the replicated log one write at a time. That used up the "
  "shards' entire write capacity, and new passengers began to time out again. We confirmed the cause by sampling the expired-hold "
  "counter on every leader once per second: the release burst starts at the same second goodput drops. Deferred work created by "
  "a surge can cause another outage long after the surge is over.")
P(f"With the waiting room, each shard has at most 4 requests in progress. Excess requests wait briefly or are rejected in about a "
  f"millisecond, so the core only does useful work. Goodput stays at capacity throughout the surge, {f0(on['spike_booked'])} surge "
  f"passengers are booked ({on['spike_booked']/max(1,off['spike_booked']):.1f}× more), there are no client timeouts, only "
  f"{f0(on['holds_expired'])} holds are orphaned, and latency returns to normal {on['recovery_s_after_spike']} s after the surge and stays "
  "there. Passengers who were turned away were told so immediately (HTTP 429) and could retry later. In a production waiting room "
  "they would keep their place in the queue. <i>Still to do:</i> (1) fix the expiry storm by batching releases into one log entry and "
  "rate-limiting the reaper, and release a hold as soon as its client gives up; (2) add deadline propagation so the core drops "
  "requests whose client has already left; (3) tune queue size and maximum wait; (4) run longer and larger surges on AWS.")
H2("E3: Consistency under contention")
table([["Metric (per trial; range over trials)", "Naive (any replica writes, gossip, LWW)", "SkyReroute (leader + majority ack)"],
       ["Seats available", rng(nv["capacity"]), rng(sf["capacity"])],
       ["Bookings acknowledged to clients", rng(nv["acked_bookings"]), rng(sf["acked_bookings"])],
       ["<b>Seats sold to two or more passengers</b>", f"<b>{rng(nv['double_sold_seats'])}</b>", f"<b>{rng(sf['double_sold_seats'])}</b>"],
       ["Oversold (acknowledged − capacity)", rng(nv["oversold"]), rng(sf["oversold"])],
       ["Seats where replicas disagree at the end", rng(nv["replica_divergent_seats"]), rng(sf["replica_divergent_seats"])],
       ["Abandoned holds → resold after expiry", f"{rng(nv['abandoned_holds'])} → {rng(nv['resold_in_wave2'])}", f"{rng(sf['abandoned_holds'])} → {rng(sf['resold_in_wave2'])}"],
       ["Final state: sold / still held", f"{rng(nv['final_sold_leader'])} / {rng(nv['final_held_leader'])}", f"{rng(sf['final_sold_leader'])} / {rng(sf['final_held_leader'])}"]],
      [2.6, 2.2, 2.2])
P(f"Across {ntr} trials per mode, SkyReroute acknowledged exactly as many bookings as there are seats, sold <b>no seat twice</b>, and every "
  "replica ended in an identical state. Every hold that a passenger abandoned expired and was <b>resold</b> to the second wave, so no "
  "seat was lost. The Dynamo-style baseline confirmed far more bookings than there are seats, because two replicas regularly chose the "
  "same seat before gossip arrived. Its replicas also ended up disagreeing about who owns some seats, and some seats stayed stuck "
  "as \"held\" because a release and a hold were applied in different orders on different replicas. Choosing availability over "
  "consistency is not acceptable for seat ownership. <i>Still to do:</i> measure the latency cost of majority acknowledgement directly "
  "(same load, both modes); add a network-partition test (stale leader that is still alive) to exercise fencing.")
H2("E4: Leader crash under load")
fig("e4_failover.png", 6.6, "Figure 3. Bookings completed on shard 0 around a SIGKILL of its leader (other shards are unaffected).")
P(f"Over {len(fo)} trials, the gateway detected the crash after {rng(detect)} ms and promoted a follower after {rng(promote)} ms. The "
  f"longest gap between two successful shard-0 bookings, as seen by clients, was {rng(gap)} ms. Of {f0(acked)} acknowledged bookings, "
  f"<b>{lost} were lost</b>, <b>{dbl} seats were sold twice</b>, <b>{dup} passengers received two seats</b>, and {gave} clients gave up. "
  f"{f0(replays)} retries across the failover were answered from the replicated idempotency cache. These are cases where the "
  "old leader committed the write but died before it could reply. Without replicated idempotency keys, these retries would "
  "have created duplicate bookings. <i>Still to do:</i> kill a follower and kill two replicas (the shard should "
  "refuse writes, not accept unsafe ones); restart the old leader and check that it is fenced; run on AWS with real network delays.")
H2("E5: Fair rebooking")
fig("e5_fairness.png", 6.6, f"Figure 4. 900 stranded passengers compete for 360 same-day seats; mean of {ftr} trials, each using the same passengers and arrival order for both policies.")
P(f"With first-come-first-served, every group gets the same-day seats at about the same rate (P0 {fa('fcfs',0,'same'):.0f}%, P1 {fa('fcfs',1,'same'):.0f}%, "
  f"P2 {fa('fcfs',2,'same'):.0f}%): a passenger about to miss a connection does no better than a flexible traveller. With priority rebooking, "
  f"<b>{fa('priority',0,'same'):.0f}% of P0 passengers</b> and {fa('priority',1,'same'):.0f}% of P1 passengers fly the same day, and P0's mean wait drops from "
  f"{fa('fcfs',0,'wait'):.1f} s to {fa('priority',0,'wait'):.1f} s. The cost falls on flexible P2 passengers, who wait longer ({fa('fcfs',2,'wait'):.1f} → "
  f"{fa('priority',2,'wait'):.1f} s) and fly the next day. This is the trade-off we intended. The notification consumer read the "
  f"same events independently and finished in about {f0(st.mean(m['notify_done_ms'] for m in fm)/1000)} s, while rebooking took about "
  f"{f0(st.mean(m['rebook_done_ms'] for m in fm)/1000)} s, showing that the two consumers do not slow each other down. "
  "<i>Still to do:</i> add background booking traffic during rebooking; add a self-service stampede baseline (passengers racing "
  "each other directly); try more realistic priority rules.")
H2("What remains to collect or analyse")
bullets([
    "Re-run E1–E5 on AWS (multi-AZ, no simulated commit delay), with 3 repetitions and confidence intervals.",
    "E6 (Copilot) has not been started: build the evaluation set from captured incidents, then measure accuracy, latency, tokens and fallback rate.",
    "New variants: deadline propagation (E2), partition and old-leader rejoin (E3/E4), and background load during rebooking (E5).",
    "The combined worst-case run described below.",
])
H2("Base-case and pathological worst-case workloads")
P(f"<b>Base case:</b> ordinary booking traffic spread evenly over thousands of flights, below capacity. Requests are independent and "
  f"spread across shards, so the system scales linearly (E1 uniform: {f0(u1['bookings_per_sec'])} → {f0(u8['bookings_per_sec'])} bookings/s from 1 to 8 shards) with low latency, and the waiting room is never used.")
P(f"<b>Pathological worst case:</b> a hub meltdown. (1) Demand is <i>correlated</i>: thousands of stranded passengers want the same few "
  f"remaining departures, which all live on one shard. That makes every other shard useless (E1 hot spot: {f0(hot['bookings_per_sec'])} bookings/s "
  "on 4 shards). (2) It arrives as a <i>step</i>, at several times capacity, from clients that retry automatically. Without admission "
  "control this collapses goodput (E2). (3) It lasts long enough that a node failure during it is likely (E4). Each of these hurts "
  "on its own, and together they make each other worse: a failover on the hot shard pauses the one shard everyone needs while retries pile up. "
  "(4) After the surge, the orphaned holds it created all expire together and use up the hot shard's write capacity a second time (the expiry storm in E2). We will run this combination as our final experiment, and it motivates the hot-flight sub-sharding future work in Section 3.2.")

# ================================================================ 7
H1("7. Impact")
P("Recent airline meltdowns put thousands of passengers on airport floors and cost airlines hundreds of millions of dollars, and "
  "a large part of that is software that fails under a surge. Our results show three specific, measurable points in a form that "
  "is easy to reuse. (1) Eventually consistent seat inventory really does oversell under contention (E3), so the extra cost of "
  "strong consistency is justified for this data. (2) A cheap admission-control layer prevents a collapse that adding more "
  "servers does not fix (E2). (3) Fairness is a policy decision that can be measured (E5). The same pattern applies to concert "
  "tickets, class registration, vaccine appointments and product launches.")
P("<b>Classmates can use and test SkyReroute.</b> It is a single Go binary with no external dependencies. "
  "<font face='Courier'>skyreroute bench all</font> runs the full experiment suite on a laptop. Once it is deployed, we will publish "
  "the gateway endpoint and a k6 script, and hold a short \"stranded passenger\" test session in which classmates try to "
  "double-book a seat, overwhelm the waiting room or get a better seat by refreshing. Every attempt is recorded by the audit. Teams "
  "building rate limiters, queues or replicated stores can also use our workloads and audit harness as a benchmark.")

# ================================================================ 8
H1("8. Team Expectations")
bullets([
    "<b>Time:</b> each member commits <b>10–12 hours per week</b> (about 14–16 in the final two weeks), including two team meetings. Each member logs hours and progress in a shared weekly status file in the repo.",
    "<b>Definition of done:</b> code merged after review by the other member, a passing invariant audit, and a dashboard or figure showing the result.",
    "<b>Unforeseen circumstances (illness, interviews, emergencies):</b> tell the other member as soon as possible. Give at least 48 hours' notice for planned absences such as interviews. The secondary owner takes over that component's critical tasks; the absent member takes on an equal amount of work later. If more than 5 working days are lost, we cut the lowest-priority items first, in this order: E6 Copilot extras → combined worst-case run → etcd election → partition variants. The core results (E1–E5 on AWS) stay.",
    "<b>Bus factor:</b> no component is understood by only one person, because of mandatory cross-review and a short design note for each component in <font face='Courier'>docs/</font>.",
    "<b>Accountability:</b> the GitHub project board assigns one owner and a due date to every task; commit and PR history show who did what; the weekly status file records what each person committed to and what they delivered. The final report includes a contributions table that both members sign off on.",
])

# ================================================================ 9
H1("9. Team Communication")
bullets([
    "<b>Platform:</b> a private <b>WhatsApp</b> group for day-to-day messages; GitHub issues and pull requests for anything about code. The course staff do not have access to this group.",
    "<b>Response time:</b> within <b>12 hours</b> on weekdays and <b>24 hours</b> on weekends. In the final week, and whenever something is marked <i>urgent</i> (a broken main branch or a deadline within 48 hours), within <b>4 hours</b> during the day. PR reviews within 24 hours.",
    "<b>Synchronisation:</b> two 30-minute <b>video meetings</b> per week (Monday: plan the week; Thursday: demo progress and unblock), plus an <b>in-person working session</b> on weekends during the AWS and experiment weeks. Short notes from each meeting go in the repo.",
])

# ================================================================ 10
H1("10. Team Responsibilities and Conflict Resolution")
P("<b>How tasks are divided.</b> Work is split by component, so each person has clear ownership and fewer conflicts. Soham "
  "owns inventory, replication, failover and E3/E4. Ankit owns the gateway, waiting room, event stream, rebooking, observability, "
  "AWS deployment and E1/E2/E5, and leads the Copilot/E6 because of his NLP/LLM background, with Soham reviewing. Shared work (the "
  "combined worst-case run, the report and the presentation) is split "
  "at the Monday meeting and recorded on the board, aiming for equal hours. Each person reviews the other's code.")
P("<b>How we will address teamwork issues.</b> (1) Raise it within 48 hours, directly and privately, focusing on the specific "
  "problem rather than the person. (2) If not resolved, add it to the next meeting's agenda and agree in writing (in the meeting "
  "notes) on a specific change with an owner and a date. (3) For technical disagreements, try a 1-day timeboxed spike or a "
  "small experiment; if there is still no agreement, the component's owner decides and the reasoning is recorded.")
P("<b>If a member is contributing too little.</b> (1) The other member points to specific missed tasks on the board and asks "
  "what is blocking them. (2) Together we agree on a recovery plan with smaller tasks and check-ins every 2 days for a week. "
  "(3) If the plan is missed, we rebalance work so the project stays on track, and record the change in the contributions table "
  "so grading reflects the actual work done.")
P("<b>When we escalate to the instructor.</b> We contact the instructor/TAs (with the board, commit history and meeting notes) "
  "if (a) a recovery plan has failed after one week, (b) a member has been unresponsive for more than 72 hours without notice, "
  "(c) a dispute threatens a graded deliverable due within one week, or (d) there is any academic-integrity or conduct concern, "
  "which we escalate immediately. We would rather escalate early than surprise anyone at the deadline.")

# ================================================================ references
H1("References")
refs = [
    "L. Lamport. Time, Clocks, and the Ordering of Events in a Distributed System. CACM, 1978.",
    "D. Ongaro, J. Ousterhout. In Search of an Understandable Consensus Algorithm (Raft). USENIX ATC, 2014.",
    "G. DeCandia et al. Dynamo: Amazon's Highly Available Key-value Store. SOSP, 2007.",
    "J. Dean, S. Ghemawat. MapReduce: Simplified Data Processing on Large Clusters. OSDI, 2004.",
    "S. Gilbert, N. Lynch. Brewer's Conjecture and the Feasibility of Consistent, Available, Partition-Tolerant Web Services. SIGACT News, 2002.",
    "J. Corbett et al. Spanner: Google's Globally-Distributed Database. OSDI, 2012.",
    "P. Hunt et al. ZooKeeper: Wait-free Coordination for Internet-scale Systems. USENIX ATC, 2010. M. Burrows. The Chubby Lock Service. OSDI, 2006.",
    "J. Kreps, N. Narkhede, J. Rao. Kafka: a Distributed Messaging System for Log Processing. NetDB, 2011.",
    "N. Bronson et al. Metastable Failures in Distributed Systems. HotOS, 2021.",
    "B. Beyer et al. (eds.). Site Reliability Engineering, ch. 21–22 (Handling Overload; Addressing Cascading Failures). O'Reilly, 2016.",
    "M. Brooker. Timeouts, retries, and backoff with jitter. Amazon Builders' Library.",
    "I. Gorton. Foundations of Scalable Systems. O'Reilly, 2022.  M. Kleppmann. Designing Data-Intensive Applications. O'Reilly, 2017.",
    "U.S. Department of Transportation. Press release on the Southwest Airlines consent order ($140M penalty), Dec. 2023; DOT investigation of Delta Air Lines' July 2024 disruption.",
]
for i, r in enumerate(refs, 1):
    P(f"[{i}] {r}", small)

def on_page(c, d):
    c.saveState()
    c.setFont("Helvetica", 7.5)
    c.setFillColor(INK2)
    c.drawString(0.75 * inch, 0.5 * inch, "SkyReroute · CS6650 HW9 Project Liftoff")
    c.drawRightString(letter[0] - 0.75 * inch, 0.5 * inch, f"{d.page}")
    c.restoreState()

doc = SimpleDocTemplate(OUT, pagesize=letter, leftMargin=0.75 * inch, rightMargin=0.75 * inch,
                        topMargin=0.7 * inch, bottomMargin=0.75 * inch, title="SkyReroute: HW9 Project Liftoff",
                        author="Ankit Baral, Soham Santra")
doc.build(story, onFirstPage=on_page, onLaterPages=on_page)
print("wrote", OUT)
