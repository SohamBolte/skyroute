"""Build the presentation slides: report/final/SkyReroute_Slides.pdf (16:9, ~10 minutes)."""
import os, statistics as st, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import OUTDIR, ROOT, load, f0, rng, INK, INK2, ACC, RULE, TINT
from reportlab.lib import colors
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen import canvas
from reportlab.platypus import Paragraph, Table, TableStyle
from reportlab.lib.styles import ParagraphStyle

W, H = 13.333 * 72, 7.5 * 72
M = 0.6 * 72
A1 = load("results", "aws", "summary.json")
A2 = load("results", "aws-final", "summary.json")
RJ = load("results", "aws", "rejoin.json") + load("results", "aws-final", "rejoin.json")
WC = load("results", "aws-final", "worstcase_summary.json")
EV = {k: load("results", "copilot", f"eval_{k}.json") for k in ("rules", "llm", "broken")
      if os.path.exists(os.path.join(ROOT, "results", "copilot", f"eval_{k}.json"))}
sc = {r["label"]: r["bookings_per_sec"] for r in A1["scaling"]}
sg = {("on" if r["admission"] else "off"): r for r in A1["surge"]}
fo = A1["failover"] + A2["failover"]
pr = [r for r in RJ if r["scenario"] == "pause_resume"]
fair = A1["fairness"]

body = ParagraphStyle("b", fontName="Helvetica", fontSize=17, leading=23, textColor=INK, spaceAfter=8)
small = ParagraphStyle("s", parent=body, fontSize=12, leading=15, textColor=INK2)
cell = ParagraphStyle("c", parent=body, fontSize=15, leading=19, spaceAfter=0)
cellb = ParagraphStyle("cb", parent=cell, fontName="Helvetica-Bold")

c = canvas.Canvas(os.path.join(OUTDIR, "SkyReroute_Slides.pdf"), pagesize=(W, H))
c.setTitle("SkyReroute: final presentation")
c.setAuthor("Ankit Baral, Soham Santra")
n = [0]


def slide(title, kicker=None):
    n[0] += 1
    if n[0] > 1:
        c.showPage()
    c.setFillColor(colors.white)
    c.rect(0, 0, W, H, fill=1, stroke=0)
    c.setFillColor(ACC)
    c.rect(0, H - 8, W, 8, fill=1, stroke=0)
    if kicker:
        c.setFont("Helvetica-Bold", 12)
        c.setFillColor(ACC)
        c.drawString(M, H - 0.75 * 72, kicker.upper())
    c.setFont("Helvetica-Bold", 30)
    c.setFillColor(INK)
    c.drawString(M, H - 1.25 * 72, title)
    c.setFont("Helvetica", 10)
    c.setFillColor(INK2)
    c.drawString(M, 0.35 * 72, "SkyReroute · CS6650 final project · Ankit Baral, Soham Santra")
    c.drawRightString(W - M, 0.35 * 72, str(n[0]))


def text(paras, x, y, w, style=body):
    for t in paras:
        p = Paragraph(t, style)
        _, h = p.wrap(w, H)
        p.drawOn(c, x, y - h)
        y -= h + style.spaceAfter
    return y


def bullets(items, x, y, w, style=body):
    return text([f"•&nbsp;&nbsp;{t}" for t in items], x, y, w, style)


def img(path, x, y_top, w):
    p = os.path.join(ROOT, path)
    iw, ih = ImageReader(p).getSize()
    h = w * ih / iw
    c.drawImage(p, x, y_top - h, w, h, mask="auto")
    return y_top - h


def table(rows, x, y, widths, cs=None, cbs=None):
    cs, cbs = cs or cell, cbs or cellb
    data = [[Paragraph(str(v), cbs if i == 0 else cs) for v in r] for i, r in enumerate(rows)]
    t = Table(data, colWidths=widths)
    style = [("LINEBELOW", (0, 0), (-1, 0), 1, INK2), ("VALIGN", (0, 0), (-1, -1), "TOP"),
             ("TOPPADDING", (0, 0), (-1, -1), 5), ("BOTTOMPADDING", (0, 0), (-1, -1), 5)]
    for i in range(2, len(rows), 2):
        style.append(("BACKGROUND", (0, i), (-1, i), TINT))
    t.setStyle(TableStyle(style))
    _, h = t.wrap(W, H)
    t.drawOn(c, x, y - h)
    return y - h


TOP = H - 1.65 * 72
CW = W - 2 * M

# 1 title
n[0] += 1
c.setFillColor(colors.white); c.rect(0, 0, W, H, fill=1, stroke=0)
c.setFillColor(ACC); c.rect(0, 0, 0.35 * 72, H, fill=1, stroke=0)
c.setFont("Helvetica-Bold", 54); c.setFillColor(INK); c.drawString(1.2 * 72, H / 2 + 40, "SkyReroute")
c.setFont("Helvetica", 24); c.setFillColor(INK2)
c.drawString(1.2 * 72, H / 2 - 5, "A disruption-first airline booking service")
c.setFont("Helvetica", 16)
c.drawString(1.2 * 72, H / 2 - 60, "Ankit Baral · Soham Santra   |   CS6650 Building Scalable Distributed Systems · December 2026")
c.drawString(1.2 * 72, H / 2 - 85, "github.com/anbaral/cs6650-bsds/tree/main/final-project")

# 2 problem
slide("Booking systems fail exactly when a hub melts down", "Why we built it")
bullets(["Southwest, Dec 2022: ~16,900 cancellations; a record $140M DOT penalty. Delta after CrowdStrike, Jul 2024: ~7,000 cancellations over five days.",
         "Stranded passengers all retry in the same few minutes. Three things go wrong:",
         "&nbsp;&nbsp;&nbsp;&nbsp;<b>Overselling</b>: replicas disagree on who owns a seat",
         "&nbsp;&nbsp;&nbsp;&nbsp;<b>Collapse</b>: queues and retries push the core past capacity, so throughput falls",
         "&nbsp;&nbsp;&nbsp;&nbsp;<b>Unfairness</b>: whoever refreshes fastest wins, not whoever needs the seat most",
         "<b>SkyReroute treats the disruption as the main design case</b>, and we measured each failure mode on AWS."], M, TOP, CW)

# 3 architecture
slide("Architecture", "What we built")
y = bullets(["<b>Gateway</b>: flight → shard routing, priority <b>waiting room</b>, deadline propagation, heartbeat failure detector",
             "<b>Shards</b> of 3 replicas: one leader; a write is acknowledged once a <b>majority</b> stores it; seat holds with TTL; idempotency cache",
             "<b>Fence-then-promote</b> failover: epochs act like Raft terms; old leaders cannot commit and rejoin by truncating",
             "<b>Cancellation stream</b> → priority rebooking engine → notifications",
             "<b>Disruption Copilot</b>: read-only; metrics + events → LLM (rules as fallback) → what is wrong and what to do",
             "One Go binary, standard library only. Prometheus metrics everywhere; Grafana dashboard.",
             "<b>AWS:</b> 8 × c5.large, each shard's replicas in 3 different AZs; separate gateway and load-generator hosts"], M, TOP, CW, ParagraphStyle("b2", parent=body, fontSize=16, leading=21))

# 4 E1
slide(f"E1 · Sharding scales almost linearly, except for a hot spot", "Experiment 1: scaling")
img("figures/aws/e1_scaling.png", M, TOP + 5, 8.0 * 72)
text([f"<b>{f0(sc['uniform-1'])} → {f0(sc['uniform-8'])}</b> bookings/s, 1 → 8 shards: <b>{sc['uniform-8']/(8*sc['uniform-1'])*100:.0f}%</b> of linear.",
      f"Hot spot on 4 shards: <b>{f0(sc['hotspot-4'])}/s</b>, the same as one shard.",
      "Tradeoff: one leader per shard buys exact answers and caps per-shard throughput. Shards recover it, except for a hot flight."],
     M + 8.3 * 72, TOP, CW - 8.3 * 72, ParagraphStyle("b3", parent=body, fontSize=15, leading=20))

# 5 E2
o, w = sg["off"], sg["on"]
slide("E2 · A waiting room keeps the core productive in a 3× surge", "Experiment 2: surge")
img("figures/aws/e2_surge.png", M, TOP + 5, 8.0 * 72)
text([f"<b>Without</b>: goodput collapses; {f0(o['client_timeouts'])} timeouts; {f0(o['wasted_work'])} bookings finished for clients who had left.",
      f"<b>With</b>: runs at capacity, 0 timeouts, healthy <b>{w['recovery_s_after_spike']} s</b> after the surge (vs. {o['recovery_s_after_spike']} s).",
      "Fixed on the way: a second collapse when thousands of orphaned holds expired at once (now batched)."],
     M + 8.3 * 72, TOP, CW - 8.3 * 72, ParagraphStyle("b3", parent=body, fontSize=15, leading=20))


BAD = colors.HexColor("#d4532a"); GOOD = colors.HexColor("#1a9e6e"); MUTE = colors.HexColor("#a8a7a2")
R = 22


def arrow(x1, y1, x2, y2, col=INK2, dash=False, label=None, lab_dx=0, lab_dy=4, w=1.6):
    import math
    c.saveState()
    c.setStrokeColor(col); c.setFillColor(col); c.setLineWidth(w)
    if dash:
        c.setDash(4, 3)
    a = math.atan2(y2 - y1, x2 - x1)
    hx, hy = x2 - 9 * math.cos(a), y2 - 9 * math.sin(a)
    c.line(x1, y1, hx, hy)
    c.setDash()
    pth = c.beginPath()
    pth.moveTo(x2, y2)
    pth.lineTo(hx + 4.5 * math.sin(a), hy - 4.5 * math.cos(a))
    pth.lineTo(hx - 4.5 * math.sin(a), hy + 4.5 * math.cos(a))
    pth.close()
    c.drawPath(pth, fill=1, stroke=0)
    if label:
        c.setFont("Helvetica", 10.5)
        c.drawCentredString((x1 + x2) / 2 + lab_dx, (y1 + y2) / 2 + lab_dy, label)
    c.restoreState()


def mark(x, y, ok):
    c.saveState()
    c.setStrokeColor(GOOD if ok else BAD); c.setLineWidth(2.4); c.setLineCap(1)
    if ok:
        c.line(x - 5, y + 4, x - 1.5, y); c.line(x - 1.5, y, x + 5, y + 9)
    else:
        c.line(x - 4, y, x + 4, y + 8); c.line(x - 4, y + 8, x + 4, y)
    c.restoreState()


def node(x, y, name, sub, kind):
    """kind: leader | follower | frozen | stale"""
    c.saveState()
    fill = {"leader": ACC, "follower": colors.white, "frozen": TINT, "stale": colors.white}[kind]
    stroke = {"leader": ACC, "follower": ACC, "frozen": MUTE, "stale": BAD}[kind]
    c.setFillColor(fill); c.setStrokeColor(stroke); c.setLineWidth(2)
    if kind == "frozen":
        c.setDash(3, 2)
    c.circle(x, y, R, fill=1, stroke=1)
    c.setDash()
    c.setFillColor(colors.white if kind == "leader" else (MUTE if kind == "frozen" else INK))
    c.setFont("Helvetica-Bold", 17)
    c.drawCentredString(x, y - 6, name)
    c.setFillColor(BAD if kind == "stale" else INK2)
    c.setFont("Helvetica", 11)
    c.drawCentredString(x, y - R - 14, sub)
    c.restoreState()


def gateway(cx, y):
    c.saveState()
    c.setFillColor(TINT); c.setStrokeColor(INK2); c.setLineWidth(1)
    c.roundRect(cx - 42, y - 13, 84, 26, 5, fill=1, stroke=1)
    c.setFillColor(INK); c.setFont("Helvetica-Bold", 12)
    c.drawCentredString(cx, y - 4, "gateway")
    c.restoreState()


# fencing diagram
slide("Failover without split brain: fence, then promote", "Inventory core: how failover stays safe")
PW = CW / 4
TOP4 = TOP - 10
GY, NY, CAP = TOP4 - 32, TOP4 - 122, TOP4 - 170
capst = ParagraphStyle("cap4", parent=body, fontSize=12.5, leading=15.5, textColor=INK, spaceAfter=0)
steps = [("1  Detect", "Leader A freezes. The gateway misses 3 heartbeats, 100 ms apart."),
         ("2  Fence a majority", "Gateway asks every replica to move to epoch 6. B and C agree: a majority. Each epoch is granted only once, like a vote."),
         ("3  Promote", "The most up-to-date fenced replica (B) becomes leader and commits a no-op. About 250 ms after the fault."),
         ("4  Old leader wakes", "A still thinks it leads epoch 5. B and C refuse it, so none of its writes reaches a majority or is acked. A truncates its uncommitted tail and rejoins as a follower.")]
for i, (hd, cap) in enumerate(steps):
    x0 = M + i * PW
    cx = x0 + PW / 2
    xa, xb, xc = cx - 66, cx, cx + 66
    if i:
        c.setStrokeColor(RULE); c.setLineWidth(1); c.line(x0, TOP4 + 14, x0, CAP - 70)
    c.setFillColor(ACC); c.setFont("Helvetica-Bold", 15); c.drawString(x0 + 10, TOP4, hd)
    if i < 3:
        gateway(cx, GY)
    if i == 0:
        node(xa, NY, "A", "leader · e5", "frozen")
        node(xb, NY, "B", "e5", "follower"); node(xc, NY, "C", "e5", "follower")
        arrow(cx - 20, GY - 13, xa + 8, NY + R + 2, MUTE, dash=True)
        for k in range(3):
            mark(cx - 52 + k * 11 - 4, GY - 40, False)
        c.setFont("Helvetica", 10.5); c.setFillColor(INK2); c.drawString(cx - 10, GY - 44, "no reply ×3 (300 ms)")
    elif i == 1:
        node(xa, NY, "A", "frozen · e5", "frozen")
        node(xb, NY, "B", "e6", "follower"); node(xc, NY, "C", "e6", "follower")
        arrow(cx - 20, GY - 13, xa + 8, NY + R + 2, MUTE, dash=True)
        arrow(cx, GY - 13, xb, NY + R + 2, ACC)
        arrow(cx + 20, GY - 13, xc - 8, NY + R + 2, ACC)
        c.setFont("Helvetica-Bold", 10.5); c.setFillColor(ACC); c.drawString(cx + 44, GY - 24, "fence e6")
        mark(xb + R + 4, NY + R - 2, True); mark(xc + R + 4, NY + R - 2, True)
    elif i == 2:
        node(xa, NY, "A", "frozen · e5", "frozen")
        node(xb, NY, "B", "leader · e6", "leader"); node(xc, NY, "C", "e6", "follower")
        arrow(cx, GY - 13, xb, NY + R + 2, ACC, label="promote", lab_dx=-30, lab_dy=-2)
        arrow(xb + R + 1, NY, xc - R - 1, NY, ACC, label="no-op", lab_dy=27)
    else:
        node(xa, NY + 22, "A", "", "stale")
        c.setFont("Helvetica", 11); c.setFillColor(BAD); c.drawCentredString(xa, NY - 14, "stale · e5")
        node(xb, NY, "B", "leader · e6", "leader"); node(xc, NY, "C", "e6", "follower")
        arrow(xa + R - 2, NY + 30, xb - R + 2, NY + 8, BAD)
        c.setFont("Helvetica", 11); c.setFillColor(BAD); c.drawString(x0 + 10, GY - 4, "A sends appends at e5:")
        mark((xa + xb) / 2 + 8, NY + 24, False)
        pth = c.beginPath(); pth.moveTo(xa + 14, NY + 22 + R - 4)
        pth.curveTo(xa + 40, NY + 95, xc - 30, NY + 95, xc - 6, NY + R + 4)
        c.setStrokeColor(BAD); c.setLineWidth(1.6); c.drawPath(pth, fill=0, stroke=1)
        mark(cx + 30, NY + 78, False)
    p = Paragraph(cap, capst)
    _, h = p.wrap(PW - 20, H)
    p.drawOn(c, x0 + 10, CAP - h)

why = ParagraphStyle("why", parent=body, fontSize=14.5, leading=19, spaceAfter=3)
y = bullets(["<b>Why it is safe:</b> a replica that accepted epoch 6 refuses anything from epoch 5, and any two majorities of 3 share a replica, so an old leader can never again reach a majority.",
             f"<b>Measured on AWS:</b> promotion in {rng([x['promoted_after_ms'] for x in fo])} ms; <b>0 of {f0(sum(r['stale_leader_write_attempts'] for r in pr))}</b> writes sent to a resumed old leader were acknowledged; with 2 of 3 replicas down, promotion is refused."],
            M, CAP - 78, CW, why)
text(["Planned etcd leases; built fence-then-promote instead: same safety for our failure model, ~250 ms failover instead of a multi-second lease, no extra cluster. Cost: the gateway is the only coordinator."], M, y - 2, CW, small)

# 6 E3 + E4
ct = lambda m, k: A1["contention"][m][k] + A2["contention"][m][k]
slide("E3 / E4 · Never sell a seat twice, even across a failover", "Experiments 3 and 4: consistency and failover")
yb = img("figures/aws/e4_failover.png", M, TOP + 8, 7.8 * 72)
text([f"E4: SIGKILL the shard-0 leader under load. Bookings on that shard stop for about {rng([x['client_gap_ms'] for x in fo])} ms, then resume on the new leader; the other shards never notice."],
     M + 8.0 * 72, TOP - 0.1 * 72, CW - 8.0 * 72, ParagraphStyle("b6", parent=body, fontSize=15, leading=20))
cell6 = ParagraphStyle("c6", parent=cell, fontSize=13.5, leading=16.5)
cellb6 = ParagraphStyle("cb6", parent=cell6, fontName="Helvetica-Bold")
table([["", "Result (two AWS runs)"],
       ["E3: 200 seats, 1,500 passengers at once", f"SkyReroute: <b>0</b> double-sold in 10 trials. Any-replica baseline: <b>{rng(ct('naive','double_sold_seats'))}</b> seats sold twice per trial"],
       ["E4: kill a shard leader under load", f"promoted in <b>{rng([x['promoted_after_ms'] for x in fo])} ms</b>; client gap {rng([x['client_gap_ms'] for x in fo])} ms; <b>0</b> lost of {f0(sum(x['acked_bookings'] for x in fo))}"],
       ["E4b: freeze the leader, resume it, write to it", f"<b>0 of {f0(sum(r['stale_leader_write_attempts'] for r in pr))}</b> stale-leader writes acknowledged; it rejoins in ≤{max(r['catchup_ms'] for r in pr)/1000:.1f} s"],
       ["E4b: kill 2 of 3 replicas", "promotion <b>refused</b> every time; that shard stops, the others keep booking"]],
      M, yb - 6, [4.1 * 72, CW - 4.1 * 72], cell6, cellb6)

# 7 E5
slide("E5 · Priority rebooking: fair by need, and someone pays", "Experiment 5: fairness")
img("figures/aws/e5_fairness.png", M, TOP + 5, 8.0 * 72)
fm = lambda pol, p, k: st.mean(fair[f"{pol}_P{p}"][k])
text([f"900 stranded passengers, 360 same-day seats.",
      f"P0 same-day: <b>{fm('priority',0,'same'):.0f}%</b> vs. {fm('fcfs',0,'same'):.0f}% first-come-first-served; wait {fm('fcfs',0,'wait'):.1f} s → {fm('priority',0,'wait'):.1f} s.",
      f"Flexible P2 passengers pay: {fm('priority',2,'same'):.0f}% same-day."],
     M + 8.3 * 72, TOP, CW - 8.3 * 72, ParagraphStyle("b3", parent=body, fontSize=15, leading=20))

# observability
slide("Observability: seeing an incident as it happens", "Platform")
img("figures/grafana_dashboard.png", M, TOP + 10, 6.3 * 72)
text(["Every process exports Prometheus metrics; Prometheus + Grafana in Docker Compose (<font face='Courier'>deploy/observability</font>).",
      "<b>bench demo</b> plays a script: a 1.8× surge, then a leader crash on shard 1, then a frozen leader on shard 2.",
      "The live Copilot reported, in order: <i>overload → add capacity</i>; <i>leader failover on shard 1</i>; <i>failover + stale leader rejoined on shard 2 → inspect old leader host</i>.",
      "Gateway trace ids and failover events (<font face='Courier'>/events</font>) tie a client request to the shard that served it."],
     M + 6.6 * 72, TOP, CW - 6.6 * 72, ParagraphStyle("b3", parent=body, fontSize=14, leading=18.5))

# 8 E6
LLM_FINDING = "Local 3B model (Bedrock is blocked in Learner Lab)"
if "llm" in EV:
    pc = {x["condition"]: x for x in EV["llm"]["per_condition"]}
    tot = lambda k: pc[k]["tp"] + pc[k]["fn"]
    LLM_FINDING = (f"The local 3B model (Bedrock is blocked in Learner Lab) reads events, not numbers: <b>{pc['leader_failover']['tp']}/{tot('leader_failover')}</b> failovers found, "
                   f"<b>{pc['overload']['tp']}/{tot('overload')}</b> overloads, <b>{pc['hot_shard']['tp']}/{tot('hot_shard')}</b> hot shards")
slide("E6 · Copilot: the LLM explains, code decides", "Experiment 6: AI copilot")
if EV:
    rows = [["", "Conditions right", "Actions right", "p50 latency", "Fallback"]]
    for k, name in (("rules", "Rules only"), ("llm", "Local LLM"), ("broken", "LLM down")):
        if k in EV:
            e = EV[k]
            rows.append([name, f"{e['exact_conditions_pct']:.0f}%", f"{e['actions_pct']:.0f}%", f"{e['latency_p50_ms']:,.0f} ms", f"{e['fallback_pct']:.0f}%"])
    y = table(rows, M, TOP, [2.6 * 72, 2.2 * 72, 2.0 * 72, 2.0 * 72, 1.6 * 72])
else:
    y = TOP
bullets(["Off the booking path: a read-only process reads /metrics and failover events → ~3.6 KB digest → fixed list of conditions and actions",
         "33 incidents staged on a live cluster (11 scenarios incl. 2 held out); every answer is checkable",
         LLM_FINDING,
         "A hung model or a bad answer falls back to rules within the timeout; polling 10×/s did not move booking p99"], M, y - 12, CW,
        ParagraphStyle("b4", parent=body, fontSize=15, leading=20))

# 9 E7
w0 = [r for r in WC if not r["admission"]]; w1 = [r for r in WC if r["admission"]]
col = lambda rs, k: [r[k] for r in rs]
slide("E7 · Everything at once: safe, but a hot flight is the real limit", "Experiment 7: hub meltdown")
img("figures/aws-final/e7_worstcase.png", M, TOP + 10, 6.6 * 72)
text(["Hot spot + 2× surge + frozen leader + abandoned holds, on AWS.",
      f"<b>0</b> lost, <b>0</b> double-sold, <b>0 of {f0(sum(col(WC,'stale_leader_write_attempts')))}</b> stale writes acknowledged.",
      f"Waiting room: hot-shard surge bookings {rng(col(w0,'hot_surge_booked'))} → <b>{rng(col(w1,'hot_surge_booked'))}</b>; timeouts ~{f0(st.mean(col(w0,'client_timeouts')))} → {rng(col(w1,'client_timeouts'))}.",
      f"But P0 surge success only <b>{rng(col(w1,'P0_surge_success_pct'))}%</b>: one leader owns every seat of a hot flight. Next step: split hot flights across leaders."],
     M + 6.9 * 72, TOP, CW - 6.9 * 72, ParagraphStyle("b3", parent=body, fontSize=15, leading=20))

# 10 process
slide("How we worked", "Project management")
bullets(["Split by failure mode: Soham owned the inventory core (replication, fencing, failover; E3/E4/E4b/E7); Ankit owned the gateway, waiting room, rebooking, platform, AWS and the Copilot (E1/E2/E5/E6)",
         "Each was the other's reviewer: every change through a pull request; review found real bugs (idle leaders stepping down, a /status lock stall)",
         "Every number in a report is read from committed JSON by a script",
         "Changed course when evidence said so: etcd → fence-then-promote; Terraform/Kinesis → one teardown-safe EC2 script; Bedrock blocked → a local model behind the same interface",
         "Cut: OpenTelemetry/Jaeger and k6 (our open-loop generator and per-shard metrics did the job)"], M, TOP, CW, ParagraphStyle("b5", parent=body, fontSize=16, leading=21))

# 11 lessons
slide("What we learned", "Takeaways")
bullets(["<b>Overload is a design problem at the edge</b>: refusing early beats serving late (E2, E7)",
         "<b>Consistency has a measurable price and a measurable payoff</b>: a per-shard ceiling (E1) for zero oversells (E3)",
         "<b>Fast failure detection is safe only with fencing</b>: the zero in E4b is the result that matters",
         "<b>Sharding cannot fix a hot key</b>: E1 and E7 hit the same wall",
         "<b>Use the LLM for explanation, not decisions</b>: fixed outputs, a validator, a timeout and a deterministic fallback (E6)",
         "Limits: single coordinator; simulated 5 ms disk; process faults only, no network partitions"], M, TOP, CW)

c.save()
print("wrote", os.path.join(OUTDIR, "SkyReroute_Slides.pdf"), f"({n[0]} slides)")
