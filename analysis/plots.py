"""Turn results/*.json into figures/*.png and results/summary.json.

Usage: plots.py [results_dir] [figures_dir]   (e.g. results/aws figures/aws)
"""
import gzip, json, math, os, statistics as st, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, sys.argv[1] if len(sys.argv) > 1 else "results")
FIG = os.path.join(ROOT, sys.argv[2] if len(sys.argv) > 2 else "figures")
os.makedirs(FIG, exist_ok=True)

BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"
INK, INK2, GRID, SURF = "#0b0b0b", "#52514e", "#e4e3df", "#fcfcfb"
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "axes.edgecolor": INK2, "axes.labelcolor": INK2,
    "xtick.color": INK2, "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "figure.facecolor": "white", "axes.facecolor": "white", "lines.linewidth": 2,
    "axes.titlesize": 10, "axes.titleweight": "bold", "axes.titlecolor": INK, "legend.frameon": False,
})

def load(name):
    path = os.path.join(RES, name + ".json")
    if not os.path.exists(path) and os.path.exists(path + ".gz"):
        with gzip.open(path + ".gz", "rt") as f:
            return json.load(f)
    with open(path) as f:
        return json.load(f)

def pct(xs, p):
    if not xs:
        return float("nan")
    s = sorted(xs)
    return s[max(0, math.ceil(p / 100 * len(s)) - 1)]

summary = {}

# ---------------- E1 scaling ----------------
rows = load("scaling")
uni = [r for r in rows if r["label"].startswith("uniform")]
hot = [r for r in rows if r["label"].startswith("hotspot")][0]
fig, (a1, a2) = plt.subplots(1, 2, figsize=(7.2, 2.7))
xs = [str(r["shards"]) for r in uni] + ["4\n(hot spot)"]
ys = [r["bookings_per_sec"] for r in uni] + [hot["bookings_per_sec"]]
cols = [BLUE] * len(uni) + [ORANGE]
bars = a1.bar(xs, ys, color=cols, width=0.6, edgecolor="white", linewidth=2)
for b, y in zip(bars, ys):
    a1.text(b.get_x() + b.get_width() / 2, y + max(ys) * 0.02, f"{y:.0f}", ha="center", color=INK, fontsize=8)
ideal = [uni[0]["bookings_per_sec"] * r["shards"] for r in uni]
a1.plot(range(len(uni)), ideal, color=INK2, linestyle=":", linewidth=1.2, label="ideal linear")
a1.set_title("Throughput vs. shards")
a1.set_ylabel("confirmed bookings / s")
a1.set_xlabel("shards (3 replicas each)")
a1.legend(loc="upper left", fontsize=8)
sh = [r["shards"] for r in uni]
for key, c, lab in (("p50_ms", BLUE, "p50"), ("p95_ms", AQUA, "p95"), ("p99_ms", ORANGE, "p99")):
    a2.plot(sh, [r[key] for r in uni], marker="o", markersize=5, color=c, label=lab)
a2.set_xscale("log", base=2)
a2.set_xticks(sh, [str(s) for s in sh])
a2.set_title("Booking latency at saturation")
a2.set_ylabel("hold + confirm latency (ms)")
a2.set_xlabel("shards")
a2.legend(fontsize=8)
fig.tight_layout()
fig.savefig(os.path.join(FIG, "e1_scaling.png"), dpi=200)
summary["scaling"] = rows

# ---------------- E2 surge ----------------
runs = load("surge")
fig, (a1, a2) = plt.subplots(1, 2, figsize=(7.2, 2.8))
surge_sum = []
for r in runs:
    evs = r["events"]
    T = int(math.ceil(r["profile"][-1][1])) - 1
    good = [0] * T
    lat = [[] for _ in range(T)]
    for e in evs:
        s = int(e["done_s"])
        if e["outcome"] == "booked" and s < T:
            good[s] += 1
            lat[int(e["arrive_s"])].append(e["lat_ms"])
    c = BLUE if r["admission"] else ORANGE
    lab = "with waiting room" if r["admission"] else "no admission control"
    a1.plot(range(T), good, color=c, label=lab)
    p99 = [pct(l, 99) if l else float("nan") for l in lat]
    a2.plot(range(T), p99, color=c, label=lab)
    booked = sum(1 for e in evs if e["outcome"] == "booked")
    spike = r["profile"][1]
    sp = [e for e in evs if spike[0] <= e["arrive_s"] < spike[1]]
    post = [e for e in evs if e["arrive_s"] >= spike[1]]
    base_lat = [e["lat_ms"] for e in evs if e["arrive_s"] < spike[0] and e["outcome"] == "booked"]
    # recovery: first second after spike end where p99 of arrivals <= 2x pre-spike p99 and all arrivals booked
    b99 = pct(base_lat, 99)
    # recovery: first second after the spike from which EVERY later second is healthy
    # (all arrivals booked and p99 <= 2x pre-spike p99)
    def healthy(s):
        arr = [e for e in evs if s <= e["arrive_s"] < s + 1]
        return bool(arr) and all(e["outcome"] == "booked" for e in arr) and pct([e["lat_ms"] for e in arr], 99) <= 2 * b99
    hs = [healthy(s) for s in range(int(spike[1]), T)]
    rec = None
    for i in range(len(hs)):
        if all(hs[i:]):
            rec = i
            break
    first_ok = next((i for i, h in enumerate(hs) if h), None)
    relapse = None
    if first_ok is not None:
        relapse = next((int(spike[1]) + i for i in range(first_ok, len(hs)) if not hs[i]), None)
    ex = r.get("expiry_samples", [])
    inc = [ex[i] - (ex[i - 1] if i else 0) for i in range(len(ex))]
    storm = next((i + 1 for i, v in enumerate(inc) if v > 100), None)
    surge_sum.append({
        "admission": r["admission"], "capacity_bps": r["capacity_bps"], "arrivals": len(evs), "booked": booked,
        "spike_arrivals": len(sp), "spike_booked": sum(1 for e in sp if e["outcome"] == "booked"),
        "post_arrivals": len(post), "post_booked": sum(1 for e in post if e["outcome"] == "booked"),
        "base_p99_ms": b99, "spike_p99_ms_booked": pct([e["lat_ms"] for e in sp if e["outcome"] == "booked"], 99),
        "peak_goodput": max(good), "recovery_s_after_spike": rec, "first_healthy_s_after_spike": first_ok,
        "relapse_at_s": relapse, "holds_expired": r.get("holds_expired"), "expiry_storm_start_s": storm,
        "spike_end_s": spike[1], "wasted_work": r["wasted_work"],
        "rejected_429": r["rejected_429"], "client_requests": r["client_requests"], "client_timeouts": r["client_timeouts"],
        "gave_up": sum(1 for e in evs if e["outcome"] == "gave_up"),
    })
for a in (a1, a2):
    sp = runs[0]["profile"][1]
    a.axvspan(sp[0], sp[1], color=GRID, alpha=0.6, linewidth=0)
off_ = [x for x in surge_sum if not x["admission"]][0]
if off_["expiry_storm_start_s"]:
    xs_ = off_["expiry_storm_start_s"]
    a1.annotate(f"hold-expiry storm:\n{off_['holds_expired']:,.0f} orphaned holds\nreleased from t≈{xs_} s", xy=(xs_ + 1, 90), xytext=(37, 205),
                fontsize=7, color=INK, arrowprops=dict(arrowstyle="->", color=INK2, lw=0.8))
a1.axhline(runs[0]["capacity_bps"], color=INK2, linestyle=":", linewidth=1.2)
a1.text(1, runs[0]["capacity_bps"] * 0.93, "measured capacity", color=INK2, fontsize=7.5, va="top")
a1.set_title("Goodput during a 3x cancellation surge")
a1.set_ylabel("bookings completed / s")
a1.set_xlabel("time (s); grey = surge window")
a1.legend(fontsize=7.5, loc="upper left")
a2.set_yscale("log")
a2.set_title("p99 latency of successful bookings")
a2.set_ylabel("ms (log scale)")
a2.set_xlabel("time (s)")
fig.tight_layout()
fig.savefig(os.path.join(FIG, "e2_surge.png"), dpi=200)
summary["surge"] = surge_sum

# ---------------- E3 contention ----------------
tr = load("contention")
cs = {}
for m in ("naive", "safe"):
    t = [x for x in tr if x["mode"] == m]
    cs[m] = {k: [x[k] for x in t] for k in t[0] if isinstance(t[0][k], int)}
summary["contention"] = cs

# ---------------- E4 failover ----------------
fo = load("failover")
t0 = fo[0]
fig, a = plt.subplots(figsize=(7.2, 2.4))
bins = {}
for e in t0["events_shard0"]:
    if e["outcome"] == "booked":
        b = round(math.floor((e["done_s"] - t0["kill_at_s"]) * 10) / 10, 1)
        bins[b] = bins.get(b, 0) + 1
xs = [x / 10 for x in range(-30, 51)]
a.bar(xs, [bins.get(round(x, 1), 0) * 10 for x in xs], width=0.08, color=BLUE, edgecolor="white", linewidth=0.5)
a.axvline(0, color=ORANGE, linewidth=1.5)
a.set_ylim(0, a.get_ylim()[1] * 1.25)
a.text(-0.08, a.get_ylim()[1] * 0.9, "leader killed (SIGKILL)", color=INK, fontsize=7.5, ha="right")
pr = t0["promoted_after_ms"] / 1000
a.axvline(pr, color=AQUA, linewidth=1.5)
a.text(pr + 0.08, a.get_ylim()[1] * 0.9, f"follower promoted (+{t0['promoted_after_ms']:.0f} ms)", color=INK, fontsize=7.5)
a.set_title("Shard 0 bookings completed around a leader crash (trial 1)")
a.set_xlabel("seconds relative to crash")
a.set_ylabel("bookings / s (100 ms bins)")
fig.tight_layout()
fig.savefig(os.path.join(FIG, "e4_failover.png"), dpi=200)
summary["failover"] = [{k: v for k, v in x.items() if k != "events_shard0"} for x in fo]

# ---------------- E5 fairness ----------------
fr = load("fairness")
agg = {}
for run in fr:
    for p in range(3):
        g = [x for x in run["results"] if x["priority"] == p]
        d = agg.setdefault((run["policy"], p), {"same": [], "wait": [], "p95": [], "n": []})
        d["same"].append(100 * sum(x["same_day"] for x in g) / len(g))
        d["wait"].append(st.mean(x["wait_ms"] for x in g) / 1000)
        d["p95"].append(pct([x["wait_ms"] for x in g], 95) / 1000)
        d["n"].append(len(g))
fig, (a1, a2) = plt.subplots(1, 2, figsize=(7.2, 2.7))
groups = ["P0\nconnection /\nspecial needs", "P1\nmust travel\ntoday", "P2\nflexible"]
w = 0.36
for i, (pol, c, lab) in enumerate((("fcfs", ORANGE, "first-come-first-served"), ("priority", BLUE, "SkyReroute priority"))):
    xs = [p + (i - 0.5) * w for p in range(3)]
    s = [st.mean(agg[(pol, p)]["same"]) for p in range(3)]
    m = [st.mean(agg[(pol, p)]["wait"]) for p in range(3)]
    b1 = a1.bar(xs, s, width=w, color=c, label=lab, edgecolor="white", linewidth=2)
    b2 = a2.bar(xs, m, width=w, color=c, label=lab, edgecolor="white", linewidth=2)
    for b, y in zip(b1, s):
        a1.text(b.get_x() + b.get_width() / 2, y + 2, f"{y:.0f}%", ha="center", fontsize=7.5, color=INK)
    for b, y in zip(b2, m):
        a2.text(b.get_x() + b.get_width() / 2, y + 0.15, f"{y:.1f}", ha="center", fontsize=7.5, color=INK)
for a in (a1, a2):
    a.set_xticks(range(3), groups, fontsize=7.5)
a1.set_ylim(0, 115)
a1.set_title("Rebooked onto a same-day flight")
a1.set_ylabel("% of group")
a2.set_title("Mean time to confirmed rebooking")
a2.set_ylabel("seconds after cancellation")
a1.legend(fontsize=7.5, loc="upper right")
fig.tight_layout()
fig.savefig(os.path.join(FIG, "e5_fairness.png"), dpi=200)
summary["fairness"] = {f"{k[0]}_P{k[1]}": {kk: (st.mean(vv), min(vv), max(vv)) for kk, vv in v.items()} for k, v in agg.items()}
summary["fairness_meta"] = [{k: r[k] for k in ("policy", "trial", "same_day_seats", "notify_lag_max", "notify_done_ms", "rebook_done_ms")} for r in fr]

with open(os.path.join(RES, "summary.json"), "w") as f:
    json.dump(summary, f, indent=2, default=str)
print(json.dumps({k: summary[k] for k in ("surge", "failover", "fairness", "fairness_meta")}, indent=1, default=str))
print(json.dumps(summary["contention"]))
