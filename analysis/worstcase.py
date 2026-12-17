"""Plot the combined worst-case run (E7) and print a summary table.

Usage: worstcase.py [results_dir] [figures_dir]   (default: results/after-fixes figures)
Reads <results_dir>/worstcase.json, writes <figures_dir>/e7_worstcase.png and
<results_dir>/worstcase_summary.json.
"""
import json, os, statistics as st, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, sys.argv[1] if len(sys.argv) > 1 else "results/after-fixes")
FIG = os.path.join(ROOT, sys.argv[2] if len(sys.argv) > 2 else "figures")
os.makedirs(FIG, exist_ok=True)

BLUE, ORANGE, AQUA, GREY = "#2a78d6", "#eb6834", "#1baf7a", "#b9b8b3"
INK, INK2, GRID = "#0b0b0b", "#52514e", "#e4e3df"
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9, "axes.edgecolor": INK2, "axes.labelcolor": INK2,
    "xtick.color": INK2, "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6, "axes.axisbelow": True,
    "axes.titlesize": 10, "axes.titleweight": "bold", "axes.titlecolor": INK, "legend.frameon": False,
    "lines.linewidth": 1.8,
})

runs = json.load(open(os.path.join(RES, "worstcase.json")))
first = {adm: next(r for r in runs if r["admission"] == adm) for adm in (False, True)}

fig = plt.figure(figsize=(7.4, 5.0))
gs = fig.add_gridspec(2, 2, height_ratios=[1, 0.9])
ymax = max(max(s["goodput_hot"] + s["goodput_other"] for s in r["seconds"]) for r in first.values()) * 1.15
for col, adm in enumerate((False, True)):
    r = first[adm]
    a = fig.add_subplot(gs[0, col])
    t = [s["t"] for s in r["seconds"]]
    sp = r["profile"][1]
    a.axvspan(sp[0], sp[1], color=GRID, alpha=0.7, linewidth=0)
    a.axvspan(r["fault_at_s"], r["resume_at_s"], color=ORANGE, alpha=0.12, linewidth=0)
    a.bar(t, [s["holds_expired_hot"] / 10 for s in r["seconds"]], width=0.8, color=GREY, label="holds expired on shard 0 (÷10)")
    a.plot(t, [s["goodput_hot"] for s in r["seconds"]], color=ORANGE, label="hot shard 0")
    a.plot(t, [s["goodput_other"] for s in r["seconds"]], color=BLUE, label="shards 1–3")
    a.set_ylim(0, ymax)
    a.set_title("No admission control" if not adm else "With waiting room")
    a.set_xlabel("time (s); grey = surge, orange = leader frozen")
    if col == 0:
        a.set_ylabel("bookings completed / s")
        a.legend(fontsize=7, loc="upper right")

# surge-time success by priority (mean over trials)
a = fig.add_subplot(gs[1, :])
w = 0.36
for i, adm in enumerate((False, True)):
    rs = [r for r in runs if r["admission"] == adm]
    ys = [st.mean(r["by_priority"][p]["surge_success_pct"] for r in rs) for p in range(3)]
    xs = [p + (i - 0.5) * w for p in range(3)]
    bars = a.bar(xs, ys, width=w, color=BLUE if adm else ORANGE, edgecolor="white", linewidth=2,
                 label="with waiting room" if adm else "no admission control")
    for b, y in zip(bars, ys):
        a.text(b.get_x() + b.get_width() / 2, y + 1.5, f"{y:.0f}%", ha="center", fontsize=7.5, color=INK)
a.set_xticks(range(3), ["P0 (connection / special needs)", "P1 (must travel today)", "P2 (flexible)"], fontsize=8)
a.set_ylim(0, 110)
a.set_ylabel("% booked")
a.set_title("Passengers who arrived during the surge and got a seat (all shards, mean of trials)")
a.legend(fontsize=7.5, loc="upper right")
fig.tight_layout()
out = os.path.join(FIG, "e7_worstcase.png")
fig.savefig(out, dpi=200)
print("wrote", out)

keys = ["arrivals", "booked", "abandoned", "gave_up", "hot_surge_booked", "other_shards_surge_success_pct",
        "hot_recovery_s_after_surge", "other_recovery_s_after_surge", "promoted_after_ms", "failover_refused",
        "stale_leader_write_attempts", "stale_leader_write_acks", "catchup_ms", "truncated_entries",
        "lost_bookings", "double_sold_seats", "duplicate_bookings", "replica_divergent_seats_shard0",
        "wasted_work", "rejected_429", "client_timeouts", "client_retries", "holds_expired", "reaper_writes",
        "deadline_dropped", "leader_stepdowns", "leader_resumes"]
summary = []
for r in runs:
    row = {"admission": r["admission"], "trial": r["trial"]}
    row.update({k: r[k] for k in keys})
    for p in r["by_priority"]:
        row[f"P{p['priority']}_success_pct"] = p["success_pct"]
        row[f"P{p['priority']}_surge_success_pct"] = p["surge_success_pct"]
        row[f"P{p['priority']}_p99_ms"] = p["p99_ms"]
    summary.append(row)
with open(os.path.join(RES, "worstcase_summary.json"), "w") as f:
    json.dump(summary, f, indent=2)
for row in summary:
    print(json.dumps(row))
