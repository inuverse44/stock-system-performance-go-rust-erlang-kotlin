import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

RES = Path(sys.argv[1])
OUT = Path(sys.argv[2])
OUT.mkdir(parents=True, exist_ok=True)

SCENES = RES / "19771cd4-20261212-094103" / "scenes"
RAMPD = RES / "c3d735b1-20261212-161136" / "rampd"
QCMP = RES / "e36147a9-20261213-060056"
ERL4 = RES / "d0dc5533-20261213-091123"

LANGS = ["go", "rust", "kotlin", "erlang"]
NAME = {"go": "Go", "rust": "Rust", "kotlin": "Kotlin", "erlang": "Erlang"}
COLOR = {"go": "#005AFF", "rust": "#FF4B00", "kotlin": "#990099", "erlang": "#000000"}
MARK = {"go": "o", "rust": "s", "kotlin": "^", "erlang": "D"}
LINE = {"go": "-", "rust": "--", "kotlin": "-.", "erlang": ":"}
FG = "#020617"
MUTED = "#475569"
GRID = "#E2E8F0"
REF = "#84919E"
LIGHT = "#C8C8CB"

plt.rcParams.update({
    "font.family": ["Noto Sans", "DejaVu Sans"],
    "font.size": 9,
    "axes.edgecolor": MUTED,
    "axes.labelcolor": FG,
    "xtick.color": MUTED,
    "ytick.color": MUTED,
    "text.color": FG,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.color": GRID,
    "grid.linewidth": 0.6,
    "legend.frameon": False,
    "figure.facecolor": "#FFFFFF",
    "axes.facecolor": "#FFFFFF",
    "savefig.bbox": "tight",
    "pdf.fonttype": 42,
})

thousands = FuncFormatter(lambda v, _: f"{int(v):,}")


def save(fig, name):
    fig.savefig(OUT / f"{name}.pdf")
    fig.savefig(OUT / f"{name}.png", dpi=200)
    plt.close(fig)


def read_bounds(path):
    rows = {}
    for line in path.read_text().splitlines():
        lang, lo, hi, kind = line.split("\t")
        rows[lang] = (int(lo), int(hi), kind)
    return rows


def fig_scenes():
    order = ["calm", "peak", "purchase", "overlap", "ramp"]
    label = {
        "calm": "calm\n2/s, 5 min",
        "peak": "peak\n40/s, 10 min",
        "purchase": "purchase\n2/s + 5,000 burst",
        "overlap": "overlap\n40/s + 5,000 burst",
        "ramp": "ramp\n10 to 200/s",
    }
    offs = {"go": 0.24, "rust": 0.08, "kotlin": -0.08, "erlang": -0.24}
    fig, ax = plt.subplots(figsize=(6.2, 3.4))
    for i, sc in enumerate(order):
        y = len(order) - 1 - i
        for lang in LANGS:
            d = json.loads((SCENES / f"{sc}-{lang}-1.json").read_text())
            v = d["sched_latency_p99_ns"] / 1e6 if "sched_latency_p99_ns" in d else d["ingest_latency_sched"]["p99_us"] / 1e3
            ax.plot(v, y + offs[lang], MARK[lang], color=COLOR[lang], ms=6,
                    mec="#FFFFFF", mew=0.8, label=NAME[lang] if i == 0 else None)
    ax.axvline(1000, color=REF, lw=1.2, ls="--")
    ax.text(900, len(order) - 0.45, "limit 1,000 ms", color=MUTED, ha="right", va="center", fontsize=8)
    ax.set_xscale("log")
    ax.set_xlim(0.05, 2000)
    ax.set_xticks([0.1, 1, 10, 100, 1000])
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ax.set_yticks(range(len(order)))
    ax.set_yticklabels([label[s] for s in reversed(order)])
    ax.set_ylim(-0.6, len(order) - 0.2)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("p99 lag from scheduled arrival to applied (ms, log scale)")
    ax.legend(loc="lower right", ncol=4, bbox_to_anchor=(1.0, 1.0), handletextpad=0.3, columnspacing=1.0)
    save(fig, "fig-scenes-p99")


def fig_rampd():
    fig, ax = plt.subplots(figsize=(6.2, 3.0))
    for lang in LANGS:
        d = json.loads((RAMPD / f"limit-{lang}-1.json").read_text())
        xs = [s["rate"] for s in d["steps"]]
        ys = [s["min_fraction"] * 100 for s in d["steps"]]
        ax.plot(xs, ys, LINE[lang], color=COLOR[lang], lw=1.6, marker=MARK[lang], ms=5,
                mec="#FFFFFF", mew=0.6, label=NAME[lang], zorder=3 if lang == "erlang" else 2)
    ax.axhline(99, color=REF, lw=1.2, ls="--")
    ax.text(12, 94, "threshold 99%", color=MUTED, fontsize=8, va="top")
    ax.set_xscale("log", base=2)
    ax.set_xticks([10, 80, 640, 5120, 40960, 327680])
    ax.xaxis.set_major_formatter(thousands)
    ax.set_ylim(-5, 105)
    ax.set_xlabel("step rate (events/s, doubling every 10 s, log scale)")
    ax.set_ylabel("worst second in step:\nshare applied within 1 s (%)")
    ax.legend(loc="lower left", ncol=2)
    save(fig, "fig-rampd")


def fig_qcompare():
    qs = [32, 256, 2048, 8192]
    b = {q: read_bounds(QCMP / f"rate-q{q}" / "bounds.tsv") for q in qs}
    b4 = {q: read_bounds(ERL4 / f"rate-q{q}" / "bounds.tsv")["erlang"] for q in (32, 8192)}
    fig, ax = plt.subplots(figsize=(6.2, 3.6))
    cap = 562500
    ax.axhline(cap, color=REF, lw=1.2, ls="--")
    ax.text(26, cap * 1.03, "data-volume cap 562,500", color=MUTED, fontsize=8, va="bottom")
    nudge = {"go": 0.9, "rust": 1.0, "kotlin": 1.1, "erlang": 1.0}
    for lang in LANGS:
        xs, ys, capped = [], [], []
        for q in qs:
            lo, hi, kind = b[q][lang]
            c = kind == "untested_cap"
            xs.append(q * (nudge[lang] if c else 1.0))
            ys.append(lo)
            capped.append(c)
        label = NAME[lang] + (" (before fix)" if lang == "erlang" else "")
        ax.plot(xs, ys, LINE[lang], color=COLOR[lang], lw=1.6, marker=MARK[lang], ms=6,
                mec="#FFFFFF", mew=0.6, label=label)
        for x, y, c in zip(xs, ys, capped):
            if c:
                ax.plot(x, y, MARK[lang], ms=7, color="#FFFFFF", mec=COLOR[lang], mew=1.4, zorder=4)
    ex = [32, 8192]
    ey = [b4[q][0] for q in ex]
    ax.plot(ex, ey, "P", ms=9, color=COLOR["erlang"], mec="#FFFFFF", mew=0.6, ls="none", zorder=4,
            label="Erlang (after fix,\nQ 32 and 8,192 only)")
    ax.plot([], [], "o", ms=7, color="#FFFFFF", mec=MUTED, mew=1.4, ls="none", label="hollow: reached cap")
    ax.set_xscale("log", base=2)
    ax.set_xticks(qs)
    ax.xaxis.set_major_formatter(thousands)
    ax.set_xlim(24, 11000)
    ax.set_ylim(0, 650000)
    ax.yaxis.set_major_formatter(thousands)
    ax.set_xlabel("queue size Q (messages, log scale)")
    ax.set_ylabel("sustained rate, last passing step\n(events/s)")
    ax.legend(loc="upper left", bbox_to_anchor=(1.0, 1.0), fontsize=8)
    save(fig, "fig-qcompare")


def fig_tput():
    vals = {l: json.loads((QCMP / "tput" / f"summary-{l}.json").read_text())["median_ev_s"] for l in LANGS}
    order = sorted(LANGS, key=lambda l: vals[l])
    fig, ax = plt.subplots(figsize=(6.2, 2.0))
    for i, l in enumerate(order):
        ax.barh(i, vals[l], height=0.5, color=COLOR[l], edgecolor="#000000", linewidth=0.5)
        ax.text(vals[l] + 30000, i, f"{vals[l]:,.0f}", va="center", fontsize=8, color=FG)
    ax.set_yticks(range(len(order)))
    ax.set_yticklabels([NAME[l] for l in order])
    ax.set_xlim(0, 3000000)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v/1e6:g}M"))
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("max throughput, batched, no pacing (events/s)")
    save(fig, "fig-tput")


def fig_erlang_budget():
    total = 18000014
    rate = 73542
    load, run, finish = 266.0, 244.9, 10.0
    limit_before = total // rate * 2 + 30
    fig, ax = plt.subplots(figsize=(6.2, 1.9))
    rows = [("before\n(timer at process start)", 1), ("after\n(timer at run start)", 0)]
    for label, y in rows:
        ax.barh(y, load, left=0, height=0.45, color=LIGHT, edgecolor="#000000", linewidth=0.5, hatch="///")
        ax.barh(y, run, left=load, height=0.45, color=REF, edgecolor="#000000", linewidth=0.5)
        ax.barh(y, finish, left=load + run, height=0.45, color=MUTED, edgecolor="#000000", linewidth=0.5)
    ax.plot([limit_before] * 2, [0.65, 1.35], color="#000000", lw=1.4, ls="--")
    ax.text(limit_before + 6, 1.25, f"limit {limit_before:.0f} s", fontsize=8, va="center")
    ax.plot([load + limit_before] * 2, [-0.35, 0.35], color="#000000", lw=1.4, ls="--")
    ax.text(load + limit_before + 6, -0.25, f"limit {limit_before:.0f} s after load", fontsize=8, va="center")
    box = dict(boxstyle="square,pad=0.15", fc="#FFFFFF", ec="none")
    ax.text(load / 2, 1, "load 266", ha="center", va="center", fontsize=8, bbox=box)
    ax.text(load + run / 2, 1, "paced run 245", ha="center", va="center", fontsize=8, color="#FFFFFF")
    ax.text(load / 2, 0, "load 266", ha="center", va="center", fontsize=8, bbox=box)
    ax.text(load + run / 2, 0, "paced run 245", ha="center", va="center", fontsize=8, color="#FFFFFF")
    ax.set_yticks([1, 0])
    ax.set_yticklabels([r[0] for r in rows])
    ax.set_xlim(0, 900)
    ax.set_ylim(-0.6, 1.6)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("seconds from process start (Erlang, Q 8,192, 73,542 events/s)")
    save(fig, "fig-erlang-budget")


fig_scenes()
fig_rampd()
fig_qcompare()
fig_tput()
fig_erlang_budget()
print("ok")
