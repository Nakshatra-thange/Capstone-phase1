"""Regenerates the architecture diagrams in docs/diagrams (requires matplotlib)."""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "diagrams")
os.makedirs(OUT, exist_ok=True)
NAVY, TEAL, RED, GREY, LIGHT = "#12304a", "#1f8a8a", "#d9534f", "#5b6770", "#eef3f6"


def box(ax, x, y, w, h, title, sub="", fc=LIGHT, ec=NAVY, tc=NAVY, fs=11):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12", fc=fc, ec=ec, lw=1.8))
    ax.text(x + w / 2, y + h * (0.62 if sub else 0.5), title, ha="center", va="center", fontsize=fs, fontweight="bold", color=tc)
    if sub:
        ax.text(x + w / 2, y + h * 0.27, sub, ha="center", va="center", fontsize=8.2, color=GREY)


def arrow(ax, x1, y1, x2, y2, label="", color=NAVY, dashed=False, rad=0.0):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=16, lw=1.8, color=color,
                                 linestyle="--" if dashed else "-", connectionstyle=f"arc3,rad={rad}"))
    if label:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.22, label, ha="center", fontsize=8, color=GREY)


def canvas(w, h):
    fig, ax = plt.subplots(figsize=(w, h)); ax.set_xlim(0, w); ax.set_ylim(0, h); ax.axis("off")
    return fig, ax


# 1. End-to-end architecture -------------------------------------------------
fig, ax = canvas(15, 5.2)
ax.text(7.5, 4.85, "StreamGuard - End-to-End Architecture", ha="center", fontsize=15, fontweight="bold", color=NAVY)
xs = [0.2, 2.1, 4.0, 5.9, 8.4, 10.8, 12.75]
w, h, y = 1.55, 1.15, 2.7
items = [("DARPA dataset", "src, dst, timestamp\n+ label file"), ("Replayer", "ingestion/\ndarpa_replayer.py"),
         ("Redpanda", "Kafka API\ntopic raw-events"), ("Python consumer", "consumer_v2.py\nmanual assignment"),
         ("MIDAS + CMS", "algorithm/\ncurrent + cumulative"), ("PostgreSQL /\nTimescaleDB", "scores, alerts"),
         ("WebSocket", "ws://127.0.0.1:8080")]
for i, (x, (t, s)) in enumerate(zip(xs, items)):
    ww = 1.75 if i in (4,) else w
    box(ax, x, y, ww, h, t, s, fc="white" if i != 4 else "#e3f3f3", ec=NAVY if i != 4 else TEAL, fs=10)
ends = [x + (1.75 if i == 4 else w) for i, x in enumerate(xs)]
for i in range(len(xs) - 1):
    if i == 4:
        continue
    arrow(ax, ends[i], y + h / 2, xs[i + 1], y + h / 2)
arrow(ax, ends[4], y + h / 2, xs[5], y + h / 2, "scored events", color=TEAL)
# WebSocket fed by consumer (top route) and dashboard
box(ax, 12.75, 0.55, 1.95, 1.15, "React dashboard", "D3 graph, explainability,\nstats, evaluation panel", fc="#fff4f3", ec=RED, tc=RED, fs=10)
arrow(ax, 13.62, y, 13.62, 1.7, "alerts, events, stats", color=RED)
arrow(ax, 6.9, y + h, 13.6, y + h, color=TEAL, rad=-0.18)
ax.text(10.2, 4.55, "alert / event / stats messages (JSON)", ha="center", fontsize=8, color=TEAL)
box(ax, 8.2, 0.55, 3.2, 0.95, "Offline evaluation", "evaluation/run_evaluation.py\nlabels used ONLY to count TP/FP/TN/FN", fc="#fffbe9", ec="#b08900", tc="#7a6000", fs=10)
ax.text(0.2, 0.9, "Docker Compose: Redpanda, PostgreSQL/TimescaleDB, Redis (provisioned, not on the scoring path)", fontsize=8.5, color=GREY)
fig.savefig(f"{OUT}/architecture.png", dpi=170, bbox_inches="tight", facecolor="white"); plt.close(fig)

# 2. Module diagram -----------------------------------------------------------
fig, ax = canvas(13, 6.4)
ax.text(6.5, 6.05, "StreamGuard - Project Modules", ha="center", fontsize=15, fontweight="bold", color=NAVY)
mods = [
    (0.3, 3.6, "Ingestion", "darpa_replayer.py", ["reads CSV + labels", "paces events (--rate)", "publishes JSON to Kafka"]),
    (3.45, 3.6, "Streaming core", "Redpanda (Docker)", ["topic raw-events", "decouples producer/consumer"]),
    (6.6, 3.6, "Consumer", "consumer_v2.py, event_processor.py", ["manual partition assignment", "scores each event", "writes DB, broadcasts"]),
    (9.75, 3.6, "Algorithm", "count_min_sketch.py, midas_scorer.py", ["two CMS (tick / total)", "MIDAS score, threshold", "explanation fields"]),
    (0.3, 0.4, "Storage", "PostgreSQL + TimescaleDB", ["scores (hypertable, label)", "alerts (JSONB subgraph)"]),
    (3.45, 0.4, "Realtime API", "websocket_server.py", ["single-instance guard", "hello / alert / event / stats"]),
    (6.6, 0.4, "Dashboard", "frontend/ (React, Vite, D3)", ["KPIs, graph, event inspector", "alert feed, evaluation panel"]),
    (9.75, 0.4, "Evaluation", "evaluation/, tests/", ["TP/FP/TN/FN, P/R/F1, AUC", "per-tick table, unit tests"]),
]
for x, y, t, f, bullets in mods:
    ax.add_patch(FancyBboxPatch((x, y), 2.95, 2.2, boxstyle="round,pad=0.02,rounding_size=0.12", fc="white", ec=TEAL if t in ("Algorithm", "Evaluation") else NAVY, lw=1.8))
    ax.text(x + 0.15, y + 1.9, t, fontsize=12, fontweight="bold", color=NAVY, va="center")
    ax.text(x + 0.15, y + 1.55, f, fontsize=8, color=GREY, va="center", style="italic")
    for i, b in enumerate(bullets):
        ax.text(x + 0.15, y + 1.1 - i * 0.33, "- " + b, fontsize=8.6, color="#222", va="center")
fig.savefig(f"{OUT}/modules.png", dpi=170, bbox_inches="tight", facecolor="white"); plt.close(fig)

# 3. MIDAS scoring flow ---------------------------------------------------------
fig, ax = canvas(14, 4.2)
ax.text(7, 3.9, "Per-event MIDAS scoring flow (implemented in algorithm/midas_scorer.py)", ha="center", fontsize=14, fontweight="bold", color=NAVY)
steps = [("Event (u, v, time)", "label never used here"), ("Tick t", "(time - start) // 10 s + 1"),
         ("Update 2 CMS", "current-tick + cumulative\n(current resets each tick)"), ("Estimate", "a = current count\ns = cumulative count"),
         ("Score", "(a - s/t)^2 * t^2 / (s * (t-1))\nt = 1 -> score 0"), ("Decision", "score >= threshold (3.0)\n-> alert + explanation")]
x = 0.2
for i, (t, s) in enumerate(steps):
    box(ax, x, 1.2, 2.1, 1.5, t, s, fc="#e3f3f3" if i == 4 else "white", ec=TEAL if i == 4 else NAVY, fs=10)
    if i < len(steps) - 1:
        arrow(ax, x + 2.1, 1.95, x + 2.28, 1.95)
    x += 2.28
ax.text(7, 0.55, "Explainability fields returned with every event: tick, current_count, historical_count, expected_count (= s/t), threshold, decision, explanation",
        ha="center", fontsize=9, color=GREY)
fig.savefig(f"{OUT}/scoring_flow.png", dpi=170, bbox_inches="tight", facecolor="white"); plt.close(fig)
print("diagrams written to", OUT)
