"""
StreamGuard - Post-hoc threshold comparison report and SVG plot generator.

Reads an existing saved evaluation JSON produced by `evaluation/run_evaluation.py`
(default: evaluation/results/replay_rate200_tick10.json) without modifying the
source JSON, rerunning the scorer, or changing the operational threshold (3.0).

Outputs:
  - Markdown comparison report (table + trade-off explanation)
  - Dual-panel SVG chart (Precision/Recall/F1 and TP/FP volume vs. threshold)

All threshold rows in the report are strictly post-hoc sensitivity results on
the evaluation slice, NOT independent validation or completed calibration.

Usage (from Backend-N):
  python -m evaluation.threshold_report
"""
import argparse
import html
import json
from pathlib import Path

SENSITIVITY_KEY = "threshold_sensitivity_(post-hoc, not used for the headline result)"

DEFAULT_INPUT = Path(__file__).resolve().parent / "results" / "replay_rate200_tick10.json"
DEFAULT_OUT_DIR = Path(__file__).resolve().parent / "results"


def load_evaluation_json(path):
    """Load and validate a saved evaluation JSON file."""
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    rows = data.get(SENSITIVITY_KEY)
    if not isinstance(rows, list) or not rows:
        raise ValueError(f"Missing or empty '{SENSITIVITY_KEY}' in {path}")
    return data


def _fmt(value, digits=4):
    if value is None:
        return "n/a"
    return f"{float(value):.{digits}f}"


def _pct(value, digits=2):
    if value is None:
        return "n/a"
    return f"{float(value) * 100:.{digits}f}%"


def build_markdown_report(data, svg_filename="threshold_sensitivity_plot.svg"):
    """Render a post-hoc threshold comparison Markdown report from saved evaluation JSON."""
    cfg = data.get("config", {})
    ds = data.get("dataset", {})
    headline = data.get("overall_at_configured_threshold", {})
    rows = data.get(SENSITIVITY_KEY, [])
    configured_thr = cfg.get("threshold", 3.0)
    total_events = ds.get("events") or headline.get("n") or 0

    lines = [
        "# Threshold Sensitivity Comparison Report (Post-Hoc Analysis)",
        "",
        "> **Scope notice:** All threshold rows below are **post-hoc sensitivity calculations** "
        "on the same 20,000-event evaluation run (`replay_rate200_tick10.json`). This report is "
        "**not** an independent validation, **not** completed threshold calibration, and does "
        f"**not** change the live operational threshold (`{configured_thr}`).",
        "",
        "## 1. Run Configuration & Headline Baseline",
        "",
        f"- **Dataset:** `{cfg.get('events_file', 'unknown')}` / `{cfg.get('labels_file', 'unknown')}`",
        f"- **Events:** {total_events:,} ({ds.get('positives', 0):,} positives, "
        f"{ds.get('negatives', 0):,} negatives, {ds.get('ticks', 'n/a')} ticks)",
        f"- **Ticking:** `{cfg.get('tick_mode', 'unknown')}` "
        f"(rate={cfg.get('replay_rate', 'n/a')} ev/s, tick_length={cfg.get('tick_length', 'n/a')} s, "
        f"CMS={cfg.get('cms_width', 'n/a')}x{cfg.get('cms_depth', 'n/a')})",
        f"- **Configured operational threshold:** `{configured_thr}` "
        f"(TP={headline.get('tp', 0):,}, FP={headline.get('fp', 0):,}, "
        f"TN={headline.get('tn', 0):,}, FN={headline.get('fn', 0):,}, "
        f"Precision={_pct(headline.get('precision'))}, Recall={_pct(headline.get('recall'))}, "
        f"F1={_pct(headline.get('f1'))}, Accuracy={_pct(headline.get('accuracy'))})",
        f"- **Event-level ROC-AUC:** `{_fmt(data.get('roc_auc_event_level'))}`",
        f"- **Alerts raised at configured threshold:** {data.get('alerts_total', 0):,} / "
        f"{total_events:,} ({data.get('alerts_on_edges_without_prior_history', 0):,} on edges "
        "with no earlier-tick history)",
        "",
        "## 2. Post-Hoc Threshold Sensitivity Comparison Table",
        "",
        "| Threshold | TP | FP | TN | FN | Total Alerts | Alert Rate | Precision | Recall | F1 | Accuracy | Specificity |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]

    for row in rows:
        thr = row.get("threshold")
        is_cfg = thr is not None and float(thr) == float(configured_thr)
        thr_label = f"**{thr} (operational)**" if is_cfg else f"{thr}"
        tp = int(row.get("tp", 0))
        fp = int(row.get("fp", 0))
        tn = int(row.get("tn", 0))
        fn = int(row.get("fn", 0))
        n = int(row.get("n") or (tp + fp + tn + fn))
        alerts = tp + fp
        alert_rate = (alerts / n) if n else None
        lines.append(
            f"| {thr_label} | {tp:,} | {fp:,} | {tn:,} | {fn:,} | {alerts:,} | "
            f"{_pct(alert_rate)} | {_fmt(row.get('precision'))} | {_fmt(row.get('recall'))} | "
            f"{_fmt(row.get('f1'))} | {_fmt(row.get('accuracy'))} | {_fmt(row.get('specificity'))} |"
        )

    lines.extend([
        "",
        "## 3. Precision / Recall / F1 & Alert-Volume Plot",
        "",
        f"![Post-hoc threshold sensitivity plot]({svg_filename})",
        "",
        "## 4. Observed Trade-Off & Calibration Limitations",
        "",
        "1. **False-positive reduction destroys recall on this slice:** Raising the threshold "
        "from `3` to `500` reduces false positives from `14,312` to `887`, but recall collapses "
        "immediately from `99.63%` (`538/540`) at threshold `3` to `2.78%` (`15/540`) at threshold `5`, "
        "and reaches `0.00%` (`0/540`) by threshold `200`.",
        "2. **Why the cliff occurs between threshold 3 and 5:** For a previously unseen edge "
        "(`a = s = 1`), the base MIDAS formula evaluates to `t - 1`. In this replay-clock slice, "
        "524 of the 540 attack events arrive in tick 4 (`t - 1 = 3.0`). Threshold `3.0` flags those "
        "unseen edges; threshold `5.0` misses nearly all of them while still flagging `13,573` "
        "repeated normal edges.",
        "3. **No useful single-threshold operating point here:** Across the entire sweep, F1 never "
        "exceeds `0.0699` and event-level ROC-AUC is `0.2794` (< `0.5`, meaning normal events receive "
        "higher raw scores on average than attack events in this sample).",
        "4. **Validation protocol requirement:** Do **not** pick a threshold as \"optimal\" from this "
        "post-hoc table. Proper calibration requires a separate, representative validation dataset "
        "(distinct from the held-out evaluation slice) and an explicitly chosen operational objective.",
        "",
    ])
    return "\n".join(lines)


def _polyline_points(xs, ys):
    return " ".join(f"{x:.1f},{y:.1f}" for x, y in zip(xs, ys))


def build_svg_plot(data):
    """Build a standalone dual-panel SVG plot from saved evaluation JSON."""
    cfg = data.get("config", {})
    rows = data.get(SENSITIVITY_KEY, [])
    configured_thr = float(cfg.get("threshold", 3.0))

    width, height = 1080, 500
    panels = [
        {"x": 72, "y": 95, "w": 430, "h": 285, "title": "Precision, Recall & F1 vs. Threshold (Post-Hoc)"},
        {"x": 592, "y": 95, "w": 430, "h": 285, "title": "False Positives & True Positives vs. Threshold"},
    ]

    n = len(rows)
    def x_pos(panel, idx):
        if n <= 1:
            return panel["x"] + panel["w"] / 2
        pad = 24
        return panel["x"] + pad + (idx / (n - 1)) * (panel["w"] - 2 * pad)

    def y_rate(panel, val):
        v = max(0.0, min(1.0, float(val or 0.0)))
        return panel["y"] + panel["h"] - v * panel["h"]

    max_count = max(
        [max(int(r.get("fp", 0)), int(r.get("tp", 0))) for r in rows] + [1]
    )
    # Round ceiling up cleanly to next 4,000 (with headroom) so peak labels stay inside the plot.
    if max_count > 1000:
        padded = int(max_count * 1.15)
        y_max_count = ((padded + 3999) // 4000) * 4000
    else:
        y_max_count = max(10, int(max_count * 1.15))

    def y_count(panel, val):
        v = max(0.0, min(float(y_max_count), float(val or 0.0)))
        return panel["y"] + panel["h"] - (v / y_max_count) * panel["h"]

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" role="img" '
        'aria-label="StreamGuard post-hoc threshold sensitivity comparison plot">',
        '<style>',
        '  text { font-family: "Segoe UI", Arial, sans-serif; fill: #1e293b; }',
        '  .bg { fill: #ffffff; stroke: #cbd5e1; stroke-width: 1; }',
        '  .title { font-size: 17px; font-weight: 700; fill: #0f172a; }',
        '  .subtitle { font-size: 12px; fill: #475569; }',
        '  .ptitle { font-size: 13.5px; font-weight: 700; fill: #0f172a; }',
        '  .axis-lbl { font-size: 11px; fill: #475569; }',
        '  .tick-lbl { font-size: 10.5px; fill: #475569; }',
        '  .ann { font-size: 10px; font-weight: 600; }',
        '  .grid { stroke: #e2e8f0; stroke-width: 1; }',
        '  .axis { stroke: #64748b; stroke-width: 1.2; }',
        '  .op-line { stroke: #0f172a; stroke-width: 1.3; stroke-dasharray: 5,4; opacity: 0.65; }',
        '  .foot { font-size: 11px; fill: #64748b; }',
        '</style>',
        f'<rect class="bg" x="1" y="1" width="{width - 2}" height="{height - 2}" rx="8" />',
        '<text class="title" x="30" y="34">StreamGuard — Post-Hoc Threshold Sensitivity Analysis (20,000-Event DARPA Slice)</text>',
        '<text class="subtitle" x="30" y="55">'
        'Source: replay_rate200_tick10.json | Post-hoc sweep only (NOT independent validation or completed calibration; '
        f'operational threshold remains {configured_thr:g})</text>',
    ]

    # Draw shared panel frames & x-axis ticks
    for p_idx, p in enumerate(panels):
        out.append(f'<text class="ptitle" x="{p["x"]}" y="{p["y"] - 14}">{html.escape(p["title"])}</text>')
        out.append(f'<rect x="{p["x"]}" y="{p["y"]}" width="{p["w"]}" height="{p["h"]}" fill="#f8fafc" stroke="#cbd5e1" />')

        # Horizontal gridlines (5 steps: 0..4)
        for step in range(5):
            frac = step / 4
            gy = p["y"] + p["h"] - frac * p["h"]
            out.append(f'<line class="grid" x1="{p["x"]}" y1="{gy:.1f}" x2="{p["x"] + p["w"]}" y2="{gy:.1f}" />')
            if p_idx == 0:
                lbl = f"{frac * 100:.0f}%"
            else:
                lbl = f"{int(round(frac * y_max_count)):,}"
            out.append(f'<text class="tick-lbl" x="{p["x"] - 8}" y="{gy + 3.5:.1f}" text-anchor="end">{lbl}</text>')

        # Axes
        out.append(f'<line class="axis" x1="{p["x"]}" y1="{p["y"]}" x2="{p["x"]}" y2="{p["y"] + p["h"]}" />')
        out.append(f'<line class="axis" x1="{p["x"]}" y1="{p["y"] + p["h"]}" x2="{p["x"] + p["w"]}" y2="{p["y"] + p["h"]}" />')

        # X-axis threshold ticks + operational threshold marker
        for i, row in enumerate(rows):
            tx = x_pos(p, i)
            ty = p["y"] + p["h"]
            thr = row.get("threshold")
            out.append(f'<line class="axis" x1="{tx:.1f}" y1="{ty}" x2="{tx:.1f}" y2="{ty + 5}" />')
            out.append(f'<text class="tick-lbl" x="{tx:.1f}" y="{ty + 18}" text-anchor="middle">{html.escape(str(thr))}</text>')
            if thr is not None and float(thr) == configured_thr:
                label_y = p["y"] + (195 if p_idx == 0 else 210)
                out.append(f'<line class="op-line" x1="{tx:.1f}" y1="{p["y"]}" x2="{tx:.1f}" y2="{ty}" />')
                out.append(
                    f'<text class="ann" x="{tx + 5:.1f}" y="{label_y}" fill="#0f172a">'
                    f'operational ({thr})</text>'
                )

        out.append(
            f'<text class="axis-lbl" x="{p["x"] + p["w"] / 2:.1f}" y="{p["y"] + p["h"] + 36}" '
            'text-anchor="middle">Score Threshold (discrete post-hoc test points)</text>'
        )

    # Panel 1: Precision, Recall, F1
    p1 = panels[0]
    xs1 = [x_pos(p1, i) for i in range(n)]
    series1 = [
        ("Recall", "recall", "#2563eb"),
        ("F1-score", "f1", "#d97706"),
        ("Precision", "precision", "#dc2626"),
    ]
    for label, key, color in series1:
        ys = [y_rate(p1, r.get(key)) for r in rows]
        out.append(f'<polyline fill="none" stroke="{color}" stroke-width="2.5" points="{_polyline_points(xs1, ys)}" />')
        for x, y in zip(xs1, ys):
            out.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3.8" fill="{color}" stroke="#ffffff" stroke-width="1" />')

    # Annotate the recall cliff (threshold 3 -> 5)
    for i, r in enumerate(rows):
        thr = r.get("threshold")
        if thr in (3, 5):
            rx = xs1[i]
            ry = y_rate(p1, r.get("recall"))
            dx = 8 if thr == 5 else 8
            dy = 14 if thr == 3 else -8
            out.append(
                f'<text class="ann" x="{rx + dx:.1f}" y="{ry + dy:.1f}" fill="#1d4ed8">'
                f'Recall {_pct(r.get("recall"), 1)}</text>'
            )

    # Legend for Panel 1
    leg1_x, leg1_y = p1["x"] + p1["w"] - 115, p1["y"] + 18
    out.append(f'<rect x="{leg1_x - 8}" y="{leg1_y - 12}" width="115" height="58" rx="4" fill="#ffffff" fill-opacity="0.9" stroke="#cbd5e1" />')
    for idx, (label, _, color) in enumerate(series1):
        ly = leg1_y + idx * 17
        out.append(f'<line x1="{leg1_x}" y1="{ly}" x2="{leg1_x + 18}" y2="{ly}" stroke="{color}" stroke-width="2.5" />')
        out.append(f'<text class="tick-lbl" x="{leg1_x + 24}" y="{ly + 3.5}">{label}</text>')

    # Panel 2: FP and TP (FP primary scale; TP also plotted with callouts so collapse is visible)
    p2 = panels[1]
    xs2 = [x_pos(p2, i) for i in range(n)]
    series2 = [
        ("False Positives (FP)", "fp", "#dc2626"),
        ("True Positives (TP)", "tp", "#16a34a"),
    ]
    for label, key, color in series2:
        ys = [y_count(p2, r.get(key)) for r in rows]
        out.append(f'<polyline fill="none" stroke="{color}" stroke-width="2.5" points="{_polyline_points(xs2, ys)}" />')
        for x, y in zip(xs2, ys):
            out.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3.8" fill="{color}" stroke="#ffffff" stroke-width="1" />')

    # Value callouts on Panel 2
    for i, r in enumerate(rows):
        thr = r.get("threshold")
        if thr in (1, 3, 50, 500):
            fy = y_count(p2, r.get("fp"))
            dy = -9 if thr != 500 else -8
            anchor = "end" if thr == 500 else "middle"
            out.append(
                f'<text class="ann" x="{xs2[i]:.1f}" y="{fy + dy:.1f}" text-anchor="{anchor}" fill="#b91c1c">'
                f'{int(r.get("fp", 0)):,}</text>'
            )
        if thr in (3, 5):
            ty = y_count(p2, r.get("tp"))
            offset_y = -10 if thr == 3 else -8
            offset_x = 6 if thr == 3 else 10
            out.append(
                f'<text class="ann" x="{xs2[i] + offset_x:.1f}" y="{ty + offset_y:.1f}" fill="#15803d">'
                f'TP={int(r.get("tp", 0))}</text>'
            )

    # Legend for Panel 2
    leg2_x, leg2_y = p2["x"] + p2["w"] - 150, p2["y"] + 18
    out.append(f'<rect x="{leg2_x - 8}" y="{leg2_y - 12}" width="150" height="42" rx="4" fill="#ffffff" fill-opacity="0.9" stroke="#cbd5e1" />')
    for idx, (label, _, color) in enumerate(series2):
        ly = leg2_y + idx * 17
        out.append(f'<line x1="{leg2_x}" y1="{ly}" x2="{leg2_x + 18}" y2="{ly}" stroke="{color}" stroke-width="2.5" />')
        out.append(f'<text class="tick-lbl" x="{leg2_x + 24}" y="{ly + 3.5}">{label}</text>')

    out.append(
        f'<text class="foot" x="30" y="{height - 20}">'
        'Note: 524/540 positives arrive in tick 4 as previously unseen edges (MIDAS score = t - 1 = 3.0). '
        'Calibration requires a separate validation set.</text>'
    )
    out.append("</svg>")
    return "\n".join(out) + "\n"


def generate_threshold_report(input_json=DEFAULT_INPUT, out_dir=DEFAULT_OUT_DIR):
    """Read saved evaluation JSON and write Markdown report + SVG plot."""
    data = load_evaluation_json(input_json)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    svg_path = out_dir / "threshold_sensitivity_plot.svg"
    md_path = out_dir / "threshold_comparison_report.md"
    svg_path.write_text(build_svg_plot(data), encoding="utf-8")
    md_path.write_text(build_markdown_report(data, svg_filename=svg_path.name), encoding="utf-8")
    return md_path, svg_path


def main():
    ap = argparse.ArgumentParser(description="Generate post-hoc threshold comparison report and SVG plot")
    ap.add_argument("--input", default=str(DEFAULT_INPUT), help="Path to saved evaluation JSON")
    ap.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR), help="Directory for report and SVG plot")
    args = ap.parse_args()
    md_path, svg_path = generate_threshold_report(args.input, args.out_dir)
    print(f"Wrote report: {md_path}")
    print(f"Wrote plot:   {svg_path}")


if __name__ == "__main__":
    main()
