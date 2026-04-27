#!/usr/bin/env python3

import argparse
import csv
import html
import re
import statistics
from dataclasses import dataclass
from pathlib import Path


EVENT_RE = re.compile(
    r"^Worker (?P<worker>\d+) "
    r"(?P<action>executing|finished executing|validating|committed) txn "
    r"(?P<txn>\d+) "
    r"\(\+(?P<time>[^\)]+)\)$"
)


@dataclass
class ExecSpan:
    worker: int
    txn: int
    start_us: float
    end_us: float


@dataclass
class ValidationSpan:
    worker: int
    txn: int
    start_us: float
    end_us: float


def parse_duration_to_us(text: str) -> float:
    if text.endswith("ns"):
        return float(text[:-2]) / 1000.0
    if text.endswith("µs"):
        return float(text[:-2])
    if text.endswith("ms"):
        return float(text[:-2]) * 1000.0
    if text.endswith("s"):
        return float(text[:-1]) * 1_000_000.0
    raise ValueError(f"unsupported duration format: {text}")


def load_events(log_path: Path, start_line: int, end_line: int):
    lines = log_path.read_text().splitlines()
    selected = lines[start_line - 1 : end_line]

    executing = {}
    exec_spans = []
    validating = {}
    validation_spans = []
    workers = set()

    for line_no, line in enumerate(selected, start=start_line):
        match = EVENT_RE.match(line.strip())
        if not match:
            continue

        worker = int(match.group("worker"))
        txn = int(match.group("txn"))
        action = match.group("action")
        time_us = parse_duration_to_us(match.group("time"))
        workers.add(worker)

        key = (worker, txn)
        if action == "executing":
            executing[key] = time_us
        elif action == "finished executing":
            start_us = executing.pop(key, None)
            if start_us is None:
                raise ValueError(f"line {line_no}: finish without start for worker {worker} txn {txn}")
            exec_spans.append(ExecSpan(worker=worker, txn=txn, start_us=start_us, end_us=time_us))
        elif action == "validating":
            validating[key] = time_us
        elif action == "committed":
            start_us = validating.pop(key, None)
            if start_us is None:
                raise ValueError(f"line {line_no}: commit without validate for worker {worker} txn {txn}")
            validation_spans.append(ValidationSpan(worker=worker, txn=txn, start_us=start_us, end_us=time_us))

    if executing:
        dangling = ", ".join(f"worker {w} txn {t}" for w, t in sorted(executing))
        raise ValueError(f"unclosed execution spans: {dangling}")
    if validating:
        dangling = ", ".join(f"worker {w} txn {t}" for w, t in sorted(validating))
        raise ValueError(f"unclosed validation spans: {dangling}")

    return sorted(workers), exec_spans, validation_spans


def txn_color(txn: int) -> str:
    hue = (txn * 37) % 360
    return f"hsl({hue} 60% 68%)"


def span_duration_us(span) -> float:
    return span.end_us - span.start_us


def percentile(sorted_values, pct: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = (len(sorted_values) - 1) * pct
    lower = int(rank)
    upper = min(lower + 1, len(sorted_values) - 1)
    weight = rank - lower
    return sorted_values[lower] * (1 - weight) + sorted_values[upper] * weight


def summarize_durations_us(values) -> dict:
    if not values:
        return {
            "count": 0,
            "mean_us": 0.0,
            "median_us": 0.0,
            "p95_us": 0.0,
            "min_us": 0.0,
            "max_us": 0.0,
            "total_us": 0.0,
        }
    sorted_values = sorted(values)
    return {
        "count": len(values),
        "mean_us": statistics.fmean(values),
        "median_us": statistics.median(sorted_values),
        "p95_us": percentile(sorted_values, 0.95),
        "min_us": sorted_values[0],
        "max_us": sorted_values[-1],
        "total_us": sum(values),
    }


def render_stats_summary(exec_spans, validation_spans, title: str) -> str:
    exec_durations = [span_duration_us(span) for span in exec_spans]
    validation_durations = [span_duration_us(span) for span in validation_spans]
    exec_stats = summarize_durations_us(exec_durations)
    validation_stats = summarize_durations_us(validation_durations)

    def fmt(stats: dict) -> list[str]:
        return [
            f"count: {stats['count']}",
            f"mean_us: {stats['mean_us']:.3f}",
            f"median_us: {stats['median_us']:.3f}",
            f"p95_us: {stats['p95_us']:.3f}",
            f"min_us: {stats['min_us']:.3f}",
            f"max_us: {stats['max_us']:.3f}",
            f"total_us: {stats['total_us']:.3f}",
        ]

    lines = [title, "", "execution:", *fmt(exec_stats), "", "validation:", *fmt(validation_stats)]
    return "\n".join(lines) + "\n"


def write_per_txn_csv(path: Path, exec_spans, validation_spans) -> None:
    exec_by_txn = {span.txn: span for span in exec_spans}
    validation_by_txn = {span.txn: span for span in validation_spans}
    txns = sorted(set(exec_by_txn) | set(validation_by_txn))

    with path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(
            [
                "txn",
                "exec_worker",
                "exec_start_us",
                "exec_end_us",
                "exec_duration_us",
                "validation_worker",
                "validation_start_us",
                "validation_end_us",
                "validation_duration_us",
            ]
        )
        for txn in txns:
            exec_span = exec_by_txn.get(txn)
            validation_span = validation_by_txn.get(txn)
            writer.writerow(
                [
                    txn,
                    "" if exec_span is None else exec_span.worker,
                    "" if exec_span is None else f"{exec_span.start_us:.3f}",
                    "" if exec_span is None else f"{exec_span.end_us:.3f}",
                    "" if exec_span is None else f"{span_duration_us(exec_span):.3f}",
                    "" if validation_span is None else validation_span.worker,
                    "" if validation_span is None else f"{validation_span.start_us:.3f}",
                    "" if validation_span is None else f"{validation_span.end_us:.3f}",
                    "" if validation_span is None else f"{span_duration_us(validation_span):.3f}",
                ]
            )


def render_svg(workers, exec_spans, validation_spans, title: str, interactive: bool = False) -> str:
    lane_gap = 70
    lane_height = 28
    top = 70
    left = 120
    right = 40
    bottom = 70

    max_time_us = max(
        [0.0]
        + [span.end_us for span in exec_spans]
        + [span.end_us for span in validation_spans]
    )
    width = 1600
    plot_width = width - left - right
    scale = plot_width / max_time_us if max_time_us > 0 else 1.0
    height = top + bottom + lane_gap * max(1, len(workers))

    lane_y = {worker: top + i * lane_gap for i, worker in enumerate(workers)}

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}" font-family="ui-monospace, SFMono-Regular, Menlo, monospace">',
        '<rect width="100%" height="100%" fill="#fbfaf6"/>',
    ]

    if interactive:
        parts.extend(
            [
                "<style>",
                ".btn { cursor: pointer; }",
                ".btn-bg { fill: #fffdf8; stroke: #d6cec0; stroke-width: 1; }",
                ".btn-label { fill: #1f2937; font-size: 12px; font-family: ui-sans-serif, system-ui, sans-serif; user-select: none; }",
                ".hint { fill: #6b7280; font-size: 12px; font-family: ui-sans-serif, system-ui, sans-serif; }",
                "</style>",
            ]
        )

    parts.extend(
        [
            f'<text x="{left}" y="34" font-size="22" font-weight="700" fill="#1f2937">{html.escape(title)}</text>',
            f'<text x="{left}" y="54" font-size="12" fill="#4b5563">Execution bars and validation spans (validating -> committed)</text>',
        ]
    )

    if interactive:
        parts.extend(
            [
                '<g id="controls">',
                '<g id="zoom-in-btn" class="btn">',
                '<rect class="btn-bg" x="1180" y="18" width="86" height="28" rx="14"/>',
                '<text class="btn-label" x="1223" y="36" text-anchor="middle">Zoom In</text>',
                '</g>',
                '<g id="zoom-out-btn" class="btn">',
                '<rect class="btn-bg" x="1276" y="18" width="92" height="28" rx="14"/>',
                '<text class="btn-label" x="1322" y="36" text-anchor="middle">Zoom Out</text>',
                '</g>',
                '<g id="reset-btn" class="btn">',
                '<rect class="btn-bg" x="1378" y="18" width="94" height="28" rx="14"/>',
                '<text class="btn-label" x="1425" y="36" text-anchor="middle">Reset View</text>',
                '</g>',
                '<text class="hint" x="1180" y="62">Mouse wheel to zoom. Drag to pan.</text>',
                '</g>',
            ]
        )

    parts.append('<g id="scene">')

    tick_count = 8
    for i in range(tick_count + 1):
        t_us = max_time_us * i / tick_count if tick_count else 0
        x = left + t_us * scale
        parts.append(f'<line x1="{x:.2f}" y1="{top - 18}" x2="{x:.2f}" y2="{height - bottom + 8}" stroke="#e5e7eb" stroke-width="1"/>')
        parts.append(f'<text x="{x:.2f}" y="{height - 22}" font-size="11" text-anchor="middle" fill="#6b7280">{t_us / 1000.0:.2f} ms</text>')

    for worker in workers:
        y = lane_y[worker]
        parts.append(f'<line x1="{left}" y1="{y}" x2="{width - right}" y2="{y}" stroke="#d1d5db" stroke-width="1.5"/>')
        parts.append(f'<text x="{left - 14}" y="{y + 5}" font-size="14" text-anchor="end" fill="#111827">worker {worker}</text>')

    for span in sorted(exec_spans, key=lambda item: (item.start_us, item.worker, item.txn)):
        y = lane_y[span.worker] - lane_height / 2
        x = left + span.start_us * scale
        bar_width = max(2.5, (span.end_us - span.start_us) * scale)
        color = txn_color(span.txn)
        parts.append(
            f'<rect x="{x:.2f}" y="{y:.2f}" width="{bar_width:.2f}" height="{lane_height}" '
            f'rx="5" fill="{color}" stroke="#475569" stroke-width="1">'
            f'<title>txn {span.txn}: execute {span.start_us:.3f}us -> {span.end_us:.3f}us</title>'
            f'</rect>'
        )
        if bar_width >= 18:
            tx = x + min(bar_width / 2.0, 30)
            parts.append(
                f'<text x="{tx:.2f}" y="{y + 18:.2f}" font-size="10" text-anchor="middle" fill="#111827">{span.txn}</text>'
            )

    validation_height = 12
    for span in sorted(validation_spans, key=lambda item: (item.start_us, item.worker, item.txn)):
        y = lane_y[span.worker] - validation_height / 2
        x = left + span.start_us * scale
        bar_width = max(2.0, (span.end_us - span.start_us) * scale)
        parts.append(
            f'<rect x="{x:.2f}" y="{y:.2f}" width="{bar_width:.2f}" height="{validation_height}" '
            f'rx="3" fill="#f59e0b" stroke="#92400e" stroke-width="1">'
            f'<title>txn {span.txn}: validate {span.start_us:.3f}us -> {span.end_us:.3f}us</title>'
            f'</rect>'
        )

    legend_y = height - 46
    parts.extend(
        [
            f'<rect x="{left}" y="{legend_y - 12}" width="18" height="12" rx="3" fill="{txn_color(1)}" stroke="#475569" stroke-width="1"/>',
            f'<text x="{left + 26}" y="{legend_y - 2}" font-size="12" fill="#374151">execute</text>',
            f'<rect x="{left + 110}" y="{legend_y - 12}" width="18" height="12" rx="3" fill="#f59e0b" stroke="#92400e" stroke-width="1"/>',
            f'<text x="{left + 136}" y="{legend_y - 2}" font-size="12" fill="#374151">validation</text>',
        ]
    )

    parts.append("</g>")

    if interactive:
        parts.extend(
            [
                "<script><![CDATA[",
                "const svg = document.documentElement;",
                "const scene = document.getElementById('scene');",
                "const zoomInBtn = document.getElementById('zoom-in-btn');",
                "const zoomOutBtn = document.getElementById('zoom-out-btn');",
                "const resetBtn = document.getElementById('reset-btn');",
                "let scale = 1;",
                "let tx = 0;",
                "let ty = 0;",
                "let dragging = false;",
                "let lastX = 0;",
                "let lastY = 0;",
                "function applyTransform() {",
                "  scene.setAttribute('transform', `translate(${tx} ${ty}) scale(${scale})`);",
                "}",
                "function zoomAt(clientX, clientY, factor) {",
                "  const rect = svg.getBoundingClientRect();",
                "  const px = clientX - rect.left;",
                "  const py = clientY - rect.top;",
                "  const nextScale = Math.min(12, Math.max(0.3, scale * factor));",
                "  const ratio = nextScale / scale;",
                "  tx = px - (px - tx) * ratio;",
                "  ty = py - (py - ty) * ratio;",
                "  scale = nextScale;",
                "  applyTransform();",
                "}",
                "function resetView() {",
                "  scale = 1;",
                "  tx = 0;",
                "  ty = 0;",
                "  applyTransform();",
                "}",
                "svg.addEventListener('wheel', (event) => {",
                "  event.preventDefault();",
                "  const factor = event.deltaY < 0 ? 1.12 : (1 / 1.12);",
                "  zoomAt(event.clientX, event.clientY, factor);",
                "}, { passive: false });",
                "svg.addEventListener('mousedown', (event) => {",
                "  if (event.target.closest && event.target.closest('#controls')) return;",
                "  dragging = true;",
                "  lastX = event.clientX;",
                "  lastY = event.clientY;",
                "});",
                "svg.addEventListener('mousemove', (event) => {",
                "  if (!dragging) return;",
                "  tx += event.clientX - lastX;",
                "  ty += event.clientY - lastY;",
                "  lastX = event.clientX;",
                "  lastY = event.clientY;",
                "  applyTransform();",
                "});",
                "window.addEventListener('mouseup', () => { dragging = false; });",
                "zoomInBtn.addEventListener('click', () => {",
                "  const rect = svg.getBoundingClientRect();",
                "  zoomAt(rect.left + rect.width / 2, rect.top + rect.height / 2, 1.2);",
                "});",
                "zoomOutBtn.addEventListener('click', () => {",
                "  const rect = svg.getBoundingClientRect();",
                "  zoomAt(rect.left + rect.width / 2, rect.top + rect.height / 2, 1 / 1.2);",
                "});",
                "resetBtn.addEventListener('click', resetView);",
                "applyTransform();",
                "]]></script>",
            ]
        )

    parts.append("</svg>")
    return "\n".join(parts)


def render_html(svg: str, title: str) -> str:
    escaped_title = html.escape(title)
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{escaped_title}</title>
  <style>
    :root {{
      color-scheme: light;
      --bg: #f4efe7;
      --panel: #fffdf8;
      --border: #d6cec0;
      --text: #1f2937;
      --muted: #6b7280;
      --accent: #9a3412;
    }}
    * {{
      box-sizing: border-box;
    }}
    body {{
      margin: 0;
      font-family: ui-sans-serif, system-ui, sans-serif;
      background:
        radial-gradient(circle at top left, #fff7ed 0%, transparent 28%),
        linear-gradient(180deg, #f8f4ec 0%, var(--bg) 100%);
      color: var(--text);
    }}
    .shell {{
      max-width: 100%;
      padding: 18px;
    }}
    .toolbar {{
      display: flex;
      gap: 10px;
      align-items: center;
      flex-wrap: wrap;
      margin-bottom: 12px;
    }}
    .toolbar button {{
      border: 1px solid var(--border);
      background: var(--panel);
      color: var(--text);
      border-radius: 999px;
      padding: 8px 14px;
      cursor: pointer;
      font: inherit;
    }}
    .toolbar button:hover {{
      border-color: var(--accent);
    }}
    .hint {{
      color: var(--muted);
      font-size: 14px;
    }}
    .viewport {{
      height: calc(100vh - 110px);
      min-height: 520px;
      overflow: hidden;
      border: 1px solid var(--border);
      border-radius: 18px;
      background: var(--panel);
      box-shadow: 0 20px 50px rgba(15, 23, 42, 0.08);
      cursor: grab;
      position: relative;
    }}
    .viewport.dragging {{
      cursor: grabbing;
    }}
    #canvas {{
      transform-origin: 0 0;
      will-change: transform;
      user-select: none;
    }}
    .footer {{
      margin-top: 10px;
      color: var(--muted);
      font-size: 13px;
    }}
  </style>
</head>
<body>
  <div class="shell">
    <div class="toolbar">
      <button id="zoom-in" type="button">Zoom In</button>
      <button id="zoom-out" type="button">Zoom Out</button>
      <button id="reset" type="button">Reset View</button>
      <span class="hint">Mouse wheel to zoom. Drag to pan.</span>
    </div>
    <div class="viewport" id="viewport">
      <div id="canvas">
{svg}
      </div>
    </div>
    <div class="footer">{escaped_title}</div>
  </div>
  <script>
    const viewport = document.getElementById("viewport");
    const canvas = document.getElementById("canvas");
    const zoomInButton = document.getElementById("zoom-in");
    const zoomOutButton = document.getElementById("zoom-out");
    const resetButton = document.getElementById("reset");

    let scale = 1;
    let translateX = 0;
    let translateY = 0;
    let dragging = false;
    let lastX = 0;
    let lastY = 0;

    function applyTransform() {{
      canvas.style.transform = `translate(${{translateX}}px, ${{translateY}}px) scale(${{scale}})`;
    }}

    function zoomAt(clientX, clientY, factor) {{
      const rect = viewport.getBoundingClientRect();
      const offsetX = clientX - rect.left;
      const offsetY = clientY - rect.top;
      const nextScale = Math.min(12, Math.max(0.3, scale * factor));
      const ratio = nextScale / scale;
      translateX = offsetX - (offsetX - translateX) * ratio;
      translateY = offsetY - (offsetY - translateY) * ratio;
      scale = nextScale;
      applyTransform();
    }}

    function resetView() {{
      scale = 1;
      translateX = 0;
      translateY = 0;
      applyTransform();
    }}

    viewport.addEventListener("wheel", (event) => {{
      event.preventDefault();
      const factor = event.deltaY < 0 ? 1.12 : 1 / 1.12;
      zoomAt(event.clientX, event.clientY, factor);
    }}, {{ passive: false }});

    viewport.addEventListener("mousedown", (event) => {{
      dragging = true;
      viewport.classList.add("dragging");
      lastX = event.clientX;
      lastY = event.clientY;
    }});

    window.addEventListener("mousemove", (event) => {{
      if (!dragging) {{
        return;
      }}
      translateX += event.clientX - lastX;
      translateY += event.clientY - lastY;
      lastX = event.clientX;
      lastY = event.clientY;
      applyTransform();
    }});

    window.addEventListener("mouseup", () => {{
      dragging = false;
      viewport.classList.remove("dragging");
    }});

    zoomInButton.addEventListener("click", () => {{
      const rect = viewport.getBoundingClientRect();
      zoomAt(rect.left + rect.width / 2, rect.top + rect.height / 2, 1.2);
    }});

    zoomOutButton.addEventListener("click", () => {{
      const rect = viewport.getBoundingClientRect();
      zoomAt(rect.left + rect.width / 2, rect.top + rect.height / 2, 1 / 1.2);
    }});

    resetButton.addEventListener("click", resetView);
    applyTransform();
  </script>
</body>
</html>
"""


def main():
    parser = argparse.ArgumentParser(description="Visualize a worker/transaction schedule from a microbench log slice.")
    parser.add_argument("log_path", type=Path, help="Path to the benchmark log file.")
    parser.add_argument("--start-line", type=int, default=2, help="First line to parse (1-based). Default: 2")
    parser.add_argument("--end-line", type=int, default=802, help="Last line to parse (1-based, inclusive). Default: 802")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Output path. Defaults to <log_stem>__schedule.html next to the log. Use a .svg suffix for interactive SVG output.",
    )
    args = parser.parse_args()

    output_path = args.output or args.log_path.with_name(args.log_path.stem + "__schedule.html")
    workers, exec_spans, validation_spans = load_events(args.log_path, args.start_line, args.end_line)
    title = f"{args.log_path.name} lines {args.start_line}-{args.end_line}"
    is_svg_output = output_path.suffix.lower() == ".svg"
    svg = render_svg(workers, exec_spans, validation_spans, title, interactive=is_svg_output)
    output = svg if is_svg_output else render_html(svg, title)
    output_path.write_text(output)
    summary_path = output_path.with_name(output_path.stem + "__timing_summary.txt")
    summary_path.write_text(render_stats_summary(exec_spans, validation_spans, title))
    per_txn_path = output_path.with_name(output_path.stem + "__per_txn.csv")
    write_per_txn_csv(per_txn_path, exec_spans, validation_spans)
    print(output_path)
    print(summary_path)
    print(per_txn_path)


if __name__ == "__main__":
    main()
