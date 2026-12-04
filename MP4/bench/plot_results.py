#!/usr/bin/env python3
"""
Parse MP4/bench/raw_results.txt, compute mean & standard deviation across trials,
print a summary table, save summary.json, and generate clean SVG + PNG charts
(mean bars + std dev error bars) with zero third-party dependencies.
"""

import argparse
import collections
import json
import math
import os
import shutil
import statistics
import subprocess


def parse_results(path: str):
    data = collections.defaultdict(list)
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line.startswith("RESULT|"):
                continue
            parts = line.split("|")
            if len(parts) < 6:
                continue
            sys_name = parts[1]
            exp = parts[2]
            kv = {}
            for p in parts[3:]:
                if "=" in p:
                    k, v = p.split("=", 1)
                    kv[k] = float(v)
            data[(sys_name, exp)].append((kv["out_tuples"], kv["elapsed_sec"], kv["tps"]))
    return data


def summarize(vals):
    if not vals:
        return 0.0, 0.0
    mean = statistics.mean(vals)
    std = statistics.stdev(vals) if len(vals) >= 2 else 0.0
    return mean, std


def write_grouped_bar_svg(svg_path, title, ylabel, exps, labels, rs_means, rs_stds, sp_means, sp_stds, fmt_val):
    W, H = 900, 500
    ml, mr, mt, mb = 95, 35, 70, 90
    pw, ph = W - ml - mr, H - mt - mb

    raw_max = max(
        [m + s for m, s in zip(rs_means, rs_stds)] +
        [m + s for m, s in zip(sp_means, sp_stds)] +
        [1.0]
    )
    # Round y_max up to a nice clean tick ceiling
    exp10 = 10 ** math.floor(math.log10(raw_max))
    y_max = math.ceil((raw_max * 1.15) / exp10) * exp10

    def y_px(v):
        return mt + ph - (v / y_max) * ph

    svg = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}">',
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        '<style>',
        '  text { font-family: -apple-system, BlinkMacSystemFont, "Helvetica Neue", Arial, sans-serif; fill: #1e293b; }',
        '  .title { font-size: 18px; font-weight: 700; }',
        '  .axis-label { font-size: 14px; font-weight: 600; }',
        '  .tick { font-size: 12px; fill: #475569; }',
        '  .val { font-size: 11px; font-weight: 600; fill: #0f172a; }',
        '  .legend { font-size: 13px; font-weight: 500; }',
        '</style>',
        f'<text x="{W/2}" y="34" text-anchor="middle" class="title">{title}</text>',
    ]

    # Horizontal gridlines and Y ticks (5 intervals)
    for i in range(6):
        val = (y_max / 5.0) * i
        yp = y_px(val)
        svg.append(f'<line x1="{ml}" y1="{yp:.1f}" x2="{W - mr}" y2="{yp:.1f}" stroke="#e2e8f0" stroke-width="1"/>')
        svg.append(f'<text x="{ml - 10}" y="{yp + 4:.1f}" text-anchor="end" class="tick">{fmt_val(val)}</text>')

    # Axes
    svg.append(f'<line x1="{ml}" y1="{mt}" x2="{ml}" y2="{mt + ph}" stroke="#334155" stroke-width="1.5"/>')
    svg.append(f'<line x1="{ml}" y1="{mt + ph}" x2="{W - mr}" y2="{mt + ph}" stroke="#334155" stroke-width="1.5"/>')
    svg.append(
        f'<text x="24" y="{mt + ph/2:.1f}" text-anchor="middle" class="axis-label" '
        f'transform="rotate(-90 24 {mt + ph/2:.1f})">{ylabel}</text>'
    )

    # Legend (top right)
    lx, ly = W - mr - 295, 48
    svg.append(f'<rect x="{lx}" y="{ly}" width="14" height="14" rx="2" fill="#2563eb"/>')
    svg.append(f'<text x="{lx + 20}" y="{ly + 12}" class="legend">RainStorm (C++ / DKVS)</text>')
    svg.append(f'<rect x="{lx + 175}" y="{ly}" width="14" height="14" rx="2" fill="#f97316"/>')
    svg.append(f'<text x="{lx + 195}" y="{ly + 12}" class="legend">Spark 4.1.3</text>')

    # Grouped bars
    n = len(exps)
    group_w = pw / n
    bar_w = min(56.0, group_w * 0.30)
    gap = 10.0

    for i, exp in enumerate(exps):
        cx = ml + group_w * (i + 0.5)
        series = [
            (cx - bar_w - gap / 2, rs_means[i], rs_stds[i], "#2563eb"),
            (cx + gap / 2, sp_means[i], sp_stds[i], "#f97316"),
        ]
        for bx, m, s, color in series:
            top = y_px(m)
            base = y_px(0)
            bh = max(0.0, base - top)
            svg.append(
                f'<rect x="{bx:.1f}" y="{top:.1f}" width="{bar_w:.1f}" height="{bh:.1f}" '
                f'rx="3" fill="{color}" stroke="#0f172a" stroke-width="0.6"/>'
            )
            # Error bar (mean +/- std dev)
            err_top = y_px(min(y_max, m + s))
            err_bot = y_px(max(0.0, m - s))
            ex = bx + bar_w / 2.0
            svg.append(f'<line x1="{ex:.1f}" y1="{err_top:.1f}" x2="{ex:.1f}" y2="{err_bot:.1f}" stroke="#0f172a" stroke-width="1.5"/>')
            svg.append(f'<line x1="{ex - 6:.1f}" y1="{err_top:.1f}" x2="{ex + 6:.1f}" y2="{err_top:.1f}" stroke="#0f172a" stroke-width="1.5"/>')
            svg.append(f'<line x1="{ex - 6:.1f}" y1="{err_bot:.1f}" x2="{ex + 6:.1f}" y2="{err_bot:.1f}" stroke="#0f172a" stroke-width="1.5"/>')
            # Value label above error bar
            svg.append(f'<text x="{ex:.1f}" y="{err_top - 6:.1f}" text-anchor="middle" class="val">{fmt_val(m)}</text>')

        # Two-line X label
        l1, l2 = labels[exp]
        svg.append(f'<text x="{cx:.1f}" y="{mt + ph + 24}" text-anchor="middle" class="tick" font-weight="600">{l1}</text>')
        svg.append(f'<text x="{cx:.1f}" y="{mt + ph + 42}" text-anchor="middle" class="tick">{l2}</text>')

    svg.append('</svg>')
    with open(svg_path, "w", encoding="utf-8") as f:
        f.write("\n".join(svg))
    print(f"Saved SVG: {svg_path}")


def convert_svg_to_png(svg_path: str, png_path: str):
    if shutil.which("sips"):
        res = subprocess.run(
            ["sips", "-s", "format", "png", svg_path, "--out", png_path],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        if res.returncode == 0 and os.path.exists(png_path):
            print(f"Saved PNG (sips): {png_path}")
            return
    if shutil.which("qlmanage"):
        out_dir = os.path.dirname(os.path.abspath(png_path))
        subprocess.run(["qlmanage", "-t", "-s", "1600", "-o", out_dir, svg_path],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        generated = svg_path + ".png"
        if os.path.exists(generated):
            os.replace(generated, png_path)
            print(f"Saved PNG (qlmanage): {png_path}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="MP4/bench/raw_results.txt")
    parser.add_argument("--out-json", default="MP4/bench/summary.json")
    parser.add_argument("--out-dir", default="MP4/bench")
    args = parser.parse_args()

    data = parse_results(args.input)
    exps = ["1A", "1B", "2A", "2B"]
    labels = {
        "1A": ("Exp 1A: Filter + Count", "DS1: Roadway Signs (200 MB)"),
        "1B": ("Exp 1B: Filter + Transform", "DS1: Roadway Signs (200 MB)"),
        "2A": ("Exp 2A: Filter + Count", "DS2: Web Access Logs (200 MB)"),
        "2B": ("Exp 2B: Filter + Transform", "DS2: Web Access Logs (200 MB)"),
    }

    summary = {}
    print("| Experiment | System | Trials | Out Tuples | Mean Throughput (tuples/s) | Std Dev | Mean Elapsed (s) |")
    print("|------------|--------|--------|------------|----------------------------|---------|------------------|")
    for exp in exps:
        summary[exp] = {}
        for sys_name in ["rainstorm", "spark"]:
            rows = data.get((sys_name, exp), [])
            tps_vals = [r[2] for r in rows]
            sec_vals = [r[1] for r in rows]
            out_cnt = int(rows[0][0]) if rows else 0
            m_tps, s_tps = summarize(tps_vals)
            m_sec, s_sec = summarize(sec_vals)
            summary[exp][sys_name] = {
                "trials": len(rows),
                "out_tuples": out_cnt,
                "mean_tps": m_tps,
                "std_tps": s_tps,
                "mean_sec": m_sec,
                "std_sec": s_sec,
                "raw_tps": tps_vals,
                "raw_sec": sec_vals,
            }
            print(f"| {exp} | {sys_name} | {len(rows)} | {out_cnt:,} | {m_tps:,.1f} | {s_tps:,.1f} | {m_sec:.2f} ± {s_sec:.2f} |")

    with open(args.out_json, "w", encoding="utf-8") as jf:
        json.dump(summary, jf, indent=2)

    rs_tps = [summary[e]["rainstorm"]["mean_tps"] for e in exps]
    rs_tps_sd = [summary[e]["rainstorm"]["std_tps"] for e in exps]
    sp_tps = [summary[e]["spark"]["mean_tps"] for e in exps]
    sp_tps_sd = [summary[e]["spark"]["std_tps"] for e in exps]

    tps_svg = os.path.join(args.out_dir, "plot_throughput.svg")
    tps_png = os.path.join(args.out_dir, "plot_throughput.png")
    write_grouped_bar_svg(
        tps_svg,
        "RainStorm vs. Spark Streaming Throughput (10 VMs, Mean ± Std Dev, n=3)",
        "Output Throughput (tuples / sec)",
        exps, labels, rs_tps, rs_tps_sd, sp_tps, sp_tps_sd,
        lambda v: f"{v:,.0f}",
    )
    convert_svg_to_png(tps_svg, tps_png)

    rs_sec = [summary[e]["rainstorm"]["mean_sec"] for e in exps]
    rs_sec_sd = [summary[e]["rainstorm"]["std_sec"] for e in exps]
    sp_sec = [summary[e]["spark"]["mean_sec"] for e in exps]
    sp_sec_sd = [summary[e]["spark"]["std_sec"] for e in exps]

    sec_svg = os.path.join(args.out_dir, "plot_runtime.svg")
    sec_png = os.path.join(args.out_dir, "plot_runtime.png")
    write_grouped_bar_svg(
        sec_svg,
        "RainStorm vs. Spark Streaming Completion Time (10 VMs, Mean ± Std Dev, n=3)",
        "Total Runtime (seconds)",
        exps, labels, rs_sec, rs_sec_sd, sp_sec, sp_sec_sd,
        lambda v: f"{v:.1f}s",
    )
    convert_svg_to_png(sec_svg, sec_png)


if __name__ == "__main__":
    main()
