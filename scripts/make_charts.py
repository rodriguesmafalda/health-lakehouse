#!/usr/bin/env python3
"""Render the README charts (SVG) from the stored experiment results.

Reads only existing files (docs/deep-dives/results/storage/*.json, analysis/results*.json) and writes
docs/images/*.svg. Nothing is measured here. The sampling-bias values come from the table in
analysis/REPORT.md ("Heart-rate sampling bias"), which has no JSON file.

Usage: python3 scripts/make_charts.py     (standard library only)
"""

import json
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUTPUT_DIR = ROOT / "docs" / "images"
STORAGE_RESULTS = ROOT / "docs" / "deep-dives" / "results" / "storage"
ANALYSIS_DIR = ROOT / "analysis"

# Palette: first three categorical slots of the reference palette (light surface). Validated with
# validate_palette.js --pairs all: CVD delta E >= 9.2, normal-vision >= 24. Aqua is below 3:1 contrast on
# the surface, so every bar carries a visible value label.
SURFACE, INK, INK_SECONDARY, GRID = "#fcfcfb", "#0b0b0b", "#52514e", "#e6e5e1"
BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"
FONT = "-apple-system, 'Segoe UI', Helvetica, Arial, sans-serif"
CANVAS_WIDTH = 760


def svg_open(height):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {CANVAS_WIDTH} {height}" width="{CANVAS_WIDTH}" '
            f'height="{height}" font-family="{FONT}" role="img">\n'
            f'<rect width="{CANVAS_WIDTH}" height="{height}" fill="{SURFACE}"/>\n')


def text(x, y, content, size=12, fill=INK, weight="normal", anchor="start"):
    return (f'<text x="{x}" y="{y}" font-size="{size}" fill="{fill}" font-weight="{weight}" '
            f'text-anchor="{anchor}">{escape(content)}</text>\n')


def header(title, subtitle_lines, series, legend_y):
    """Title, workload lines and a legend (always present for two or more series)."""
    svg = text(20, 28, title, 15, INK, "600")
    line_y = 48
    for line in subtitle_lines:
        svg += text(20, line_y, line, 11.5, INK_SECONDARY)
        line_y += 16
    legend_x = 20
    for name, color in series:
        svg += f'<rect x="{legend_x}" y="{legend_y - 10}" width="12" height="12" rx="2" fill="{color}"/>\n'
        svg += text(legend_x + 18, legend_y, name, 12, INK_SECONDARY)
        legend_x += 18 + 7 * len(name) + 22
    return svg


def bar_path(left, top, width, height, corner_radius=3):
    """Bar anchored at `left` with a rounded data end (right side)."""
    width = max(width, 1.5)
    corner_radius = min(corner_radius, width, height / 2)
    right = left + width
    bottom = top + height
    return (f'M{left},{top} H{right - corner_radius} Q{right},{top} {right},{top + corner_radius} '
            f'V{bottom - corner_radius} Q{right},{bottom} {right - corner_radius},{bottom} H{left} Z')


def grouped_bars(left, top, width, groups, series_colors, axis_max, format_value, label_width=150, ticks=None,
                 axis_label="", group_height_override=None):
    """Horizontal grouped bars. groups = [(label, [value per series], [hover text per series])].

    Returns the SVG fragment and the y coordinate where the chart's footer text can start.
    """
    bar_height, gap_between_bars, gap_between_groups = 16, 3, 20
    plot_left = left + label_width
    plot_width = width - label_width - 70
    series_count = len(series_colors)
    bars_height = series_count * bar_height + (series_count - 1) * gap_between_bars
    group_height = group_height_override or bars_height
    bars_offset_in_group = (group_height - bars_height) / 2  # centres a single bar next to a taller group
    total_height = len(groups) * (group_height + gap_between_groups)
    bottom = top + total_height - gap_between_groups

    svg = ""
    for tick in ticks or []:
        tick_x = plot_left + plot_width * tick / axis_max
        svg += (f'<line x1="{tick_x}" y1="{top - 6}" x2="{tick_x}" y2="{bottom + 6}" '
                f'stroke="{GRID}" stroke-width="1"/>\n')
        svg += text(tick_x, bottom + 22, format_value(tick), 10.5, INK_SECONDARY, anchor="middle")
    if axis_label:
        svg += text(plot_left + plot_width / 2, bottom + 40, axis_label, 10.5, INK_SECONDARY, anchor="middle")

    group_top = top
    for label, values, hover_texts in groups:
        if label_width:
            svg += text(plot_left - 10, group_top + group_height / 2 + 4, label, 12, INK, anchor="end")
        for index, (value, color) in enumerate(zip(values, series_colors)):
            bar_top = group_top + bars_offset_in_group + index * (bar_height + gap_between_bars)
            bar_width = plot_width * value / axis_max
            svg += (f'<path d="{bar_path(plot_left, bar_top, bar_width, bar_height)}" fill="{color}">'
                    f'<title>{escape(hover_texts[index])}</title></path>\n')
            svg += text(plot_left + max(bar_width, 1.5) + 6, bar_top + bar_height - 4, format_value(value), 11.5, INK)
        group_top += group_height + gap_between_groups
    return svg, bottom + (46 if axis_label else 28)


def write(file_name, body, height):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUTPUT_DIR / file_name).write_text(svg_open(height) + body + "</svg>\n")
    print("wrote", OUTPUT_DIR / file_name)


def load_storage_results(name):
    return json.loads((STORAGE_RESULTS / f"{name}.json").read_text())


def load_analysis_results(file_name):
    return json.loads((ANALYSIS_DIR / file_name).read_text())


def format_count(value):
    return f"{value:,.0f}"


def chart_compaction_files():
    before, after = load_storage_results("before_compaction"), load_storage_results("after_compaction")
    table_names = ["heart_rate", "steps", "sleep_stages"]
    groups = [(table, [before["tables"][table]["data_files"], after["tables"][table]["data_files"]],
               [f"{table}: {before['tables'][table]['data_files']} data files before compaction",
                f"{table}: {after['tables'][table]['data_files']} data files after compaction"]) for table in table_names]
    body = header("Compaction cut the data-file count by 88-98%",
                  ["Iceberg data files per table, before and after bin-pack compaction. Workload: 50 users × 30 days, 1,049,835 messages,",
                   "streamed in 5,000-offset micro-batches (212 commits). Every table row set is identical before and after (fingerprint check)."],
                  [("Before compaction", ORANGE), ("After compaction", BLUE)], 100)
    bars, footer_y = grouped_bars(20, 130, CANVAS_WIDTH - 40, groups, [ORANGE, BLUE], 700, format_count,
                                  ticks=[0, 200, 400, 600], axis_label="data files")
    body += bars
    body += text(20, footer_y + 14, "Source: docs/deep-dives/results/storage/{before,after}_compaction.json. Laptop, single run.", 10.5, INK_SECONDARY)
    write("compaction-files.svg", body, footer_y + 28)


def chart_compaction_queries():
    before, after = load_storage_results("before_compaction")["queries"], load_storage_results("after_compaction")["queries"]
    queries = [("q5_all_users_7_days", "q5: all users, 7 d"), ("q6_all_users_7_days", "q6: all users, 7 d"),
               ("q1_one_user_7_days", "q1: one user, 7 d"), ("q2b_one_user_45_min", "q2b: one user, 45 min")]
    latency_groups = [(label, [before[key]["warm_median_seconds"], after[key]["warm_median_seconds"]],
                       [f"{label}: warm median {before[key]['warm_median_seconds']} s before",
                        f"{label}: warm median {after[key]['warm_median_seconds']} s after"]) for key, label in queries]
    rows_ratio_groups = [(label, [after[key]["rows_scanned"] / before[key]["rows_scanned"]],
                          [f"{label}: {before[key]['rows_scanned']:,} rows selected before, {after[key]['rows_scanned']:,} after"])
                         for key, label in queries]
    body = header("Compaction sped up every query, but single-user queries select about 4× more rows",
                  ["Left: warm median latency (5 runs). Right: rows selected after ÷ before (1× = unchanged). Same queries and results.",
                   "Workload: 50 users × 30 days in `lake.storage`, laptop. Rows are selected at planning; actual storage reads were not measured."],
                  [("Before compaction", ORANGE), ("After compaction", BLUE)], 100)

    def format_seconds(value):
        return f"{value:.2f} s"

    def format_ratio(value):
        return f"{value:.1f}×"

    latency_bars, latency_footer_y = grouped_bars(20, 150, 400, latency_groups, [ORANGE, BLUE], 3.0, format_seconds,
                                                  label_width=140, ticks=[0, 1, 2, 3], axis_label="warm median latency (s)")
    # The right panel has one bar per group: group_height_override=35 matches the two-bar groups of the left panel.
    ratio_bars, ratio_footer_y = grouped_bars(430, 150, 320, rows_ratio_groups, [BLUE], 5, format_ratio, label_width=0,
                                              ticks=[0, 1, 2, 3, 4], axis_label="rows selected, after ÷ before",
                                              group_height_override=35)
    body += latency_bars + ratio_bars
    body += text(430, 130, "Rows selected", 12, INK, "600") + text(20, 130, "Warm latency", 12, INK, "600")
    footer_y = max(latency_footer_y, ratio_footer_y)
    body += text(20, footer_y + 14, "Source: docs/deep-dives/results/storage/{before,after}_compaction.json. Single run on a laptop.", 10.5, INK_SECONDARY)
    write("compaction-queries.svg", body, footer_y + 28)


def chart_pruning():
    table_states = [("Before compaction\n(635 files)", "before_compaction"), ("After compaction\n(32 files)", "after_compaction"),
                    ("Large-batch reference\n(64 files)", "reference_large_batches")]
    groups = []
    for state_label, result_name in table_states:
        pruning = load_storage_results(result_name)["pruning"]
        files_with_raw_filter = pruning["raw_utc_filter_plus_local_date"]["files"]
        files_with_local_date_only = pruning["local_date_only"]["files"]
        one_line_label = state_label.replace("\n", " ")
        groups.append((state_label.split("\n")[0], [files_with_raw_filter, files_with_local_date_only],
                       [f"{one_line_label}: {files_with_raw_filter} files with the raw UTC filter",
                        f"{one_line_label}: {files_with_local_date_only} files with local date only"]))
    body = header("Only the raw UTC timestamp filter prunes partitions",
                  ["Heart-rate files selected at planning for one user and one local day (2026-10-15). All variants return the same result.",
                   "Workload: `lake.storage` (50 users × 30 days) and the large-batch reference `lake.bench`. Files selected, not bytes read."],
                  [("Raw UTC filter + local date", BLUE), ("Local date only", ORANGE)], 100)
    bars, footer_y = grouped_bars(20, 130, CANVAS_WIDTH - 40, groups, [BLUE, ORANGE], 180, format_count,
                                  ticks=[0, 50, 100, 150], axis_label="data files selected")
    body += bars
    body += text(20, footer_y + 14, "Source: the `pruning` entries of docs/deep-dives/results/storage/*.json.", 10.5, INK_SECONDARY)
    body += text(20, footer_y + 30, "In local-date-only queries, the files still skipped are skipped by user_id statistics, not by date.", 10.5, INK_SECONDARY)
    write("partition-pruning.svg", body, footer_y + 44)


def chart_sampling_bias():
    # Values from analysis/REPORT.md, "Heart-rate sampling bias" (small profile, seed 42).
    groups = [("Original generator", [85.4, 74.8, 74.4], ["naive mean 85.4 bpm", "minute-bucketed 74.8 bpm", "simulated true mean 74.4 bpm"]),
              ("Updated generator", [100.2, 81.7, 77.7], ["naive mean 100.2 bpm", "minute-bucketed 81.7 bpm", "simulated true mean 77.7 bpm"])]
    body = header("Naive heart-rate averages are biased by workout sampling; minute buckets remove most of it",
                  ["Mean heart rate (bpm) by estimator. Workouts are sampled about every 5 s, rest every few minutes. Workload: small profile",
                   "(10 users × 7 days, seed 42). The true mean exists only because the data is synthetic. Bucketed mean is still ~4 bpm high (updated)."],
                  [("Naive mean (all readings)", ORANGE), ("Minute-bucketed mean", BLUE), ("Simulated true mean", AQUA)], 100)

    def format_one_decimal(value):
        return f"{value:.1f}"

    bars, footer_y = grouped_bars(20, 130, CANVAS_WIDTH - 40, groups, [ORANGE, BLUE, AQUA], 110, format_one_decimal,
                                  label_width=150, ticks=[0, 25, 50, 75, 100], axis_label="mean heart rate (bpm)")
    body += bars
    body += text(20, footer_y + 14, "Source: analysis/REPORT.md (sampling-bias table). The bar axis starts at 0 bpm.", 10.5, INK_SECONDARY)
    write("hr-sampling-bias.svg", body, footer_y + 28)


def chart_real_vs_synthetic():
    updated_results = load_analysis_results("results.json")  # real data and the updated generator
    original_results = load_analysis_results("results-original-generator.json")
    stage_shares_per_run = [updated_results["physionet_sleep_accel"]["stage_share_of_sleep_time"],
                            original_results["synthetic"]["stage_share_of_sleep_time"],
                            updated_results["synthetic"]["stage_share_of_sleep_time"]]
    run_names = ["Real (PhysioNet, 31 nights)", "Original generator (61 nights)", "Updated generator (61 nights)"]
    run_colors = [BLUE, ORANGE, AQUA]
    stages = [("n1", "N1"), ("n2", "N2"), ("n3", "N3"), ("rem", "REM")]
    groups = [(stage_label, [100 * shares[stage_key] for shares in stage_shares_per_run],
               [f"{stage_label} share of sleep time, {run_name}: {100 * shares[stage_key]:.1f}%"
                for shares, run_name in zip(stage_shares_per_run, run_names)])
              for stage_key, stage_label in stages]
    body = header("The updated generator's sleep stages and awakenings are closer to real data",
                  ["Left: share of sleep time per stage. Right: awakenings per night (median, p10-p90). Real data: PhysioNet sleep-accel, in-lab",
                   "polysomnography, 31 subjects, 30-s epochs. Synthetic: 10 users. Real is a sleep-lab sample, not a consumer-wearable reference."],
                  list(zip(run_names, run_colors)), 100)

    def format_percent(value):
        return f"{value:.0f}%"

    shares_bars, shares_footer_y = grouped_bars(20, 150, 400, groups, run_colors, 70, format_percent, label_width=50,
                                                ticks=[0, 20, 40, 60], axis_label="share of sleep time")
    body += text(20, 134, "Stage share of sleep time", 12, INK, "600") + shares_bars

    # Right panel: a dot plot of awakenings per night (median dot, p10-p90 line).
    awakenings_per_run = [updated_results["physionet_sleep_accel"]["night_structure"]["awakenings"],
                          original_results["synthetic"]["night_structure"]["awakenings"],
                          updated_results["synthetic"]["night_structure"]["awakenings"]]
    plot_left, plot_width, axis_max = 480, 150, 30
    body += text(450, 134, "Awakenings per night", 12, INK, "600")
    for tick in (0, 10, 20, 30):
        tick_x = plot_left + plot_width * tick / axis_max
        body += (f'<line x1="{tick_x}" y1="140" x2="{tick_x}" y2="{shares_footer_y - 30}" stroke="{GRID}"/>\n'
                 + text(tick_x, shares_footer_y - 14, str(tick), 10.5, INK_SECONDARY, anchor="middle"))
    for index, (awakenings, color, run_name) in enumerate(zip(awakenings_per_run, run_colors, run_names)):
        row_y = 170 + index * 56
        x_p10, x_p90, x_median = (plot_left + plot_width * awakenings[statistic] / axis_max
                                  for statistic in ("p10", "p90", "median"))
        body += (f'<line x1="{x_p10}" y1="{row_y}" x2="{x_p90}" y2="{row_y}" stroke="{color}" stroke-width="3" '
                 f'stroke-linecap="round"><title>{escape(run_name)}: p10 {awakenings["p10"]:.0f}, p90 {awakenings["p90"]:.0f}</title></line>\n')
        body += (f'<circle cx="{x_median}" cy="{row_y}" r="6" fill="{color}" stroke="{SURFACE}" stroke-width="2">'
                 f'<title>{escape(run_name)}: median {awakenings["median"]:.0f}</title></circle>\n')
        body += text(x_p90 + 10, row_y + 4,
                     f"median {awakenings['median']:.0f} ({awakenings['p10']:.0f}-{awakenings['p90']:.0f})", 11.5, INK)
    body += text(plot_left + plot_width / 2, shares_footer_y - 0, "", 10)  # empty element kept so the SVG output is unchanged
    body += text(20, shares_footer_y + 14, "Source: analysis/results.json, analysis/results-original-generator.json.", 10.5, INK_SECONDARY)
    body += text(20, shares_footer_y + 30, "The updated generator is intentionally below polysomnography (an assumption, see analysis/REPORT.md).", 10.5, INK_SECONDARY)
    write("synthetic-vs-real.svg", body, shares_footer_y + 44)


def chart_stage_heart_rate_offsets():
    updated_results = load_analysis_results("results.json")  # real data and the updated generator
    original_results = load_analysis_results("results-original-generator.json")
    series = [(updated_results["physionet_sleep_accel"]["stage_hr_minus_n2_median_across_subjects"], BLUE, "Real (PhysioNet, 31 subjects)"),
              (original_results["synthetic"]["stage_hr_minus_n2_median_across_users"], ORANGE, "Original generator (10 users)"),
              (updated_results["synthetic"]["stage_hr_minus_n2_median_across_users"], AQUA, "Updated generator (10 users)")]
    stages = [("wake", "Wake"), ("n1", "N1"), ("n3", "N3"), ("rem", "REM")]
    body = header("Original sleep-stage heart-rate offsets were exaggerated; the update brought them closer",
                  ["Median heart rate of each stage minus the same subject's N2 median (bpm). Workload: PhysioNet sleep-accel (optical wrist",
                   "heart rate, 30-s epochs) vs the small profile (10 users, seed 42). Device-specific: not a physiological reference."],
                  [(name, color) for _, color, name in series], 100)
    plot_left, plot_width, axis_min, axis_max = 150, 520, -4, 12

    def x_position(offset_bpm):
        return plot_left + plot_width * (offset_bpm - axis_min) / (axis_max - axis_min)

    top, row_height = 140, 46
    for tick in range(axis_min, axis_max + 1, 4):
        body += (f'<line x1="{x_position(tick)}" y1="{top - 12}" x2="{x_position(tick)}" y2="{top + row_height * 4 - 12}" '
                 f'stroke="{GRID if tick else INK_SECONDARY}" stroke-width="1"/>\n')
        body += text(x_position(tick), top + row_height * 4 + 6, f"{tick:+d}" if tick else "0", 10.5, INK_SECONDARY, anchor="middle")
    body += text(x_position((axis_min + axis_max) / 2), top + row_height * 4 + 24, "stage median minus N2 median (bpm)",
                 10.5, INK_SECONDARY, anchor="middle")
    for row_index, (stage_key, stage_label) in enumerate(stages):
        row_y = top + row_index * row_height + 14
        body += text(plot_left - 14, row_y + 4, stage_label, 12, INK, anchor="end")
        for series_index, (stage_offsets, color, name) in enumerate(series):
            offset_bpm = stage_offsets[stage_key]["median_bpm"]
            dot_y = row_y - 10 + series_index * 10
            body += (f'<circle cx="{x_position(offset_bpm)}" cy="{dot_y}" r="4.5" fill="{color}" stroke="{SURFACE}" '
                     f'stroke-width="1.5"><title>{escape(name)}: {offset_bpm:+.1f} bpm</title></circle>\n')
            body += text(x_position(offset_bpm) + 9, dot_y + 4, f"{offset_bpm:+.1f}", 10.5, INK)
    footer_y = top + row_height * 4 + 30
    body += text(20, footer_y + 14, "Source: analysis/results.json, analysis/results-original-generator.json. Real N3 is slightly above N2; the cause is unknown.", 10.5, INK_SECONDARY)
    write("stage-hr-offsets.svg", body, footer_y + 28)


if __name__ == "__main__":
    chart_compaction_files()
    chart_compaction_queries()
    chart_pruning()
    chart_sampling_bias()
    chart_real_vs_synthetic()
    chart_stage_heart_rate_offsets()
