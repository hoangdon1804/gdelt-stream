#!/usr/bin/env python3
"""Charts for the report from experiments/results/*.json -> docs/img/exp_*.png
   ingestion/.venv/bin/python experiments/plot.py      (needs matplotlib)"""
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, "experiments", "results")
IMG = os.path.join(ROOT, "docs", "img")
BLUE, ORANGE, GREY = "#2a6fdb", "#e8833a", "#888888"


def load(name):
    p = os.path.join(RES, name + ".json")
    return json.load(open(p))["rows"] if os.path.exists(p) else None


def style(ax, title, xlabel, ylabel):
    ax.set_title(title, fontsize=11, loc="left")
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.grid(alpha=0.3)
    ax.spines[["top", "right"]].set_visible(False)


def save(fig, name):
    os.makedirs(IMG, exist_ok=True)
    fig.tight_layout()
    fig.savefig(os.path.join(IMG, name), dpi=130)
    plt.close(fig)
    print("wrote docs/img/" + name)


def throughput(rows):
    x = [r["offered_rps"] for r in rows]
    fig, (a, b) = plt.subplots(1, 2, figsize=(10, 3.8))
    a.plot(x, x, "--", color=GREY, label="lý tưởng (y = x)")
    a.plot(x, [r["processed_rps"] for r in rows], "o-", color=BLUE, label="xử lý được")
    style(a, "Thông lượng: tốc độ đưa vào vs xử lý", "đưa vào (bản ghi/s)", "xử lý (bản ghi/s)")
    a.legend()
    b.plot(x, [float(r["avg_batch_ms"]) / 1000 for r in rows], "o-", color=BLUE,
           label="thời gian batch TB")
    b.plot(x, [float(r["p95_s"]) for r in rows], "s-", color=ORANGE, label="độ tươi Gold p95")
    b.axhline(5, ls=":", color=GREY, label="trigger 5 s")
    style(b, "Độ trễ theo tải", "đưa vào (bản ghi/s)", "giây")
    b.legend()
    save(fig, "exp_throughput.png")


def window(rows):
    x = [r["window"] for r in rows]
    fig, axs = plt.subplots(1, 3, figsize=(11, 3.5))
    for ax, key, title, scale, unit in (
            (axs[0], "busy_seconds", "Thời gian xử lý", 1, "giây"),
            (axs[1], "max_state_rows", "State lớn nhất", 1e6, "triệu dòng"),
            (axs[2], "term_rows_written", "Dòng ghi ra ClickHouse (terms)", 1e6, "triệu dòng")):
        ax.bar(x, [float(r[key]) / scale for r in rows], color=[BLUE, ORANGE, "#c0392b"])
        style(ax, title, "cửa sổ", unit)
    save(fig, "exp_window.png")


def scale(rows):
    x = [r["cores"] for r in rows]
    fig, (a, b) = plt.subplots(1, 2, figsize=(10, 3.8))
    a.plot(x, [r["rows_per_s"] for r in rows], "o-", color=BLUE)
    style(a, "Thông lượng theo số core", "số core Spark", "bản ghi/s")
    a.set_xticks(x)
    b.plot(x, x, "--", color=GREY, label="tuyến tính")
    b.plot(x, [r["speedup"] for r in rows], "o-", color=BLUE, label="đo được")
    style(b, "Speedup", "số core Spark", "speedup")
    b.set_xticks(x)
    b.legend()
    save(fig, "exp_scale.png")


def main():
    for name, fn in (("e1_throughput", throughput), ("e2_window", window), ("e3_scale", scale)):
        rows = load(name)
        if rows:
            fn(rows)


if __name__ == "__main__":
    main()
