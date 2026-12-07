"""Charts for the write-up, from a run directory.

  python chart.py <OUT>

<OUT>/chart-snapshots.png  snapshots per table over the run, every recorded
                           version (cpu table), A vs B (vs C)
<OUT>/chart-files.png      live data files per table, same
<OUT>/chart-metadata.png   metadata bytes on storage (all tables), from the listings
"""

import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

LABELS = {"A": "Arc, export every 12 s (maintenance on)",
          "B": "Naive writer, commit target 12 s (no maintenance)",
          "C": "Arc, export every 3 min (maintenance on)"}
COLORS = {"A": "#2a6fdb", "B": "#d9534f", "C": "#7a8a99"}
STYLES = {"A": "-", "B": "-", "C": "--"}


def load(out, name):
    with open(os.path.join(out, name)) as f:
        return [json.loads(ln) for ln in f if ln.strip()]


def main():
    out = sys.argv[1]
    m = sys.argv[2] if len(sys.argv) > 2 else "cpu"
    vs = [v for v in load(out, "versions.jsonl") if v.get("m") == m and "snapshots" in v]
    t0 = min(v["ts"] for v in vs)
    for key, fname, ylabel, log in (("snapshots", "chart-snapshots.png", "snapshots in table metadata", False),
                                    ("snapshots", "chart-snapshots-log.png", "snapshots in table metadata (log)", True),
                                    ("data_files", "chart-files.png", "live data files", False),
                                    ("manifests", "chart-manifests.png", "manifests in current snapshot", False),
                                    ("manifests", "chart-manifests-log.png", "manifests in current snapshot (log)", True)):
        fig, ax = plt.subplots(figsize=(10, 5), dpi=150)
        if log:
            ax.set_yscale("log")
        # C first and dashed, so A is drawn on top where the two coincide.
        for arm in sorted({v["arm"] for v in vs}, key=lambda a: {"C": 0, "B": 1, "A": 2}.get(a, 3)):
            pts = [((v["ts"] - t0) / 3600, v.get(key)) for v in vs if v["arm"] == arm and v.get(key) is not None]
            ax.step([p[0] for p in pts], [p[1] for p in pts], where="post", label=LABELS.get(arm, arm),
                    color=COLORS.get(arm), linestyle=STYLES.get(arm, "-"), linewidth=1.4)
        ax.set_xlabel("hours since start")
        ax.set_ylabel(ylabel)
        ax.set_title(f"{ylabel} — table '{m}'")
        ax.grid(alpha=0.3)
        ax.legend()
        fig.tight_layout()
        fig.savefig(os.path.join(out, fname))
        plt.close(fig)

    st = load(out, "storage.jsonl")
    fig, ax = plt.subplots(figsize=(10, 5), dpi=150)
    for arm in ("A", "B", "C"):
        by_ts = {}
        for s in st:
            meta = s.get(f"{arm}_meta")
            if meta is None:
                continue
            k = round(s["ts"] / 60)
            by_ts.setdefault(k, 0)
            by_ts[k] += sum(c["bytes"] for c in meta.values())
        if by_ts:
            xs = sorted(by_ts)
            ax.plot([(x * 60 - t0) / 3600 for x in xs], [by_ts[x] / 2**20 for x in xs], label=LABELS[arm],
                    color=COLORS[arm], linestyle=STYLES[arm])
    ax.set_xlabel("hours since start")
    ax.set_yscale("log")
    ax.set_ylabel("Iceberg metadata on storage (MiB, all tables, log)")
    ax.grid(alpha=0.3)
    ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(out, "chart-metadata.png"))


if __name__ == "__main__":
    main()
