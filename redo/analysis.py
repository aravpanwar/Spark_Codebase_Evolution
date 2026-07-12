"""Six-month apache/spark analysis over the gharc redo output.

Reproduces the aggregations from ../spark_6month_analysis.py (monthly
contributor metrics, event type distribution, event categories, contributor
tiers, top contributors, weekday patterns) and compares them against the
numbers published from the original class-project run.

The original used PySpark because the raw months were tens of GB before
filtering. The gharc output is already filtered down to tens of thousands of
rows, so pandas is enough here; no Spark or Java required.

Usage:
    python analysis.py                       # reads data/gharchive_2024_*.parquet
    python analysis.py --data "data/gharchive_smoke.parquet"
"""
import argparse
import glob
import json
import os

import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
RESULTS_DIR = os.path.join(BASE_DIR, "results")

WINDOW_START = "2024-01-01"
WINDOW_END = "2024-07-01"

EVENT_CATEGORIES = {
    "code_review": ["PullRequestReviewEvent", "PullRequestReviewCommentEvent"],
    "development": ["PushEvent", "PullRequestEvent", "CreateEvent", "DeleteEvent"],
    "discussion": ["IssueCommentEvent", "CommitCommentEvent"],
    "community": ["WatchEvent", "ForkEvent"],
}

TIERS = [
    ("Core", 1000),
    ("Active", 100),
    ("Occasional", 10),
    ("Casual", 0),
]

# Published numbers from the original run, for comparison. The monthly rows
# are clean, but the original totals, event types, and tiers were computed
# before the bleed-over fix and so include 26 stray July events; expect the
# redo to differ from those by a small margin, plus a few events that sit on
# hour boundaries (GHArchive files events by delivery hour, the analysis
# windows by created_at).
ORIGINAL = {
    "monthly_events": {1: 6085, 2: 5526, 3: 7590, 4: 8696, 5: 7418, 6: 4896},
    "monthly_contributors": {1: 508, 2: 471, 3: 515, 4: 526, 5: 481, 6: 442},
    "total_events": 40211,          # sum of the monthly rows, July excluded
    "total_contributors": 2384,     # includes the pre-fix July events
    "event_types": {
        "PullRequestReviewEvent": 13142,
        "PullRequestReviewCommentEvent": 9902,
        "IssueCommentEvent": 7775,
        "PullRequestEvent": 4948,
        "PushEvent": 2258,
        "WatchEvent": 1556,
        "ForkEvent": 624,
        "CreateEvent": 19,
        "DeleteEvent": 10,
        "CommitCommentEvent": 3,
    },
    "tiers": {                      # contributors, events
        "Casual": (2208, 2881),
        "Occasional": (130, 4246),
        "Active": (37, 11849),
        "Core": (9, 21261),
    },
    "top_contributor": ("dongjoon-hyun", 5256),
}

# Chart colors, taken from a validated palette. Blue and aqua are the first
# two categorical slots; ink and grid colors keep text and chrome recessive.
C_BLUE = "#2a78d6"
C_AQUA = "#1baf7a"
INK = "#0b0b0b"
INK_2 = "#52514e"
MUTED = "#898781"
GRID = "#e1e0d9"
BASELINE = "#c3c2b7"
SURFACE = "#fcfcfb"


def load_events(data_glob):
    paths = sorted(glob.glob(data_glob))
    if not paths:
        raise SystemExit(f"No Parquet files match {data_glob}; run download.py first.")
    frames = []
    for path in paths:
        raw = pd.read_parquet(path, columns=["id", "type", "actor", "repo", "created_at"])
        print(f"Loaded {len(raw):,} events from {os.path.basename(path)}")
        frames.append(raw)
    df = pd.concat(frames, ignore_index=True)

    df["contributor"] = df["actor"].map(
        lambda s: json.loads(s).get("login") if isinstance(s, str) else None)
    df["repo_name"] = df["repo"].map(
        lambda s: json.loads(s).get("name") if isinstance(s, str) else None)
    df["created_at"] = pd.to_datetime(df["created_at"], utc=True, format="mixed")

    # Same row filters as the original analysis, including the created_at
    # window that fixed the bleed-over.
    df = df[
        (df["repo_name"] == "apache/spark")
        & df["contributor"].notna()
        & df["type"].notna()
        & df["created_at"].notna()
        & (df["created_at"] >= WINDOW_START)
        & (df["created_at"] < WINDOW_END)
    ].copy()

    dupes = int(df["id"].duplicated().sum())
    if dupes:
        print(f"Note: {dupes} duplicate event ids present (kept, matching the original)")

    df["month"] = df["created_at"].dt.month
    df["weekday"] = df["created_at"].dt.dayofweek  # 0 = Monday
    return df


def print_table(df, title):
    print(f"\n{title}")
    print(df.to_string(index=False))


def compare(label, original, redo):
    delta = redo - original
    sign = "+" if delta >= 0 else ""
    print(f"  {label:<38} {original:>8,} {redo:>8,} {sign}{delta}")


def main():
    parser = argparse.ArgumentParser(description="Analyze the gharc redo output.")
    parser.add_argument("--data", default=os.path.join(BASE_DIR, "data", "gharchive_2024_*.parquet"))
    args = parser.parse_args()

    os.makedirs(RESULTS_DIR, exist_ok=True)
    df = load_events(args.data)
    total = len(df)
    print(f"\nEvents in window after filters: {total:,}")

    # Monthly contributor metrics
    monthly = (df.groupby("month")
                 .agg(unique_contributors=("contributor", "nunique"),
                      total_events=("id", "size"),
                      activity_types=("type", "nunique"))
                 .reset_index())
    print_table(monthly, "Monthly contributor metrics")

    # Event type distribution
    types = (df.groupby("type")
               .agg(event_count=("id", "size"),
                    unique_actors=("contributor", "nunique"))
               .sort_values("event_count", ascending=False)
               .reset_index())
    print_table(types, "Event type distribution")

    # Event categories
    rows = []
    for category, events in EVENT_CATEGORIES.items():
        count = int(df["type"].isin(events).sum())
        rows.append({"category": category, "count": count,
                     "percentage": round(count / total * 100, 1) if total else 0.0})
    categories = pd.DataFrame(rows)
    print_table(categories, "Event categories")

    # Contributor tiers
    per_contributor = (df.groupby("contributor")
                         .agg(total_events=("id", "size"),
                              activity_diversity=("type", "nunique"),
                              active_months=("month", "nunique"))
                         .reset_index())

    def tier_of(events):
        for name, floor in TIERS:
            if events >= floor:
                return name
        return "Casual"

    per_contributor["tier"] = per_contributor["total_events"].map(tier_of)
    tier_order = ["Casual", "Occasional", "Active", "Core"]
    tiers = (per_contributor.groupby("tier")
                            .agg(contributors=("contributor", "size"),
                                 total_events=("total_events", "sum"))
                            .reindex(tier_order)
                            .fillna(0).astype(int)
                            .reset_index())
    print_table(tiers, "Contributor tiers")

    top10 = (per_contributor.sort_values("total_events", ascending=False)
                            .head(10)
                            .reset_index(drop=True))
    print_table(top10, "Top 10 contributors")

    review_share = categories.loc[categories["category"] == "code_review", "percentage"]
    review_pct = float(review_share.iloc[0]) if not review_share.empty else 0.0

    # Comparison against the original run
    print("\nComparison with the original run")
    print("  (original event-type, tier, and contributor totals include the")
    print("  26 pre-fix July events, so small deltas are expected there)")
    print(f"  {'metric':<38} {'original':>8} {'redo':>8} delta")
    compare("total events (fixed window)", ORIGINAL["total_events"], total)
    for m in sorted(ORIGINAL["monthly_events"]):
        row = monthly[monthly["month"] == m]
        redo_events = int(row["total_events"].iloc[0]) if not row.empty else 0
        compare(f"events in 2024-{m:02d}", ORIGINAL["monthly_events"][m], redo_events)
    for m in sorted(ORIGINAL["monthly_contributors"]):
        row = monthly[monthly["month"] == m]
        redo_c = int(row["unique_contributors"].iloc[0]) if not row.empty else 0
        compare(f"contributors in 2024-{m:02d}", ORIGINAL["monthly_contributors"][m], redo_c)
    compare("unique contributors", ORIGINAL["total_contributors"],
            int(per_contributor["contributor"].nunique()))
    for etype, count in ORIGINAL["event_types"].items():
        row = types[types["type"] == etype]
        redo_count = int(row["event_count"].iloc[0]) if not row.empty else 0
        compare(etype, count, redo_count)

    top_name, top_events = ORIGINAL["top_contributor"]
    row = per_contributor[per_contributor["contributor"] == top_name]
    redo_top = int(row["total_events"].iloc[0]) if not row.empty else 0
    compare(f"{top_name} events", top_events, redo_top)

    # Persist the headline numbers for the README table
    summary = {
        "window": [WINDOW_START, WINDOW_END],
        "total_events": total,
        "unique_contributors": int(per_contributor["contributor"].nunique()),
        "review_percentage": review_pct,
        "monthly": monthly.to_dict(orient="records"),
        "event_types": types.to_dict(orient="records"),
        "tiers": tiers.to_dict(orient="records"),
        "top10": top10.to_dict(orient="records"),
    }
    summary_path = os.path.join(RESULTS_DIR, "analysis_summary.json")
    with open(summary_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    print(f"\nSummary written to {summary_path}")

    make_figure(monthly, categories, tiers, df, total)


def style_axis(ax):
    ax.set_facecolor(SURFACE)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(BASELINE)
    ax.tick_params(colors=MUTED, labelsize=9)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def make_figure(monthly, categories, tiers, df, total):
    fig, axes = plt.subplots(2, 2, figsize=(12, 8), facecolor=SURFACE)
    fig.suptitle("apache/spark GitHub activity, January to June 2024 (gharc redo)",
                 color=INK, fontsize=13)

    # Monthly unique contributors
    ax = axes[0][0]
    style_axis(ax)
    labels = [f"2024-{m:02d}" for m in monthly["month"]]
    ax.plot(labels, monthly["unique_contributors"], color=C_BLUE,
            linewidth=2, marker="o", markersize=6)
    ax.set_ylim(bottom=0, top=monthly["unique_contributors"].max() * 1.2)
    ax.set_title("Unique contributors per month", color=INK_2, fontsize=11)

    # Event categories
    ax = axes[0][1]
    style_axis(ax)
    bars = ax.bar(categories["category"], categories["percentage"],
                  color=C_BLUE, width=0.55)
    for bar, pct in zip(bars, categories["percentage"]):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 0.8,
                f"{pct:.1f}%", ha="center", color=INK_2, fontsize=9)
    ax.set_title("Share of events by category", color=INK_2, fontsize=11)

    # Contributor tiers: share of people versus share of events. The original
    # drew this as a pie of contributor counts, which hid the point; the Core
    # slice was too small to see even though it carries half the events.
    ax = axes[1][0]
    style_axis(ax)
    total_contributors = tiers["contributors"].sum()
    total_tier_events = tiers["total_events"].sum()
    x = range(len(tiers))
    width = 0.38
    people = [c / total_contributors * 100 if total_contributors else 0
              for c in tiers["contributors"]]
    events = [e / total_tier_events * 100 if total_tier_events else 0
              for e in tiers["total_events"]]
    b1 = ax.bar([i - width / 2 for i in x], people, width, color=C_BLUE,
                label="share of contributors")
    b2 = ax.bar([i + width / 2 for i in x], events, width, color=C_AQUA,
                label="share of events")
    for bars in (b1, b2):
        for bar in bars:
            ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 1.2,
                    f"{bar.get_height():.0f}%", ha="center", color=INK_2, fontsize=8)
    ax.set_xticks(list(x))
    ax.set_xticklabels(tiers["tier"])
    ax.legend(frameon=False, fontsize=9, labelcolor=INK_2)
    ax.set_title("Contributor tiers: people versus events", color=INK_2, fontsize=11)

    # Weekday activity
    ax = axes[1][1]
    style_axis(ax)
    day_names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    weekday = df.groupby("weekday")["id"].size().reindex(range(7), fill_value=0)
    ax.bar(day_names, weekday.values, color=C_BLUE, width=0.55)
    ax.set_title("Events by day of week (UTC)", color=INK_2, fontsize=11)

    fig.tight_layout(rect=(0, 0, 1, 0.96))
    out = os.path.join(RESULTS_DIR, "comprehensive_analysis_redo.png")
    fig.savefig(out, dpi=200, facecolor=SURFACE, bbox_inches="tight")
    print(f"Figure written to {out}")


if __name__ == "__main__":
    main()
