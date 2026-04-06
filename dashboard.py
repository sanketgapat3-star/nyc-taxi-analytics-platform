"""
dashboard.py
------------
Generates business insight charts from the processed NYC Taxi dataset.
Reads from local Parquet (output of etl_pipeline.py) or from Athena.

Run: python dashboard.py --data-path /tmp/nyc_taxi_processed
     python dashboard.py --athena --s3-bucket your-bucket --region ap-south-1
"""

import argparse
import logging
import boto3
import time
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
from pathlib import Path

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

OUTPUT_DIR = Path("./charts")
OUTPUT_DIR.mkdir(exist_ok=True)

STYLE = {
    "figure.facecolor": "white",
    "axes.facecolor":   "#f8f9fa",
    "axes.spines.top":  False,
    "axes.spines.right":False,
    "font.family":      "sans-serif",
}
plt.rcParams.update(STYLE)
COLORS = ["#1B3A6B", "#2563EB", "#60A5FA", "#93C5FD", "#BFDBFE", "#DBEAFE"]


def load_local(data_path: str) -> pd.DataFrame:
    """Load processed Parquet files into Pandas."""
    logger.info(f"Loading data from {data_path}...")
    df = pd.read_parquet(data_path)
    logger.info(f"Loaded {len(df):,} records")
    return df


def run_athena_query(query: str, database: str, s3_output: str, region: str) -> pd.DataFrame:
    """Execute an Athena query and return results as DataFrame."""
    client = boto3.client("athena", region_name=region)
    response = client.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": s3_output},
    )
    execution_id = response["QueryExecutionId"]

    # Poll for completion
    while True:
        result = client.get_query_execution(QueryExecutionId=execution_id)
        state = result["QueryExecution"]["Status"]["State"]
        if state == "SUCCEEDED":
            break
        elif state in ["FAILED", "CANCELLED"]:
            raise RuntimeError(f"Athena query failed: {state}")
        time.sleep(2)

    # Get results
    paginator = client.get_paginator("get_query_results")
    rows = []
    columns = None
    for page in paginator.paginate(QueryExecutionId=execution_id):
        if columns is None:
            columns = [c["Label"] for c in page["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]]
        for row in page["ResultSet"]["Rows"][1:]:  # skip header
            rows.append([d.get("VarCharValue", "") for d in row["Data"]])

    return pd.DataFrame(rows, columns=columns)


# ── Chart 1: Peak Demand Hours ─────────────────────────────────────────────
def chart_peak_hours(df: pd.DataFrame):
    hourly = (df.groupby("pickup_hour")
                .agg(total_trips=("trip_distance", "count"),
                     avg_fare=("fare_amount", "mean"))
                .reset_index())

    fig, ax1 = plt.subplots(figsize=(12, 5))
    bars = ax1.bar(hourly["pickup_hour"], hourly["total_trips"],
                   color=COLORS[1], alpha=0.85, label="Trip Count")
    ax1.set_xlabel("Hour of Day", fontsize=12)
    ax1.set_ylabel("Number of Trips", fontsize=12)
    ax1.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x/1000:.0f}K"))

    ax2 = ax1.twinx()
    ax2.plot(hourly["pickup_hour"], hourly["avg_fare"],
             color=COLORS[0], linewidth=2.5, marker="o", markersize=5, label="Avg Fare")
    ax2.set_ylabel("Average Fare (USD)", fontsize=12)

    plt.title("NYC Taxi — Trip Volume & Avg Fare by Hour of Day", fontsize=14, fontweight="bold", pad=15)
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left")
    plt.tight_layout()
    path = OUTPUT_DIR / "1_peak_demand_hours.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    logger.info(f"Saved: {path}")


# ── Chart 2: Revenue by Payment Type ──────────────────────────────────────
def chart_payment_revenue(df: pd.DataFrame):
    payment_map = {1: "Credit Card", 2: "Cash", 3: "No Charge", 4: "Dispute"}
    df["payment_label"] = df["payment_type"].map(payment_map).fillna("Unknown")
    rev = (df.groupby("payment_label")["total_amount"]
             .sum().reset_index()
             .sort_values("total_amount", ascending=True))

    fig, ax = plt.subplots(figsize=(8, 5))
    bars = ax.barh(rev["payment_label"], rev["total_amount"] / 1e6,
                   color=COLORS[:len(rev)], edgecolor="white")
    for bar, val in zip(bars, rev["total_amount"] / 1e6):
        ax.text(bar.get_width() + 0.1, bar.get_y() + bar.get_height()/2,
                f"${val:.1f}M", va="center", fontsize=11, fontweight="bold")
    ax.set_xlabel("Total Revenue (USD Millions)", fontsize=12)
    ax.set_title("Revenue Distribution by Payment Type", fontsize=14, fontweight="bold", pad=15)
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:.0f}M"))
    plt.tight_layout()
    path = OUTPUT_DIR / "2_revenue_by_payment.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    logger.info(f"Saved: {path}")


# ── Chart 3: Weekday vs Weekend ────────────────────────────────────────────
def chart_weekday_weekend(df: pd.DataFrame):
    comparison = (df.groupby("is_weekend")
                    .agg(
                        trips=("fare_amount", "count"),
                        avg_fare=("fare_amount", "mean"),
                        avg_distance=("trip_distance", "mean"),
                        avg_duration=("trip_duration_mins", "mean"),
                    ).reset_index())
    comparison["label"] = comparison["is_weekend"].map({True: "Weekend", False: "Weekday"})

    metrics = ["avg_fare", "avg_distance", "avg_duration"]
    titles  = ["Avg Fare (USD)", "Avg Distance (miles)", "Avg Duration (mins)"]

    fig, axes = plt.subplots(1, 3, figsize=(13, 5))
    for ax, metric, title in zip(axes, metrics, titles):
        bars = ax.bar(comparison["label"], comparison[metric],
                      color=[COLORS[0], COLORS[1]], width=0.5, edgecolor="white")
        for bar, val in zip(bars, comparison[metric]):
            ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.1,
                    f"{val:.2f}", ha="center", fontsize=11, fontweight="bold")
        ax.set_title(title, fontsize=12, fontweight="bold")
        ax.set_ylim(0, comparison[metric].max() * 1.2)

    fig.suptitle("Weekday vs Weekend Trip Patterns", fontsize=14, fontweight="bold", y=1.02)
    plt.tight_layout()
    path = OUTPUT_DIR / "3_weekday_vs_weekend.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    logger.info(f"Saved: {path}")


# ── Chart 4: Fare per Mile by Distance Bucket ──────────────────────────────
def chart_fare_efficiency(df: pd.DataFrame):
    bins   = [0, 1, 3, 5, 10, float("inf")]
    labels = ["<1 mi", "1-3 mi", "3-5 mi", "5-10 mi", "10+ mi"]
    df["distance_bucket"] = pd.cut(df["trip_distance"], bins=bins, labels=labels)

    eff = (df.groupby("distance_bucket", observed=True)
             .agg(avg_fare_per_mile=("fare_per_mile", "mean"),
                  trip_count=("fare_amount", "count"))
             .reset_index())

    fig, ax = plt.subplots(figsize=(9, 5))
    bars = ax.bar(eff["distance_bucket"], eff["avg_fare_per_mile"],
                  color=COLORS[1], alpha=0.85, edgecolor="white")
    for bar, val in zip(bars, eff["avg_fare_per_mile"]):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.05,
                f"${val:.2f}", ha="center", fontsize=11, fontweight="bold", color=COLORS[0])
    ax.set_xlabel("Trip Distance Bucket", fontsize=12)
    ax.set_ylabel("Avg Fare per Mile (USD)", fontsize=12)
    ax.set_title("Fare Efficiency by Trip Distance — Short Trips Are Most Profitable",
                 fontsize=13, fontweight="bold", pad=15)
    plt.tight_layout()
    path = OUTPUT_DIR / "4_fare_efficiency.png"
    plt.savefig(path, dpi=150, bbox_inches="tight")
    plt.close()
    logger.info(f"Saved: {path}")


def generate_all_charts(df: pd.DataFrame):
    logger.info("Generating all charts...")
    chart_peak_hours(df)
    chart_payment_revenue(df)
    chart_weekday_weekend(df)
    chart_fare_efficiency(df)
    logger.info(f"All charts saved to ./{OUTPUT_DIR}/")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="NYC Taxi Dashboard")
    parser.add_argument("--data-path", default="/tmp/nyc_taxi_processed", help="Path to processed Parquet")
    parser.add_argument("--athena",    action="store_true", help="Read from Athena instead of local")
    parser.add_argument("--s3-bucket", default=None)
    parser.add_argument("--region",    default="ap-south-1")
    args = parser.parse_args()

    if args.athena and args.s3_bucket:
        # Read aggregated data from Athena
        query = """
        SELECT pickup_hour, is_weekend, trip_distance, fare_amount,
               tip_amount, total_amount, trip_duration_mins, fare_per_mile, payment_type
        FROM nyc_taxi_analytics.taxi_trips
        WHERE year = 2023 AND month = 1
        LIMIT 500000
        """
        df = run_athena_query(query, "nyc_taxi_analytics",
                              f"s3://{args.s3_bucket}/athena-results/", args.region)
        for col in ["trip_distance","fare_amount","tip_amount","total_amount","trip_duration_mins","fare_per_mile"]:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        df["is_weekend"] = df["is_weekend"] == "true"
        df["pickup_hour"] = pd.to_numeric(df["pickup_hour"], errors="coerce")
    else:
        df = load_local(args.data_path)

    generate_all_charts(df)
