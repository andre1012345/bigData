import os
import time
from datetime import datetime, timedelta, timezone

import altair as alt
import pandas as pd
import streamlit as st
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc, lit, max as smax, round as sround, when


def _in_docker() -> bool:
    return os.path.exists("/.dockerenv")


def _default_hdfs_risk_path() -> str:
    if _in_docker():
        return "hdfs://namenode:8020/volcano/risk"
    return "hdfs://localhost:8020/volcano/risk"


# -----------------------------
# CONFIG
# -----------------------------
HDFS_RISK = os.getenv("HDFS_RISK", _default_hdfs_risk_path())
ALERT_THRESHOLD = float(os.getenv("ALERT_THRESHOLD", "0.70"))
WATCH_THRESHOLD = float(os.getenv("WATCH_THRESHOLD", str(ALERT_THRESHOLD * 0.7)))
WATCH_THRESHOLD = min(WATCH_THRESHOLD, ALERT_THRESHOLD)

SPARK_TIMEZONE = os.getenv("SPARK_TIMEZONE", "UTC")
LOOKBACK_MINUTES = int(os.getenv("LOOKBACK_MINUTES", "30"))

AUTO_REFRESH_DEFAULT = os.getenv("AUTO_REFRESH", "true").strip().lower() in {"1", "true", "yes", "y", "on"}
AUTO_REFRESH_SECONDS_DEFAULT = int(os.getenv("AUTO_REFRESH_SECONDS", "10"))

STATUS_NORMAL = "NORMAL"
STATUS_ELEVATED = "ELEVATED"
STATUS_CRITICAL = "CRITICAL"
STATUS_COLORS = {
    STATUS_NORMAL: "#00cc44",
    STATUS_ELEVATED: "#ff9900",
    STATUS_CRITICAL: "#ff3333",
}

st.set_page_config(page_title="Volcano Monitoring Dashboard", layout="wide")
st.title("Volcano Monitoring Dashboard")

with st.sidebar:
    st.header("Controls")
    auto_refresh = st.checkbox("Auto refresh", value=AUTO_REFRESH_DEFAULT)
    refresh_seconds = st.number_input(
        "Refresh interval (seconds)",
        min_value=2,
        max_value=60,
        value=max(2, min(60, AUTO_REFRESH_SECONDS_DEFAULT)),
        step=1,
    )
    if st.button("Refresh now"):
        st.rerun()


def schedule_autorefresh() -> None:
    if not auto_refresh:
        return
    st.caption(f"Auto-refresh enabled (every {int(refresh_seconds)}s).")
    time.sleep(int(refresh_seconds))
    st.rerun()


st.markdown(
    f"<div style='font-size: 28px; font-weight: 800; letter-spacing: 0.5px;'>"
    f"<span style='color: {STATUS_COLORS[STATUS_NORMAL]};'>NORMAL</span>"
    f" / "
    f"<span style='color: {STATUS_COLORS[STATUS_ELEVATED]};'>ELEVATED</span>"
    f" / "
    f"<span style='color: {STATUS_COLORS[STATUS_CRITICAL]};'>CRITICAL</span>"
    f"</div>",
    unsafe_allow_html=True,
)


@st.cache_resource
def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("VolcanoDashboard")
        .config("spark.sql.session.timeZone", SPARK_TIMEZONE)
        .config("spark.sql.files.ignoreCorruptFiles", "true")
        .config("spark.sql.files.ignoreMissingFiles", "true")
        .getOrCreate()
    )


with st.spinner("Starting Spark session..."):
    spark = get_spark()
spark.sparkContext.setLogLevel("WARN")


def hdfs_path_exists(path: str) -> bool:
    try:
        jvm = spark.sparkContext._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        jpath = jvm.org.apache.hadoop.fs.Path(path)
        fs = jpath.getFileSystem(conf)
        return bool(fs.exists(jpath))
    except Exception:
        return False


def load_risk_df():
    df = spark.read.parquet(HDFS_RISK)
    return (
        df.select(
            col("window.start").cast("timestamp").alias("window_start"),
            col("window.end").cast("timestamp").alias("window_end"),
            col("volcano_id"),
            col("avg_tremor"),
            col("avg_so2"),
            col("avg_temp"),
            col("risk_score"),
        )
        .filter(
            col("volcano_id").isNotNull()
            & col("window_start").isNotNull()
            & col("window_end").isNotNull()
        )
    )


try:
    if not hdfs_path_exists(HDFS_RISK):
        st.warning(f"No risk data found yet at `{HDFS_RISK}`.")
        st.code(
            "docker exec -it spark-master /spark/bin/spark-submit \\\n"
            "  --master spark://spark-master:7077 \\\n"
            "  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \\\n"
            "  /volcano_project/spark/volcano_streaming.py",
            language="bash",
        )
        schedule_autorefresh()
        st.stop()

    with st.spinner("Loading risk data from HDFS..."):
        risk = load_risk_df()
except Exception as exc:
    st.error(f"Failed to read data from `{HDFS_RISK}`: {exc}")
    schedule_autorefresh()
    st.stop()

with st.spinner("Computing latest window..."):
    latest_end = risk.agg(smax("window_end").alias("latest_end")).first()["latest_end"]
if latest_end is None:
    st.warning("No parquet data found yet. Start the streaming job and wait 1–3 minutes.")
    schedule_autorefresh()
    st.stop()

latest_end_naive = latest_end.replace(tzinfo=None) if hasattr(latest_end, "tzinfo") else latest_end
now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
lag = now_utc - latest_end_naive
if lag.total_seconds() < 0:
    lag = timedelta(0)

cutoff = latest_end_naive - timedelta(minutes=LOOKBACK_MINUTES)

st.caption(
    f"Data source: `{HDFS_RISK}` · Spark timezone: `{SPARK_TIMEZONE}` · "
    f"Lookback: last {LOOKBACK_MINUTES} min · "
    f"Thresholds: {STATUS_ELEVATED} ≥ {WATCH_THRESHOLD:.2f}, {STATUS_CRITICAL} ≥ {ALERT_THRESHOLD:.2f}"
)

if lag.total_seconds() > 5 * 60:
    st.warning(
        f"Latest data is {int(lag.total_seconds() // 60)} minutes old "
        f"(latest window end: {latest_end}). The streaming job may be stopped or catching up."
    )

recent = risk.filter(col("window_end") >= lit(cutoff))

latest = risk.filter(col("window_end") == lit(latest_end)).withColumn(
    "status",
    when(col("risk_score") >= lit(ALERT_THRESHOLD), lit(STATUS_CRITICAL))
    .when(col("risk_score") >= lit(WATCH_THRESHOLD), lit(STATUS_ELEVATED))
    .otherwise(lit(STATUS_NORMAL)),
)

latest_view = (
    latest.select(
        col("volcano_id"),
        sround(col("risk_score"), 3).alias("risk_score"),
        col("status"),
        sround(col("avg_tremor"), 2).alias("avg_tremor"),
        sround(col("avg_so2"), 2).alias("avg_so2"),
        sround(col("avg_temp"), 1).alias("avg_temp"),
    )
    .orderBy(desc("risk_score"), col("volcano_id"))
)

latest_pdf = latest_view.toPandas()
if latest_pdf.empty:
    st.warning("Parquet is readable, but no rows match the latest window. Wait for the next micro-batch.")
    schedule_autorefresh()
    st.stop()

tab_monitoring, tab_trend = st.tabs(["Real-time monitoring", "Trend"])

with tab_monitoring:
    st.subheader("Real-time monitoring (latest window)")
    lag_seconds = int(lag.total_seconds())
    st.caption(
        f"Latest window end ({SPARK_TIMEZONE}): {latest_end_naive.strftime('%Y-%m-%d %H:%M:%S')} · "
        f"Data lag: {lag_seconds // 60}m {lag_seconds % 60}s"
    )

    def _style_status(value: str) -> str:
        color = STATUS_COLORS.get(value, "#ffffff")
        return f"color: {color}; font-weight: 700;"

    styled_latest = latest_pdf.style.map(_style_status, subset=["status"])
    st.dataframe(styled_latest, width="stretch", hide_index=True, height=420)

with tab_trend:
    st.subheader(f"Trend (last {LOOKBACK_MINUTES} min)")
    trend_pdf = (
        recent.select(
            col("window_end").cast("string").alias("time"),
            col("volcano_id"),
            sround(col("risk_score"), 3).alias("risk_score"),
        )
        .orderBy("time")
        .toPandas()
    )

    if trend_pdf.empty:
        st.info("No data in the current lookback window.")
    else:
        trend_pdf["time"] = pd.to_datetime(trend_pdf["time"], errors="coerce")
        trend_pdf["risk_score"] = pd.to_numeric(trend_pdf["risk_score"], errors="coerce")
        trend_pdf = trend_pdf.dropna(subset=["time", "volcano_id", "risk_score"]).sort_values("time")

        chart = (
            alt.Chart(trend_pdf)
            .mark_line()
            .encode(
                x=alt.X(
                    "time:T",
                    title=f"Time ({SPARK_TIMEZONE})",
                    axis=alt.Axis(format="%H:%M:%S"),
                ),
                y=alt.Y(
                    "risk_score:Q",
                    title="Risk score",
                    scale=alt.Scale(domain=[0, 1]),
                ),
                color=alt.Color("volcano_id:N", title="Volcano"),
                tooltip=[
                    alt.Tooltip("volcano_id:N", title="Volcano"),
                    alt.Tooltip("time:T", title="Time", format="%Y-%m-%d %H:%M:%S"),
                    alt.Tooltip("risk_score:Q", title="Risk", format=".3f"),
                ],
            )
            .properties(height=420)
        )
        st.altair_chart(chart, use_container_width=True)

if st.button("Refresh"):
    st.rerun()

st.caption(f"Dashboard render: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC")
schedule_autorefresh()
