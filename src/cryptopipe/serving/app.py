# Owner: E | Task: E3
"""Run: streamlit run src/cryptopipe/serving/app.py. SERVING_MODE=fixtures|live (no implicit fallback)."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from cryptopipe.serving.data import default_fixture_dir, load_fixtures, load_snapshots, read_realtime
from cryptopipe.serving.views import (
    correlation_matrix,
    cutover_example,
    merge_candles,
    merge_daily,
    normalized_closes,
)

st.set_page_config(page_title="Crypto market lab", page_icon="📈", layout="wide")
st.title("Crypto market lab")
mode = os.environ.get("SERVING_MODE", "fixtures")
if mode not in ("fixtures", "live"):
    st.error("SERVING_MODE must be fixtures or live")
    st.stop()
st.caption("UTC · Binance batch history · Binance and Coinbase realtime")
st.write(
    "Explore how a market-data pipeline turns trade events and historical bars into consistent views and analytics."
)
with st.expander("Data flow and demo guide"):
    st.markdown(
        "**Speed:** exchanges → Kafka → Spark streaming → Cassandra → minute candles.\n\n"
        "**Batch:** HDFS bronze → silver → Spark indicators/statistics → gold snapshots → historical analytics.\n\n"
        "Start with data availability and the UTC cutover, then inspect statistics and exchange spread. "
        "Predictions and graph results are downstream analytics. Use Grafana/Spark UI for throughput, "
        "watermarks, state, lag and recovery evidence."
    )
if mode == "fixtures":
    st.warning("DEMO — synthetic fixtures. These are not current market prices or live pipeline evidence.")


@st.cache_data(ttl=30)
def snapshots(selected_mode: str, location: str):
    return load_fixtures(location) if selected_mode == "fixtures" else load_snapshots(location)


@st.cache_data(ttl=15)
def realtime(symbol: str, day: str):
    start = datetime.fromisoformat(day).replace(tzinfo=UTC)
    return read_realtime(symbol, start, datetime.now(UTC))


location = (
    default_fixture_dir()
    if mode == "fixtures"
    else os.environ.get("SERVING_SNAPSHOT_ROOT", "http://hdfs-namenode.storage:9870/webhdfs/v1/lake/_profile/serving")
)
if st.sidebar.button("Refresh data"):
    st.cache_data.clear()
try:
    tables, manifest = snapshots(mode, location)
except Exception as exc:
    st.error(f"Could not read {mode} datasets: {type(exc).__name__}. Check snapshot publication and connectivity.")
    st.stop()

if mode == "live":
    built = pd.to_datetime(manifest["built_at"], utc=True)
    st.caption(f"Batch snapshot published {built.isoformat()}; individual data dates are listed below.")
    if pd.Timestamp.now(tz="UTC") - built > pd.Timedelta(hours=26):
        st.warning("Batch snapshot is older than 26 hours. Historical panels may be stale.")
    if any(x.get("truncated") for x in manifest["tables"].values()):
        st.warning("Some snapshot tables are limited to their newest rows; charts show a bounded sample.")
with st.expander("Dataset availability and freshness"):
    st.dataframe(pd.DataFrame(manifest["tables"]).T, use_container_width=True)
    if mode == "fixtures":
        st.caption(
            "Fixture panels are examples of contracts, not evidence of one live pipeline run. "
            "Statistics/correlations are computed from the hourly fixture series; model and market-graph "
            "outputs are independent producer examples."
        )

indicators = tables["indicators_1h"]
symbols = sorted(indicators["symbol"].unique()) if not indicators.empty else ["BTC-USDT"]
symbol = st.sidebar.selectbox("Symbol", symbols)
exchange = st.sidebar.selectbox("Candle exchange", ["binance", "coinbase"])
live = {"ohlcv_1m": pd.DataFrame(), "alerts": pd.DataFrame(), "top_movers": pd.DataFrame()}
cutover = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
if mode == "live":
    try:
        live = realtime(symbol, cutover.date().isoformat())
        st.caption(f"Realtime read at {datetime.now(UTC).isoformat()} (15-second cache).")
    except Exception as exc:
        st.warning(f"Realtime unavailable ({type(exc).__name__}). Historical batch panels remain available.")
else:
    # Historical fixture dates define the demo cutover, never pretend their timestamps are current.
    sample = tables["indicators_1m"]
    if not sample.empty:
        cutover = pd.to_datetime(sample["ts"], utc=True).max().normalize() + timedelta(days=1)
    for name in ("alerts", "top_movers"):
        live[name] = tables[name]


def selected(name: str) -> pd.DataFrame:
    frame = tables[name]
    return frame[frame["symbol"] == symbol].copy() if not frame.empty and "symbol" in frame else frame


def show(frame: pd.DataFrame, message: str = "Waiting for this dataset's producer.") -> None:
    if frame.empty:
        st.info(message)
    else:
        st.dataframe(frame, use_container_width=True, hide_index=True)


market, stats, spreads, models, graph, alerts = st.tabs(
    [
        "Market & indicators",
        "Statistics",
        "Exchange spread",
        "Predictions & clusters",
        "Market graph",
        "Alerts & movers",
    ]
)
with market:
    history = selected("indicators_1m")
    merged = merge_candles(history, live["ohlcv_1m"], cutover, exchange)
    if merged.empty:
        st.info("No minute candles for the selected exchange and cutover range.")
    else:
        st.plotly_chart(
            go.Figure(
                go.Candlestick(
                    x=merged["ts"],
                    open=merged["open"],
                    high=merged["high"],
                    low=merged["low"],
                    close=merged["close"],
                )
            ).update_layout(
                xaxis_rangeslider_visible=False,
                yaxis_title=f"Price ({'USDT' if exchange == 'binance' else 'USD'})",
            ),
            use_container_width=True,
        )
    overview = normalized_closes(tables.get("close_matrix_1h", pd.DataFrame()))
    if not overview.empty:
        st.subheader("All symbols · hourly close rebased to 100 (gold/close_matrix_1h)")
        st.line_chart(overview.pivot(index="ts", columns="symbol", values="index_100"))
    hourly = selected("indicators_1h")
    if not hourly.empty:
        st.subheader("Hourly indicators · Binance")
        st.line_chart(
            hourly.sort_values("ts").set_index("ts")[["close", "sma_20", "ema_12", "bb_upper_20", "bb_lower_20"]]
        )
        st.plotly_chart(
            px.line(hourly.sort_values("ts"), x="ts", y="rsi_14").update_yaxes(range=[0, 100], title="RSI (14)"),
            use_container_width=True,
        )
        st.caption("Indicators use their stated bar interval; warm-up rows remain null until enough bars exist.")
    st.subheader("Daily view · Binance")
    show(merge_daily(selected("daily_stats"), live["ohlcv_1m"], cutover))
    st.caption("Batch history ends before UTC midnight. Intraday rows are preliminary and replace today's batch view.")
    if mode == "fixtures" and not history.empty:
        with st.expander("Batch/realtime cutover example · synthetic"):
            batch_example, realtime_example, combined = cutover_example(history)
            st.caption(
                "A separate four-record scenario: both inputs include the boundary. "
                "The merged view keeps yesterday from batch and the new day from realtime, without adding them."
            )
            st.write(
                f"Input rows: {len(batch_example)} batch + {len(realtime_example)} realtime "
                f"→ {len(combined)} output rows."
            )
            show(combined[["ts", "layer", "volume", "trades"]])
with stats:
    matrix = correlation_matrix(tables["correlations"])
    if not matrix.empty:
        st.plotly_chart(
            go.Figure(
                go.Heatmap(
                    z=matrix.values,
                    x=matrix.columns,
                    y=matrix.index,
                    zmin=-1,
                    zmax=1,
                    colorscale="RdBu",
                    reversescale=True,
                )
            ),
            use_container_width=True,
        )
        st.caption(
            f"Up to 30 days of hourly returns ending {tables['correlations']['date'].max()}; "
            "actual pairwise coverage is shown in n_obs. Correlation does not establish causation."
        )
        show(tables["correlations"])
    else:
        st.info("Correlation statistics have not been published.")
    for name in ("return_distribution", "autocorrelation", "rolling_beta"):
        st.subheader(name.replace("_", " ").title())
        show(selected(name))
    st.caption(
        "Autocorrelation is pairwise Pearson correlation at exact 1/6/24-hour lags, with gaps omitted. "
        "Beta is the slope of hourly log returns against BTC; BTC's own beta is 1 when variance is positive."
    )
with spreads:
    frame = selected("spread_1m")
    if not frame.empty:
        st.plotly_chart(px.line(frame.sort_values("minute"), x="minute", y="spread_bps"), use_container_width=True)
    show(frame)
    st.caption("Spread uses minute VWAPs; USD/USDT basis is included. It is not an executable arbitrage quote.")
    st.caption(
        "1 basis point = 0.01%. Positive spread means Coinbase's minute VWAP is higher "
        "under the USD≈USDT normalization."
    )
with models:
    st.subheader("Next-hour predictions")
    show(selected("ml_predictions"))
    st.caption(
        "Read ts, target_ts and model_version together. Historical predictions are not current forecasts; "
        "a known label is an observed outcome, not an input feature. Cluster IDs are arbitrary group labels."
    )
    clusters = tables["coin_clusters"]
    if not clusters.empty:
        clusters = clusters[clusters["date"] == clusters["date"].max()]
        st.plotly_chart(
            px.scatter(
                clusters,
                x="mean_log_return",
                y="volatility",
                color=clusters["cluster_id"].astype(str),
                hover_name="symbol",
            ),
            use_container_width=True,
        )
    show(clusters)
with graph:
    st.subheader("Market paths · assets and exchange cycles")
    cycles = tables["arbitrage_cycles"]
    if not cycles.empty:
        legs = set()
        for path in cycles["path"].head(50):
            assets = path.split(">")
            legs.update(zip(assets, assets[1:], strict=False))
        st.graphviz_chart(
            "digraph market { " + " ".join(f"{json.dumps(a)} -> {json.dumps(b)};" for a, b in sorted(legs)) + " }"
        )
        st.caption(
            "This graph combines paths from the displayed sample; edges need not be simultaneous. "
            "Cycle returns use minute VWAPs and assumed fees/FX conversion, not executable bid/ask orders."
        )
    st.subheader("Correlation graph")
    correlations = tables["correlations"]
    if not correlations.empty:
        edges = correlations[(correlations["date"] == correlations["date"].max()) & (correlations["corr"] > 0.8)]
        if edges.empty:
            st.info("No pair exceeds correlation 0.8 in this sample; the threshold graph has no edges.")
        else:
            lines = [f'"{r.symbol_a}" -- "{r.symbol_b}" [label="{r.corr:.2f}"];' for r in edges.itertuples()]
            st.graphviz_chart("graph correlations { " + " ".join(lines) + " }")
    for name in ("graph_pagerank", "graph_components", "arbitrage_cycles"):
        st.subheader(name.replace("_", " ").title())
        show(tables[name])
    st.caption(
        "PageRank describes graph connectivity, not expected return or asset quality. "
        "Correlation components depend on the chosen 0.8 threshold."
    )
with alerts:
    st.subheader("Alerts feed")
    feed = live["alerts"]
    show(
        feed.sort_values("event_ts", ascending=False) if not feed.empty else feed,
        "No alert records. Stateful detections require C's alerts producer.",
    )
    st.subheader("Top movers")
    show(live["top_movers"], "No leaderboard yet. Waiting for C's complete-mode producer.")
