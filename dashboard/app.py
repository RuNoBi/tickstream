"""Tickstream dashboard: market overview, price history, risk and live stream health.

streamlit run dashboard/app.py
"""

from __future__ import annotations

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import TARGET, query

ACCENT, WARN, MUTED, LINE = "#62d2c0", "#e8907f", "#969ea6", "#2d3238"

st.set_page_config(page_title="Tickstream — crypto market data", page_icon="📈", layout="wide")
st.markdown(
    """<style>
    .block-container {padding-top: 2.2rem; max-width: 1400px}
    [data-testid="stMetricValue"] {font-weight: 300}
    </style>""",
    unsafe_allow_html=True,
)


def price(v: float) -> str:
    return f"{v:,.2f}" if v >= 1 else f"{v:.4g}"


def layout(fig: go.Figure, height: int = 380) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=8, r=8, t=8, b=8),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color=MUTED),
        xaxis=dict(gridcolor=LINE, showspikes=True),
        yaxis=dict(gridcolor=LINE),
        hovermode="x unified",
        showlegend=False,
    )
    return fig


st.title("Tickstream")
st.caption(
    "Batch + streaming data platform for 20 crypto markets · Binance → Kafka → lake → "
    f"warehouse → dbt · reading **{'BigQuery' if TARGET == 'prod' else 'DuckDB (local)'}** · "
    "[source on GitHub](https://github.com/RuNoBi/tickstream)"
)

ov = query("select * from {mart_market_overview} order by avg_quote_volume_30d desc")

# Prices in USDT, or in baht at the Bank of Thailand's daily USD/THB rate.
CCY = st.radio("Show prices in", ["USDT", "THB"], horizontal=True, label_visibility="collapsed")
THB = CCY == "THB"
if THB:
    fx_day = ov.usd_thb_rate_date.max()
    st.caption(
        f"Converted at the Bank of Thailand USD/THB rate of **{ov.usd_thb.iloc[0]:.4f}** "
        f"(published {fx_day:%d %b %Y}; weekends and Thai holidays use the last published rate). "
        "Assumes 1 USDT = 1 USD."
    )
stats = query(
    "select count(*) as days, sum(trade_count) as trades, min(day) as first_day, max(day) as last_day "
    "from {fct_candles_daily}"
)

c1, c2, c3, c4 = st.columns(4)
c1.metric("Markets", len(ov))
c2.metric("History", f"{stats.first_day[0]:%Y} – {stats.last_day[0]:%Y}", help="One-minute candles since Jan 2021")
c3.metric("Exchange trades covered", f"{stats.trades[0] / 1e9:,.1f} B")
c4.metric("Data as of", f"{ov.as_of_day.max():%d %b}", help="Last complete UTC day; refreshed daily at 01:15 UTC")

# ── Overview table ────────────────────────────────────────────────
st.subheader("Market overview")
table = ov[
    ["asset", "last_close_thb" if THB else "last_close", "change_1d", "change_7d", "change_30d", "change_365d",
     "volatility_30d", "current_drawdown", "max_drawdown", "btc_corr_90d", "avg_quote_volume_30d"]
].copy()  # fmt: skip
pct = ["change_1d", "change_7d", "change_30d", "change_365d", "volatility_30d", "current_drawdown", "max_drawdown"]
table[pct] = table[pct] * 100
table = table.rename(columns={"last_close_thb": "last_close"})
st.dataframe(
    table,
    hide_index=True,
    width="stretch",
    column_config={
        "asset": "Asset",
        "last_close": st.column_config.NumberColumn(f"Price ({CCY})", format="%.4g"),
        "change_1d": st.column_config.NumberColumn("1D %", format="%.1f"),
        "change_7d": st.column_config.NumberColumn("7D %", format="%.1f"),
        "change_30d": st.column_config.NumberColumn("30D %", format="%.1f"),
        "change_365d": st.column_config.NumberColumn("1Y %", format="%.1f"),
        "volatility_30d": st.column_config.NumberColumn("Vol 30D (ann.) %", format="%.0f"),
        "current_drawdown": st.column_config.NumberColumn("From ATH %", format="%.0f"),
        "max_drawdown": st.column_config.NumberColumn("Max drawdown %", format="%.0f"),
        "btc_corr_90d": st.column_config.NumberColumn("Corr. w/ BTC (90D)", format="%.2f"),
        "avg_quote_volume_30d": st.column_config.NumberColumn("Avg daily volume (USDT)", format="%.3e"),
    },
)

# ── One market in detail ─────────────────────────────────────────
st.subheader("Price and risk")
left, right = st.columns([1, 3])
asset = left.selectbox("Market", ov.symbol.tolist(), index=0)
years = left.select_slider("Window", options=["3M", "1Y", "3Y", "All"], value="1Y")
since = {"3M": 90, "1Y": 365, "3Y": 1095, "All": 100000}[years]

# Cut-off computed here so the SQL stays portable (DuckDB and BigQuery date math differ).
cutoff = (pd.Timestamp(ov.as_of_day.max()) - pd.Timedelta(days=since)).date() if since < 100000 else "2000-01-01"
d = query(f"select * from {{fct_candles_daily}} where symbol = '{asset}' and day >= '{cutoff}' order by day")
if THB:
    fx = query(f"select day, usd_thb from {{fct_usd_thb_daily}} where day >= '{cutoff}'")
    d = d.merge(fx, on="day", how="left")
    d[["open", "high", "low", "close"]] = d[["open", "high", "low", "close"]].mul(d.usd_thb, axis=0)
r = query(
    f"select day, drawdown, volatility_30d from {{mart_daily_returns}} "
    f"where symbol = '{asset}' and day >= '{cutoff}' order by day"
)
row = ov[ov.symbol == asset].iloc[0]
left.metric(
    f"Last close ({CCY})", price(row.last_close_thb if THB else row.last_close), f"{row.change_1d * 100:+.1f}% 1D"
)
left.metric("30D volatility (ann.)", f"{row.volatility_30d * 100:.0f}%")
left.metric("Below all-time high", f"{row.current_drawdown * 100:.0f}%")

fig = go.Figure(
    go.Candlestick(
        x=d.day, open=d.open, high=d.high, low=d.low, close=d.close,
        increasing_line_color=ACCENT, decreasing_line_color=WARN, name=asset,
    )
)  # fmt: skip
fig.update_layout(xaxis_rangeslider_visible=False)
right.plotly_chart(layout(fig, 360), width="stretch")

dd = go.Figure(
    go.Scatter(x=r.day, y=r.drawdown * 100, fill="tozeroy", line=dict(color=WARN, width=1), name="Drawdown %")
)
right.caption("Drawdown from running all-time high (%)")
right.plotly_chart(layout(dd, 180), width="stretch")

# ── Correlation ───────────────────────────────────────────────────
st.subheader("How closely each market follows Bitcoin")
corr = query(
    "select replace(symbol, 'USDT', '') as asset, corr_90d, corr_365d from {mart_btc_correlation} order by corr_90d"
)
cf = go.Figure()
cf.add_bar(y=corr.asset, x=corr.corr_365d, orientation="h", marker_color=LINE, name="365D")
cf.add_bar(y=corr.asset, x=corr.corr_90d, orientation="h", marker_color=ACCENT, name="90D")
cf.update_layout(barmode="overlay", showlegend=True, legend=dict(orientation="h", y=1.08))
st.plotly_chart(layout(cf, 520).update_layout(showlegend=True, hovermode="y unified"), width="stretch")
st.caption("Pearson correlation of daily log returns. Grey: last 365 days · Teal: last 90 days.")

# ── Live stream health ────────────────────────────────────────────
st.subheader("Live stream")
live = query(
    "select minute_start, sum(trades) as trades, sum(quote_volume) as quote_volume, "
    "median(median_ingest_lag_ms) as lag_ms from {fct_trades_minute} "
    "group by 1 order by 1"
    if TARGET != "prod"
    else "select minute_start, sum(trades) as trades, sum(quote_volume) as quote_volume, "
    "approx_quantiles(median_ingest_lag_ms, 2)[offset(1)] as lag_ms from {fct_trades_minute} group by 1 order by 1"
)
if live.empty:
    st.info("No streamed trades yet — start the producer and sink (`docker compose --profile stream up -d`).")
else:
    a, b, c = st.columns(3)
    a.metric("Trades streamed", f"{int(live.trades.sum()):,}")
    b.metric("Median exchange → lake latency", f"{live.lag_ms.median():,.0f} ms")
    c.metric("Last minute captured", f"{live.minute_start.max():%d %b %H:%M} UTC")
    lf = go.Figure(go.Bar(x=live.minute_start, y=live.trades, marker_color=ACCENT))
    st.plotly_chart(layout(lf, 200), width="stretch")

st.caption(
    "Data: Binance public archives and WebSocket API. Built for data engineering practice — not investment advice."
)
