"""Tickstream dashboard: market overview, price and risk, comparisons, live stream and pipeline health.

streamlit run dashboard/app.py
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import plotly.io as pio
import streamlit as st
from plotly.subplots import make_subplots

from data import TARGET, query, table_info
from ops import run_history

REPO = "https://github.com/RuNoBi/tickstream"
DOCS = "https://runobi.github.io/tickstream/"  # dbt docs site (lineage, columns, tests), built in CI
ACCENT, WARN, GOLD, BLUE = "#5fd3bf", "#ef8a78", "#e8c27a", "#8fa8ff"
TEXT, MUTED, FAINT, LINE, CARD = "#e7eaec", "#8b949c", "#5b636b", "#22272c", "#151a1d"

st.set_page_config(page_title="Tickstream — crypto market data", page_icon="📈", layout="wide")

# ── Look and feel ─────────────────────────────────────────────────
st.markdown(f"<style>{(Path(__file__).parent / 'style.css').read_text()}</style>", unsafe_allow_html=True)

pio.templates["tickstream"] = go.layout.Template(
    layout=dict(
        font=dict(family="Inter, sans-serif", color=MUTED, size=12),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        colorway=[ACCENT, GOLD, BLUE, WARN, "#b892f0", "#7fcf8f", "#f0a3c8", "#9aa4ad"],
        xaxis=dict(gridcolor=LINE, linecolor=LINE, zeroline=False, showspikes=True, spikecolor=FAINT,
                   spikethickness=1, spikedash="dot", spikemode="across"),
        yaxis=dict(gridcolor=LINE, linecolor=LINE, zeroline=False, side="right"),
        hoverlabel=dict(bgcolor=CARD, bordercolor=LINE, font=dict(color=TEXT, family="Inter, sans-serif")),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, bgcolor="rgba(0,0,0,0)"),
        margin=dict(l=4, r=4, t=10, b=4),
        hovermode="x unified",
    )
)  # fmt: skip
pio.templates.default = "tickstream"
PLOT = {"displaylogo": False, "modeBarButtonsToRemove": ["select2d", "lasso2d", "autoScale2d"]}


# ── Helpers ───────────────────────────────────────────────────────
def money(v: float, sym: str) -> str:
    if pd.isna(v):
        return "—"
    if abs(v) >= 1e9:
        return f"{sym}{v / 1e9:,.2f}B"
    if abs(v) >= 1e6:
        return f"{sym}{v / 1e6:,.2f}M"
    if abs(v) >= 1000:
        return f"{sym}{v:,.0f}"
    return f"{sym}{v:,.2f}" if abs(v) >= 1 else f"{sym}{v:.4g}"


def pct(v: float, digits: int = 1, sign: bool = True) -> str:
    return "—" if pd.isna(v) else f"{v * 100:{'+' if sign else ''}.{digits}f}%"


def tone(v: float) -> str:
    return "" if pd.isna(v) or v == 0 else ("up" if v > 0 else "down")


def cards(items: list[tuple[str, str, str, str]]) -> None:
    """Render KPI cards: (label, value, sub-line, tone class)."""
    html = "".join(
        f'<div class="ts-card"><div class="k">{k}</div><div class="v {c}">{v}</div><div class="s">{s}</div></div>'
        for k, v, s, c in items
    )
    st.markdown(f'<div class="ts-grid">{html}</div>', unsafe_allow_html=True)


def section(title: str, desc: str = "") -> None:
    d = f'<div class="d">{desc}</div>' if desc else ""
    st.markdown(f'<div class="ts-section"><div class="t">{title}</div>{d}</div>', unsafe_allow_html=True)


def utc(ts) -> pd.Timestamp | None:
    if ts is None or pd.isna(ts):
        return None
    ts = pd.Timestamp(ts)
    return ts.tz_convert("UTC") if ts.tzinfo else ts.tz_localize("UTC")


# Times are shown in Bangkok time. Daily candles still close at 00:00 UTC (Binance's day), which is 07:00 here.
BKK = "Asia/Bangkok"
TZ_LABEL = "UTC+7"


def bkk(ts) -> pd.Timestamp | None:
    t = utc(ts)
    return None if t is None else t.tz_convert(BKK)


WINDOWS = ["1M", "3M", "6M", "1Y", "3Y", "All"]


def window_start(label: str) -> pd.Timestamp:
    days = {"1M": 30, "3M": 90, "6M": 182, "1Y": 365, "3Y": 1095}.get(label)
    return first_day if days is None else max(first_day, as_of - pd.Timedelta(days=days))


# ── Data shared by every tab ──────────────────────────────────────
ov = query("select * from {mart_market_overview} order by avg_quote_volume_30d desc")
stats = query(
    "select count(*) as days, sum(trade_count) as trades, min(day) as first_day, max(day) as last_day "
    "from {fct_candles_daily}"
)
lm = utc(query("select max(minute_start) as last_minute from {fct_trades_minute}").last_minute[0])

as_of = pd.Timestamp(ov.as_of_day.max())
first_day = pd.Timestamp(stats.first_day[0])
fx_rate, fx_day = float(ov.usd_thb.iloc[0]), pd.Timestamp(ov.usd_thb_rate_date.max())
now = pd.Timestamp(datetime.now(UTC))
stream_live = lm is not None and (now - lm) < pd.Timedelta(minutes=10)
lm_local = bkk(lm)
lm_text = "" if lm is None else f"{lm_local:%d %b %H:%M} ({TZ_LABEL})"
batch_fresh = (now.tz_localize(None).normalize() - as_of).days <= 2

# ── Header ────────────────────────────────────────────────────────
batch_chip = (
    f'<span class="ts-chip"><span class="ts-dot {"ok" if batch_fresh else "warn"}"></span>'
    f"Batch <b>as of {as_of:%d %b %Y}</b></span>"
)
engine = "BigQuery" if TARGET == "prod" else "DuckDB (local)"
if stream_live:
    stream_chip = '<span class="ts-chip"><span class="ts-dot ok"></span>Stream <b>live</b></span>'
elif lm is not None:
    stream_chip = f'<span class="ts-chip"><span class="ts-dot"></span>Stream <b>last loaded {lm_text}</b></span>'
else:
    stream_chip = '<span class="ts-chip"><span class="ts-dot"></span>Stream <b>not started</b></span>'
st.markdown(
    f"""<div class="ts-hero">
      <div>
        <div class="ts-eyebrow">Data engineering project · batch + streaming</div>
        <div class="ts-title">Tickstream</div>
        <div class="ts-sub">Six years of minute-level market data for 20 crypto markets (since Jan 2021),
          from Binance through Kafka, a Parquet lake and dbt into {engine}. Rebuilt every day by GitHub Actions.
          <a href="{REPO}" target="_blank">Source on GitHub ↗</a></div>
      </div>
      <div class="ts-chips">
        {batch_chip}
        {stream_chip}
        <span class="ts-chip">Engine <b>{engine}</b></span>
      </div>
    </div>""",
    unsafe_allow_html=True,
)

# Currency applies everywhere: USDT as traded, or baht at the Bank of Thailand's daily rate.
ccy_col, note_col = st.columns([1, 3], vertical_alignment="center")
CCY = ccy_col.segmented_control("Currency", ["USDT", "THB"], default="USDT", key="ccy", label_visibility="collapsed")
CCY = CCY or "USDT"
THB = CCY == "THB"
SYM = "฿" if THB else "$"
FX = fx_rate if THB else 1.0
note_col.markdown(
    f'<div class="ts-note">Baht at the Bank of Thailand USD/THB mid rate <b>{fx_rate:.4f}</b> (published '
    f"{fx_day:%d %b}; weekends and Thai holidays carry the last rate forward). Assumes 1 USDT = 1 USD.</div>"
    if THB
    else '<div class="ts-note">Prices in USDT as traded on Binance. Switch to <b>THB</b> for baht at the '
    "Bank of Thailand daily rate.</div>",
    unsafe_allow_html=True,
)

btc = ov[ov.asset == "BTC"].iloc[0]
ups = int((ov.change_1d > 0).sum())
cards(
    [
        ("Bitcoin", money(btc.last_close * FX, SYM), f"{pct(btc.change_1d)} on the day", ""),
        ("Markets up on the day", f"{ups} / {len(ov)}", "days close 07:00 Bangkok", tone(ups / len(ov) - 0.5)),
        ("History", f"{first_day:%Y} – {as_of:%Y}", f"{int(stats.days[0]):,} daily candles", ""),
        ("Trades covered", f"{stats.trades[0] / 1e9:,.1f} B", "on these 20 markets, from the candles", ""),
        ("USD/THB · BOT", f"{fx_rate:.2f}", f"published {fx_day:%d %b}", ""),
    ]
)

t_markets, t_price, t_compare, t_live, t_pipe = st.tabs(
    ["Markets", "Price & risk", "Compare", "Live stream", "Pipeline"], key="tab", on_change="rerun"
)

# ── Markets ───────────────────────────────────────────────────────
if t_markets.open:
    with t_markets:
        section("Movers", f"Day ending 07:00 Bangkok time ({TZ_LABEL}) · {as_of:%d %b %Y}")
        movers = ov.sort_values("change_1d", ascending=False)

        def mover_list(df: pd.DataFrame, title: str, col: str = "change_1d") -> str:
            rows = "".join(
                f'<div class="ts-row"><span>{r.asset}</span><span style="color:{MUTED}">'
                f'{money(r.last_close * FX, SYM)}</span><span class="{tone(getattr(r, col))}">'
                f"{pct(getattr(r, col))}</span></div>"
                for r in df.itertuples()
            )
            return f'<div class="ts-card"><div class="k">{title}</div>{rows}</div>'

        st.markdown(
            '<div class="ts-movers">'
            + mover_list(movers.head(4), "Top gainers · 1D")
            + mover_list(movers.tail(4).iloc[::-1], "Top losers · 1D")
            + mover_list(ov.nlargest(4, "change_30d"), "Best 30 days", "change_30d")
            + "</div>",
            unsafe_allow_html=True,
        )

        section("All markets", "Sorted by 30-day average trading volume. Click a column header to re-sort.")
        start45 = (as_of - pd.Timedelta(days=45)).date()
        spark = query(f"select symbol, day, close from {{mart_daily_returns}} where day >= '{start45}' order by day")
        trend = spark.groupby("symbol").close.apply(list)
        rets = ["change_1d", "change_7d", "change_30d", "change_365d"]
        table = ov.assign(price=ov.last_close * FX, trend=ov.symbol.map(trend), volume=ov.avg_quote_volume_30d * FX)[
            ["asset", "price", "trend", *rets, "volatility_30d", "current_drawdown", "btc_corr_90d", "volume"]
        ]
        pcts = [*rets, "volatility_30d", "current_drawdown"]
        table[pcts] = table[pcts] * 100
        # Number formats come from column_config (so columns still sort as numbers); the Styler only adds colour.
        styled = table.style.map(
            lambda v: f"color: {ACCENT}" if v > 0 else (f"color: {WARN}" if v < 0 else ""), subset=rets
        )
        st.dataframe(
            styled,
            hide_index=True,
            width="stretch",
            height=35 * (len(table) + 1) + 3,
            column_config={
                "asset": st.column_config.TextColumn("Asset", pinned=True),
                "price": st.column_config.NumberColumn(f"Price ({CCY})", format="localized"),
                "trend": st.column_config.LineChartColumn("Last 45 days", width="small"),
                "change_1d": st.column_config.NumberColumn("1D", format="%+.1f%%"),
                "change_7d": st.column_config.NumberColumn("7D", format="%+.1f%%"),
                "change_30d": st.column_config.NumberColumn("30D", format="%+.1f%%"),
                "change_365d": st.column_config.NumberColumn("1Y", format="%+.1f%%"),
                "volatility_30d": st.column_config.NumberColumn(
                    "Volatility", format="%.0f%%", help="30-day, annualised"
                ),
                "current_drawdown": st.column_config.NumberColumn(
                    "From ATH", format="%.1f%%", help="Below the all-time high close"
                ),
                "btc_corr_90d": st.column_config.NumberColumn(
                    "Corr. BTC", format="%.2f", help="90-day correlation with BTC"
                ),
                "volume": st.column_config.NumberColumn(
                    f"Avg volume ({CCY})", format="compact", help="30-day average daily volume"
                ),
            },
        )

        left, right = st.columns(2, gap="large")
        with left:
            section("Returns heatmap", "Colour is scaled within each column, so 1D and 1Y moves read alike.")
            hm = ov.set_index("asset")[rets]
            z = hm / hm.abs().max().replace(0, 1)
            fig = go.Figure(
                go.Heatmap(
                    z=z.values, x=["1D", "7D", "30D", "1Y"], y=hm.index, customdata=hm.values * 100,
                    text=[[f"{v * 100:+.1f}%" for v in row] for row in hm.values], texttemplate="%{text}",
                    textfont=dict(size=11, color=TEXT), zmid=0, zmin=-1, zmax=1, showscale=False,
                    colorscale=[[0, "#8a3f33"], [0.5, "#1a1f23"], [1, "#2d8a7a"]], xgap=2, ygap=2,
                    hovertemplate="%{y} · %{x}: %{text}<extra></extra>",
                )
            )  # fmt: skip
            fig.update_layout(height=600, hovermode="closest",
                              yaxis=dict(autorange="reversed", side="left", showgrid=False, showspikes=False),
                              xaxis=dict(side="top", showgrid=False, showspikes=False))  # fmt: skip
            st.plotly_chart(fig, width="stretch", config=PLOT)
        with right:
            section("Risk vs return", "1-year return against 30-day volatility; bubble size is trading volume.")
            size = np.sqrt(ov.avg_quote_volume_30d / ov.avg_quote_volume_30d.max()) * 44 + 9
            # Label only the biggest markets and the outliers; the rest cluster, so they're on hover.
            keep = set(ov.nlargest(3, "avg_quote_volume_30d").asset)
            for col in ("change_365d", "volatility_30d"):
                if ov[col].notna().any():  # a short history (the demo) has no 1-year change yet
                    keep |= {ov.loc[ov[col].idxmax(), "asset"], ov.loc[ov[col].idxmin(), "asset"]}
            fig = go.Figure(
                go.Scatter(
                    x=ov.volatility_30d * 100, y=ov.change_365d * 100, mode="markers+text", customdata=ov.asset,
                    text=[a if a in keep else "" for a in ov.asset],
                    textposition="top center", textfont=dict(size=10, color=MUTED),
                    marker=dict(size=size, color=np.where(ov.change_365d >= 0, ACCENT, WARN), opacity=0.55,
                                line=dict(width=1, color=CARD)),
                    hovertemplate="<b>%{customdata}</b><br>Volatility %{x:.0f}%<br>1Y %{y:+.1f}%<extra></extra>",
                )
            )  # fmt: skip
            fig.add_hline(y=0, line=dict(color=FAINT, width=1, dash="dot"))
            fig.update_layout(height=600, hovermode="closest",
                              xaxis=dict(title="Volatility, 30D annualised (%)", showspikes=False),
                              yaxis=dict(title="1Y return (%)", side="left", showspikes=False))  # fmt: skip
            st.plotly_chart(fig, width="stretch", config=PLOT)

# ── Price & risk ──────────────────────────────────────────────────
if t_price.open:
    with t_price:
        c1, c2, c3 = st.columns([1.2, 2, 1.8], vertical_alignment="bottom")
        asset = c1.selectbox("Market", ov.symbol.tolist(), format_func=lambda s: s.removesuffix("USDT"), key="asset")
        win = c2.segmented_control("Window", WINDOWS, default="1Y", key="win") or "1Y"
        overlays = c3.pills(
            "Overlays", ["MA 50", "MA 200", "Volume"], default=["MA 50", "Volume"], selection_mode="multi", key="ovl"
        )
        overlays = overlays or []

        start = window_start(win)
        lookback = (start - pd.Timedelta(days=210)).date()  # warm-up so the moving averages start on time
        d = query(
            "select day, open, high, low, close, quote_volume from {fct_candles_daily} "
            f"where symbol = '{asset}' and day >= '{lookback}' order by day"
        )
        r = query(
            f"select day, drawdown, volatility_30d from {{mart_daily_returns}} "
            f"where symbol = '{asset}' and day >= '{start.date()}' order by day"
        )
        d["day"], r["day"] = pd.to_datetime(d.day), pd.to_datetime(r.day)
        if THB:
            fx = query(f"select day, usd_thb from {{fct_usd_thb_daily}} where day >= '{lookback}'")
            fx["day"] = pd.to_datetime(fx.day)
            d = d.merge(fx, on="day", how="left")
            d["usd_thb"] = d.usd_thb.ffill().bfill()
            cols = ["open", "high", "low", "close", "quote_volume"]
            d[cols] = d[cols].mul(d.usd_thb, axis=0)
        d["ma50"], d["ma200"] = d.close.rolling(50).mean(), d.close.rolling(200).mean()
        d = d[d.day >= start]

        row = ov[ov.symbol == asset].iloc[0]
        win_ret = d.close.iloc[-1] / d.close.iloc[0] - 1 if len(d) > 1 else np.nan
        cards(
            [
                (f"{row.asset} last close", money(row.last_close * FX, SYM), f"{pct(row.change_1d)} on the day",
                 tone(row.change_1d)),
                (f"Return · {win}", pct(win_ret), f"since {start:%d %b %Y}", tone(win_ret)),
                ("Volatility 30D", pct(row.volatility_30d, 0, sign=False), "annualised", ""),
                ("From all-time high", pct(row.current_drawdown, 0), f"ATH {money(row.all_time_high_close * FX, SYM)}",
                 tone(row.current_drawdown)),
                ("Max drawdown", pct(row.max_drawdown, 0), "worst peak to trough", "down"),
                ("Corr. with BTC", "—" if pd.isna(row.btc_corr_90d) else f"{row.btc_corr_90d:.2f}", "90 days", ""),
            ]
        )  # fmt: skip

        show_vol = "Volume" in overlays
        n = 3 if show_vol else 2
        fig = make_subplots(rows=n, cols=1, shared_xaxes=True, vertical_spacing=0.03,
                            row_heights=[0.62, 0.15, 0.23] if show_vol else [0.74, 0.26])  # fmt: skip
        fig.add_trace(
            go.Candlestick(
                x=d.day, open=d.open, high=d.high, low=d.low, close=d.close, name=row.asset,
                increasing=dict(line=dict(color=ACCENT, width=1), fillcolor=ACCENT),
                decreasing=dict(line=dict(color=WARN, width=1), fillcolor=WARN),
            ),
            row=1, col=1,
        )  # fmt: skip
        for label, col, color in (("MA 50", "ma50", GOLD), ("MA 200", "ma200", BLUE)):
            if label in overlays:
                fig.add_trace(
                    go.Scatter(x=d.day, y=d[col], name=label, line=dict(color=color, width=1.3)), row=1, col=1
                )
        if show_vol:
            fig.add_trace(
                go.Bar(x=d.day, y=d.quote_volume, name=f"Volume ({CCY})", showlegend=False,
                       marker=dict(color=np.where(d.close >= d.open, ACCENT, WARN), opacity=0.45)),
                row=2, col=1,
            )  # fmt: skip
        fig.add_trace(
            go.Scatter(x=r.day, y=r.drawdown * 100, name="Drawdown %", fill="tozeroy", showlegend=False,
                       line=dict(color=WARN, width=1), fillcolor="rgba(239,138,120,0.15)"),
            row=n, col=1,
        )  # fmt: skip
        fig.update_layout(height=640, xaxis_rangeslider_visible=False, legend=dict(y=1.01))
        fig.update_yaxes(title_text=CCY, title_font=dict(size=11), row=1, col=1)
        if show_vol:
            fig.update_yaxes(title_text="Volume", title_font=dict(size=11), showgrid=False, row=2, col=1)
        fig.update_yaxes(title_text="Drawdown %", title_font=dict(size=11), row=n, col=1)
        st.plotly_chart(fig, width="stretch", config=PLOT)

        section("Volatility regime", "30-day rolling volatility of daily returns, annualised.")
        vf = go.Figure(go.Scatter(x=r.day, y=r.volatility_30d * 100, name="Volatility %", fill="tozeroy",
                                  line=dict(color=GOLD, width=1.2), fillcolor="rgba(232,194,122,0.12)"))  # fmt: skip
        vf.update_layout(height=220)
        st.plotly_chart(vf, width="stretch", config=PLOT)

# ── Compare ───────────────────────────────────────────────────────
if t_compare.open:
    with t_compare:
        c1, c2 = st.columns([3, 2], vertical_alignment="bottom")
        assets = ov.asset.tolist()
        picks = c1.multiselect(
            "Markets",
            assets,
            default=[a for a in ["BTC", "ETH", "SOL", "BNB"] if a in assets],  # the demo has fewer markets
            max_selections=8,
            key="picks",
        )
        cwin = c2.segmented_control("Window", WINDOWS, default="1Y", key="cwin") or "1Y"
        start = window_start(cwin)
        if picks:
            syms = ", ".join(f"'{a}USDT'" for a in picks)
            p = query(
                f"select symbol, day, close from {{mart_daily_returns}} where symbol in ({syms}) "
                f"and day >= '{start.date()}' order by day"
            )
            p["asset"] = p.symbol.str.removesuffix("USDT")
            p["rebased"] = p.groupby("asset").close.transform(lambda s: s / s.iloc[0] * 100)
            section("Growth of 100", f"Each market rebased to 100 on {start:%d %b %Y}, so currency doesn't matter.")
            fig = go.Figure()
            for a in picks:
                s = p[p.asset == a]
                fig.add_trace(go.Scatter(x=s.day, y=s.rebased, name=a, line=dict(width=1.6),
                                         hovertemplate=f"{a} %{{y:.1f}}<extra></extra>"))  # fmt: skip
            fig.add_hline(y=100, line=dict(color=FAINT, width=1, dash="dot"))
            fig.update_layout(height=440)
            st.plotly_chart(fig, width="stretch", config=PLOT)
            last = p.groupby("asset").rebased.last().reindex(picks)
            cards([(a, pct(v / 100 - 1), f"{cwin} return", tone(v - 100)) for a, v in last.items()])
        else:
            st.info("Pick at least one market to compare.")

        section("How closely each market follows Bitcoin",
                "Correlation of daily log returns · filled dot: last 90 days · ring: last 365 days.")  # fmt: skip
        corr = query(
            "select replace(symbol, 'USDT', '') as asset, corr_90d, corr_365d from {mart_btc_correlation} "
            "order by corr_90d"
        )
        fig = go.Figure()
        for c in corr.itertuples():
            fig.add_shape(type="line", x0=c.corr_365d, x1=c.corr_90d, y0=c.asset, y1=c.asset,
                          line=dict(color="#323a41", width=3), layer="below")  # fmt: skip
        fig.add_trace(
            go.Scatter(
                x=corr.corr_365d,
                y=corr.asset,
                mode="markers",
                name="365 days",
                marker=dict(size=11, color="rgba(0,0,0,0)", line=dict(color=MUTED, width=1.5)),
            )
        )
        fig.add_trace(go.Scatter(x=corr.corr_90d, y=corr.asset, mode="markers", name="90 days",
                                 marker=dict(size=11, color=ACCENT)))  # fmt: skip
        fig.update_layout(height=560, hovermode="y unified", xaxis=dict(range=[0, 1.02], title="Correlation with BTC"),
                          yaxis=dict(side="left", showgrid=False))  # fmt: skip
        st.plotly_chart(fig, width="stretch", config=PLOT)

# ── Live stream ───────────────────────────────────────────────────
if t_live.open:
    with t_live:
        if lm is None:
            st.markdown(
                '<div class="ts-banner"><b>No streamed trades yet.</b> Start the producer and sink with '
                "<code>docker compose --profile stream up -d</code>.</div>",
                unsafe_allow_html=True,
            )
        else:
            since = (lm - pd.Timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
            live = query(
                "select symbol, minute_start, trades, quote_volume, buy_share, median_ingest_lag_ms "
                f"from {{fct_trades_minute}} where minute_start >= '{since}' order by minute_start"
            )
            if not stream_live:
                st.markdown(
                    f'<div class="ts-banner"><b>No new streamed trades since {lm_text}.</b> The stream '
                    "(Binance WebSocket → Kafka → Parquet sink) runs on a local Docker host rather than in the cloud, "
                    "so new trades reach the warehouse only while that machine is on and loading. Showing the last "
                    "loaded session; the daily batch is unaffected.</div>",
                    unsafe_allow_html=True,
                )
            live["minute_start"] = pd.to_datetime(live.minute_start, utc=True).dt.tz_convert(BKK)
            per_min = live.groupby("minute_start").trades.sum()
            lag = live.median_ingest_lag_ms.median()
            cards(
                [
                    ("Trades captured", f"{int(live.trades.sum()):,}",
                     f"since {bkk(live.minute_start.min()):%d %b %H:%M} ({TZ_LABEL})", ""),
                    ("Peak trades / minute", f"{int(per_min.max()):,}", "all 20 markets", ""),
                    ("Median latency", f"{lag:,.0f} ms", "exchange → ingest", "up" if lag < 1000 else ""),
                    ("Last minute", f"{lm_local:%H:%M}", f"{lm_local:%d %b %Y} · {TZ_LABEL}", ""),
                ]
            )  # fmt: skip
            section(
                "Trades per minute",
                f"Every trade from the Binance WebSocket, aggregated per minute in dbt · {TZ_LABEL}.",
            )
            fig = go.Figure(go.Bar(x=per_min.index, y=per_min.values, name="Trades",
                                   marker=dict(color=ACCENT, opacity=0.8)))  # fmt: skip
            fig.update_layout(height=260, bargap=0.1)
            st.plotly_chart(fig, width="stretch", config=PLOT)

            left, right = st.columns(2, gap="large")
            with left:
                section("Where the trades are", "Trades captured per market.")
                by = live.groupby("symbol").trades.sum().sort_values()
                fig = go.Figure(go.Bar(x=by.values, y=by.index.str.removesuffix("USDT"), orientation="h",
                                       marker=dict(color=ACCENT, opacity=0.75),
                                       hovertemplate="%{y}: %{x:,} trades<extra></extra>"))  # fmt: skip
                fig.update_layout(height=520, hovermode="closest", yaxis=dict(side="left", showgrid=False),
                                  xaxis=dict(showspikes=False))  # fmt: skip
                st.plotly_chart(fig, width="stretch", config=PLOT)
            with right:
                section("Buy pressure", "Volume-weighted share of aggressive buys; above 50% means buyers led.")
                w = live.assign(w=live.buy_share * live.quote_volume).groupby("symbol")[["w", "quote_volume"]].sum()
                bs = (w.w / w.quote_volume * 100).sort_values()
                fig = go.Figure(go.Bar(x=bs.values - 50, y=bs.index.str.removesuffix("USDT"), base=50,
                                       orientation="h", customdata=bs.values,
                                       marker=dict(color=np.where(bs.values >= 50, ACCENT, WARN), opacity=0.75),
                                       hovertemplate="%{y}: %{customdata:.1f}% buys<extra></extra>"))  # fmt: skip
                fig.add_vline(x=50, line=dict(color=FAINT, width=1, dash="dot"))
                fig.update_layout(height=520, hovermode="closest", yaxis=dict(side="left", showgrid=False),
                                  xaxis=dict(title="Buy share (%)", showspikes=False))  # fmt: skip
                st.plotly_chart(fig, width="stretch", config=PLOT)

            section(
                "Stream vs exchange",
                "The latest full UTC day the stream covered, checked minute by minute against Binance's own "
                "one-minute candles from the archive. Both count the same trades, so a fully streamed minute "
                "matches exactly; minutes the local host was off show up as gaps.",
            )
            rec = query("select * from {mart_stream_reconciliation}")
            if rec.empty:
                st.markdown(
                    '<div class="ts-note">Appears once the stream has covered a full UTC day and that '
                    "day's archive is published (the next morning).</div>",
                    unsafe_allow_html=True,
                )
            else:
                tot = rec.sum(numeric_only=True)
                streamed = tot.streamed_minutes / tot.archive_minutes
                exact = tot.exact_minutes / max(tot.streamed_minutes, 1)
                captured = tot.stream_trades / max(tot.archive_trades_in_streamed_minutes, 1)
                day = pd.Timestamp(rec.day.iloc[0])
                cards(
                    [
                        ("Day checked", f"{day:%d %b}", "00:00–24:00 UTC", ""),
                        ("Minutes streamed", f"{streamed:.1%}", f"{int(tot.streamed_minutes):,} of "
                         f"{int(tot.archive_minutes):,} market-minutes", "up" if streamed > 0.99 else ""),
                        ("Exact minutes", f"{exact:.1%}", "trade count equals the exchange's", ""),
                        ("Trades captured", f"{captured:.1%}", "within the minutes streamed", ""),
                    ]
                )  # fmt: skip

# ── Pipeline ──────────────────────────────────────────────────────
if t_pipe.open:
    with t_pipe:
        section("How the data gets here", "Two paths into one lake, modelled once in dbt.")
        st.graphviz_chart(
            f"""digraph {{
              rankdir=LR; bgcolor="transparent"; pad=0.2; nodesep=0.35; ranksep=0.5;
              node [shape=box style="rounded,filled" fillcolor="{CARD}" color="{LINE}" fontcolor="{TEXT}"
                    fontname="Inter" fontsize=11 margin="0.18,0.1"];
              edge [color="{FAINT}" arrowsize=0.6 fontname="Inter" fontsize=9 fontcolor="{MUTED}"];
              bin [label="Binance\\npublic archives"]; ws [label="Binance\\nWebSocket"];
              bot [label="Bank of Thailand\\nAPI"]; kafka [label="Kafka"]; lake [label="Parquet lake\\nbronze"];
              wh [label="{engine}\\nraw"]; dbt [label="dbt\\n11 models · 29 tests" color="{ACCENT}"];
              marts [label="Marts"]; app [label="This dashboard" color="{ACCENT}"];
              bin -> lake [label="daily"]; bot -> lake [label="daily"]; ws -> kafka [label="stream"];
              kafka -> lake [label="sink"]; lake -> wh -> dbt -> marts -> app;
            }}"""
        )  # fmt: skip
        st.markdown(
            f'<div class="ts-note">Every model, column and test, with the full lineage graph: '
            f'<a href="{DOCS}" target="_blank">dbt docs ↗</a></div>',
            unsafe_allow_html=True,
        )

        section("Mart freshness", "Read from warehouse metadata, so checking it scans no data.")
        st.dataframe(
            table_info(),
            hide_index=True,
            width="stretch",
            column_config={
                "table": st.column_config.TextColumn("Table"),
                "rows": st.column_config.NumberColumn("Rows", format="localized"),
                "mb": st.column_config.NumberColumn("Size (MB)", format="%.2f"),
                "built": st.column_config.DatetimeColumn("Last built", format="distance"),
            },
        )

        section(
            "Daily batch runs",
            "Every run of the cloud batch (land → load → dbt build → freshness), from GitHub Actions. "
            f"SLA: data ready by 09:00 {TZ_LABEL}.",
        )
        runs = run_history()
        if runs.empty:
            st.markdown('<div class="ts-note">Run history is unavailable right now.</div>', unsafe_allow_html=True)
        else:
            runs = runs[runs.started >= runs.started.max() - pd.Timedelta(days=30)].copy()
            runs["local"] = runs.started.dt.tz_convert(BKK)
            runs["ended"] = runs.local + pd.to_timedelta(runs.minutes, unit="m")
            passed = int((runs.outcome == "success").sum())
            sched = runs[runs.trigger == "schedule"]
            # Per day: met if any successful run finished before 09:00 (11:15 is a fallback run).
            ok = runs[(runs.outcome == "success") & (runs.ended.dt.hour < 9)]
            sla_days = sorted(set(sched.local.dt.date))
            on_time = len(set(ok.local.dt.date) & set(sla_days))
            sla_note = f"days with data ready by 09:00 {TZ_LABEL}" if sla_days else "first scheduled run: 08:15 daily"
            cards(
                [
                    ("Runs, 30 days", f"{len(runs)}", f"{len(sched)} scheduled · {len(runs) - len(sched)} manual", ""),
                    ("Passed", f"{passed}/{len(runs)}", "every step green", "up" if passed == len(runs) else "down"),
                    ("Median run", f"{runs.minutes.median():.1f} min", "start to finish, on a fresh runner", ""),
                    ("SLA met", f"{on_time}/{len(sla_days)}" if sla_days else "—", sla_note, ""),
                ]
            )  # fmt: skip
            fig = go.Figure(
                go.Bar(
                    x=runs.local, y=runs.minutes, customdata=runs[["outcome", "trigger"]],
                    width=[40 * 60 * 1000] * len(runs),  # 40-minute bars: readable with few runs
                    marker=dict(color=np.where(runs.outcome == "success", ACCENT, WARN), opacity=0.8),
                    hovertemplate="%{x|%d %b %H:%M}<br>%{y:.1f} min · %{customdata[0]} (%{customdata[1]})"
                                  "<extra></extra>",
                )
            )  # fmt: skip
            fig.update_layout(height=220, bargap=0.4, hovermode="closest", yaxis=dict(title="minutes"),
                              xaxis=dict(showspikes=False))  # fmt: skip
            st.plotly_chart(fig, width="stretch", config=PLOT)
            st.markdown(
                f'<div class="ts-note"><a href="{REPO}/actions/workflows/daily-batch.yml" target="_blank">'
                "All runs and logs on GitHub Actions ↗</a></div>",
                unsafe_allow_html=True,
            )

        section("Run book")
        cards(
            [
                ("Daily batch", "08:15", f"{TZ_LABEL} · GitHub Actions · klines + BOT FX → dbt", ""),
                ("Data tests", "29", "on every build, plus 2 unit tests and source freshness", ""),
                ("Query guard", "2 GiB", "max bytes billed per dashboard query", ""),
                ("Cache", "10 min", "visitors share query results", ""),
            ]
        )
        st.markdown(
            f'<div class="ts-note">CI <img src="{REPO}/actions/workflows/ci.yml/badge.svg" height="18" '
            f'style="vertical-align:middle"> &nbsp; Daily batch <img src="{REPO}/actions/workflows/daily-batch.yml/'
            'badge.svg" height="18" style="vertical-align:middle"></div>',
            unsafe_allow_html=True,
        )

st.markdown(
    '<div class="ts-foot">Data: Binance public archives and WebSocket API; USD/THB from the Bank of Thailand. '
    "A data engineering project, not investment advice. "
    f'<a href="{REPO}" target="_blank">github.com/RuNoBi/tickstream</a></div>',
    unsafe_allow_html=True,
)
