"""Parse Binance public-data kline CSVs into a typed Arrow table.

Quirks handled:
  * files have no header (a few older ones do) — detected and skipped
  * spot timestamps switched from milliseconds to microseconds on 2025-01-01
"""

from __future__ import annotations

import io

import polars as pl
import pyarrow as pa

KLINE_COLUMNS = [
    "open_time", "open", "high", "low", "close", "volume", "close_time",
    "quote_volume", "trades", "taker_buy_base_volume", "taker_buy_quote_volume", "ignore",
]  # fmt: skip

SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("open_time", pa.timestamp("ms", tz="UTC")),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.float64()),
        ("close_time", pa.timestamp("ms", tz="UTC")),
        ("quote_volume", pa.float64()),
        ("trades", pa.int64()),
        ("taker_buy_base_volume", pa.float64()),
        ("taker_buy_quote_volume", pa.float64()),
        ("source_file", pa.string()),
    ]
)


INT_COLUMNS = ("open_time", "close_time", "trades")


def _to_ms(col: str) -> pl.Expr:
    # Microsecond epochs are > 1e14 (year 5138 in ms); normalise to ms.
    c = pl.col(col).cast(pl.Int64)
    return pl.when(c > 10**14).then(c // 1000).otherwise(c).cast(pl.Datetime("ms", "UTC")).alias(col)


def parse_kline_csv(raw: bytes, symbol: str, source_file: str) -> pa.Table:
    has_header = raw[:9] == b"open_time"
    df = pl.read_csv(
        io.BytesIO(raw),
        has_header=has_header,
        new_columns=KLINE_COLUMNS,
        schema_overrides={c: pl.Float64 for c in KLINE_COLUMNS if c not in INT_COLUMNS},
    )
    df = df.with_columns(
        _to_ms("open_time"),
        _to_ms("close_time"),
        pl.col("trades").cast(pl.Int64),
        pl.lit(symbol).alias("symbol"),
        pl.lit(source_file).alias("source_file"),
    ).drop("ignore")
    return df.select(SCHEMA.names).to_arrow().cast(SCHEMA)
