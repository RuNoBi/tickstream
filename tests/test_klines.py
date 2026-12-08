from datetime import date

import polars as pl

from tickstream.batch.backfill_klines import months, recent_days
from tickstream.batch.klines import parse_kline_csv

ROW_MS = b"1704067200000,42283.58,42298.62,42261.02,42298.61,35.92724,1704067259999,1519297.39,1327,19.72,834208.6,0\n"
ROW_US = b"1735689600000000,93576.0,93610.93,93537.5,93610.93,8.21827,1735689659999999,768978.7,1347,5.4,505340.2,0\n"


def test_parses_millisecond_file():
    t = pl.from_arrow(parse_kline_csv(ROW_MS, "BTCUSDT", "f.zip"))
    assert t["open_time"][0].isoformat() == "2024-01-01T00:00:00+00:00"
    assert t["close"][0] == 42298.61
    assert t["symbol"][0] == "BTCUSDT"


def test_normalises_microsecond_timestamps_2025():
    t = pl.from_arrow(parse_kline_csv(ROW_US, "BTCUSDT", "f.zip"))
    assert t["open_time"][0].isoformat() == "2025-01-01T00:00:00+00:00"


def test_skips_header_when_present():
    header = b"open_time,open,high,low,close,volume,close_time,quote_volume,count,tbv,tbqv,ignore\n"
    t = parse_kline_csv(header + ROW_MS, "BTCUSDT", "f.zip")
    assert t.num_rows == 1


def test_month_range_crosses_year():
    assert months("2024-11", "2025-02") == ["2024-11", "2024-12", "2025-01", "2025-02"]


def test_recent_days_excludes_today():
    assert recent_days(2, date(2026, 12, 8)) == ["2026-12-06", "2026-12-07"]


def test_recent_days_whole_months():
    from datetime import date

    from tickstream.batch.backfill_klines import recent_days

    assert recent_days(3, today=date(2026, 12, 8)) == ["2026-12-05", "2026-12-06", "2026-12-07"]
    days = recent_days(3, today=date(2026, 12, 8), whole_months=True)
    assert days[0] == "2026-12-01" and days[-1] == "2026-12-07"
    # Early in a month the previous month is pulled in whole.
    days = recent_days(3, today=date(2026, 12, 2), whole_months=True)
    assert days[0] == "2026-11-01" and days[-1] == "2026-12-01" and len(days) == 31
