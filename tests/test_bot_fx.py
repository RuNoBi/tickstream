from datetime import UTC, date, datetime

import httpx
import respx

from tickstream.batch import bot_fx

# Shape copied from the BOT API docs (DAILY_AVG_EXG_RATE, v2).
SAMPLE = {
    "result": {
        "api": "Daily Weighted-average Interbank Exchange Rate - THB / USD",
        "timestamp": "2017-07-21 19:50:04",
        "data": {
            "data_header": {"report_source_of_data": [], "report_remark": []},
            "data_detail": [
                {
                    "period": "2002-01-15",
                    "currency_id": "USD",
                    "currency_name_eng": "USA : DOLLAR (USD) ",
                    "buying_sight": "43.7425000",
                    "buying_transfer": "43.8400000",
                    "selling": "44.0346000",
                    "mid_rate": "43.8886000",
                },
                {
                    "period": "2002-01-14",
                    "currency_id": "USD",
                    "buying_sight": "43.7344000",
                    "buying_transfer": "43.8318000",
                    "selling": "44.0313000",
                    "mid_rate": "43.8829000",
                },
                {"period": "", "currency_id": "USD", "mid_rate": ""},
            ],
        },
    }
}


def test_parse_types_and_order():
    t = bot_fx.parse(SAMPLE, ingested_at=datetime(2026, 12, 8, tzinfo=UTC))
    assert t.num_rows == 2  # empty placeholder row dropped
    assert t.column("period").to_pylist() == [date(2002, 1, 14), date(2002, 1, 15)]
    assert t.column("mid_rate").to_pylist() == [43.8829, 43.8886]
    assert t.column("currency").to_pylist() == ["USD", "USD"]


@respx.mock
def test_fetch_sends_key_and_period(monkeypatch):
    monkeypatch.setattr(bot_fx.settings, "bot_api_key", "test-key")
    route = respx.get(bot_fx.URL).mock(return_value=httpx.Response(200, json=SAMPLE))
    with httpx.Client() as c:
        t = bot_fx.fetch(c, date(2002, 1, 1), date(2002, 1, 31))
    req = route.calls.last.request
    assert req.headers["Authorization"] == "test-key"
    assert req.url.params["start_period"] == "2002-01-01" and req.url.params["currency"] == "USD"
    assert t.num_rows == 2


def test_month_windows_stay_within_31_days():
    w = bot_fx.month_windows(date(2020, 12, 1), date(2021, 3, 15))
    assert w[0] == (date(2020, 12, 1), date(2020, 12, 31))
    assert w[2] == (date(2021, 2, 1), date(2021, 2, 28))
    assert w[-1] == (date(2021, 3, 1), date(2021, 3, 15))
    assert all((hi - lo).days < 31 for lo, hi in w)
