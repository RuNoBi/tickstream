from market_pulse.stream.consumer import to_table
from market_pulse.stream.producer import normalise

MSG = {
    "stream": "btcusdt@trade",
    "data": {"e": "trade", "E": 1765000000123, "s": "BTCUSDT", "t": 42, "p": "97000.10", "q": "0.005",
             "T": 1765000000120, "m": True, "M": True},
}  # fmt: skip


def test_normalise_types():
    r = normalise(MSG)
    assert r["symbol"] == "BTCUSDT" and r["trade_id"] == 42
    assert r["price"] == 97000.10 and r["qty"] == 0.005
    assert r["is_buyer_maker"] is True


def test_to_table_schema():
    r = normalise(MSG) | {"kafka_partition": 3, "kafka_offset": 99}
    t = to_table([r])
    assert t.num_rows == 1
    assert str(t.schema.field("trade_time").type) == "timestamp[ms, tz=UTC]"
