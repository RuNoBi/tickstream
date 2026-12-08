from tickstream.batch.status import summarise_run


def test_summarise_run_counts_models_and_tests():
    rr = {
        "elapsed_time": 36.42,
        "results": [
            {"unique_id": "model.tickstream.stg_klines", "status": "success"},
            {"unique_id": "model.tickstream.fct_candles_daily", "status": "error"},
            {"unique_id": "test.tickstream.not_null_x", "status": "pass"},
            {"unique_id": "test.tickstream.unique_y", "status": "fail"},
            {"unique_id": "test.tickstream.gap_z", "status": "pass"},
            {"unique_id": "source.tickstream.raw.klines", "status": "pass"},
        ],
    }
    assert summarise_run(rr) == {
        "models": 2,
        "models_ok": 1,
        "tests": 3,
        "tests_passed": 2,
        "build_seconds": 36.4,
    }


def test_summarise_run_handles_empty():
    assert summarise_run({})["tests"] == 0
