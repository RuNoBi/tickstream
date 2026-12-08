"""Runtime settings, read from environment / .env."""

from pydantic_settings import BaseSettings, SettingsConfigDict

# 20 liquid USDT pairs, all listed on Binance before 2021 so history is complete.
SYMBOLS: list[str] = [
    "BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT",
    "SOLUSDT", "DOGEUSDT", "DOTUSDT", "LTCUSDT", "LINKUSDT",
    "BCHUSDT", "TRXUSDT", "AVAXUSDT", "ATOMUSDT", "XLMUSDT",
    "ETCUSDT", "FILUSDT", "UNIUSDT", "NEARUSDT", "AAVEUSDT",
]  # fmt: skip


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    storage_root: str = "data"  # local dir or gs://bucket
    gcp_project: str = ""
    bq_dataset_raw: str = "tickstream_raw"
    bot_api_key: str = ""
    kafka_bootstrap: str = "localhost:19092"


settings = Settings()
