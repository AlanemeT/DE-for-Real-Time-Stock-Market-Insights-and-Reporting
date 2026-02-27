# producer/app/alphavantage.py

import os
from dataclasses import dataclass
from typing import Dict, Any, Tuple, Optional

import requests


@dataclass(frozen=True)
class AlphaVantageConfig:
    provider: str  # "rapidapi" or "native"

    # RapidAPI
    rapidapi_key: Optional[str] = None
    rapidapi_host: str = "alpha-vantage.p.rapidapi.com"
    rapidapi_base_url: str = "https://alpha-vantage.p.rapidapi.com/query"

    # Native AlphaVantage
    alphavantage_api_key: Optional[str] = None
    native_base_url: str = "https://www.alphavantage.co/query"

    # Common
    interval: str = "5min"
    output_size: str = "compact"
    timeout_seconds: int = 20


class AlphaVantageClient:
    def __init__(self, cfg: AlphaVantageConfig):
        provider = cfg.provider.lower().strip()
        if provider not in ("rapidapi", "native"):
            raise ValueError("provider must be 'rapidapi' or 'native'")

        if provider == "rapidapi" and not cfg.rapidapi_key:
            raise ValueError("RAPIDAPI_KEY is required when AV_PROVIDER=rapidapi")

        if provider == "native" and not cfg.alphavantage_api_key:
            raise ValueError("ALPHAVANTAGE_API_KEY is required when AV_PROVIDER=native")

        self.cfg = cfg

    def fetch_intraday(self, symbol: str) -> Dict[str, Any]:
        params = {
            "function": "TIME_SERIES_INTRADAY",
            "symbol": symbol,
            "interval": self.cfg.interval,
            "datatype": "json",
            "output_size": self.cfg.output_size,
        }

        if self.cfg.provider == "native":
            # ✅ Native AlphaVantage uses apikey param
            params["apikey"] = self.cfg.alphavantage_api_key
            headers = {}
            url = self.cfg.native_base_url

        else:
            # ✅ RapidAPI uses headers; DO NOT pass apikey here
            headers = {
                "x-rapidapi-key": self.cfg.rapidapi_key,
                "x-rapidapi-host": self.cfg.rapidapi_host,
            }
            url = self.cfg.rapidapi_base_url

        r = requests.get(url, headers=headers, params=params, timeout=self.cfg.timeout_seconds)

        # Useful error detail for debugging
        if r.status_code in (401, 403, 429):
            raise RuntimeError(f"{r.status_code} Error: {r.text[:300]}")

        r.raise_for_status()
        return r.json()

    @staticmethod
    def _extract_latest_bar(data: Dict[str, Any], interval: str) -> Tuple[str, Dict[str, Any]]:
        series_key = f"Time Series ({interval})"
        series = data.get(series_key)

        if not series or not isinstance(series, dict):
            note = data.get("Note") or data.get("Information") or data.get("Error Message")
            raise ValueError(f"Missing '{series_key}' in response. Detail: {note or data}")

        latest_ts = max(series.keys())
        return latest_ts, series[latest_ts]

    @staticmethod
    def _bar_to_event(symbol: str, ts: str, bar: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "date": ts,
            "open": bar.get("1. open"),
            "high": bar.get("2. high"),
            "low": bar.get("3. low"),
            "close": bar.get("4. close"),
            "volume": bar.get("5. volume"),
            "symbol": symbol,
        }

    def fetch_latest_ohlc_event(self, symbol: str) -> Dict[str, Any]:
        data = self.fetch_intraday(symbol)
        ts, bar = self._extract_latest_bar(data, self.cfg.interval)
        return self._bar_to_event(symbol, ts, bar)


def load_alphavantage_from_env() -> AlphaVantageClient:
    provider = os.getenv("AV_PROVIDER", "rapidapi").strip().lower()

    cfg = AlphaVantageConfig(
        provider=provider,

        rapidapi_key=os.getenv("RAPIDAPI_KEY", "").strip() or None,
        rapidapi_host=os.getenv("RAPIDAPI_HOST", "alpha-vantage.p.rapidapi.com").strip(),
        rapidapi_base_url=os.getenv("RAPIDAPI_BASE_URL", "https://alpha-vantage.p.rapidapi.com/query").strip(),

        alphavantage_api_key=os.getenv("ALPHAVANTAGE_API_KEY", "").strip() or None,
        native_base_url=os.getenv("AV_NATIVE_BASE_URL", "https://www.alphavantage.co/query").strip(),

        interval=os.getenv("AV_INTERVAL", "5min").strip(),
        output_size=os.getenv("AV_OUTPUT_SIZE", "compact").strip(),
        timeout_seconds=int(os.getenv("AV_TIMEOUT_SECONDS", "20")),
    )

    return AlphaVantageClient(cfg)