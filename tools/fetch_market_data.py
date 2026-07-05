from datetime import datetime, timedelta, timezone
import os
import time

import ccxt
from loguru import logger
import pandas as pd
import yaml


def yml_reader(yml_file=None):
    d_yml = dict()
    if not os.path.exists(yml_file):
        logger.error("Error! Invalid yml file assigned!")
        return d_yml

    with open(yml_file, "rb") as f_yml:
        cfg = f_yml.read()
        d_yml = yaml.load(cfg, Loader=yaml.SafeLoader)

    if d_yml is None:
        d_yml = {}
    return d_yml


config = yml_reader("config.yml") or {}
Res = {"OK": 0, "ERR": -1, "EXCEPTION": -2}


class DataHandler:
    def __init__(self):
        proxy_url = config.get("network", {}).get("proxy")
        self.exchange = ccxt.binance(
            {
                "proxies": {"http": proxy_url, "https": proxy_url},
                "options": {
                    "adjustForTimeDifference": True,
                    "defaultType": "future",
                },
            }
        )
        self.beijing_tz = timezone(timedelta(hours=8))
        self.default_btc_future_symbol = "BTC/USDT:USDT"

    def init_pd(self):
        pd.set_option("display.max_columns", None)
        pd.set_option("display.max_rows", 50)
        pd.set_option("display.width", 1000)
        pd.set_option("display.float_format", lambda x: "%.4f" % x)
        pd.set_option("display.unicode.ambiguous_as_wide", True)
        pd.set_option("display.unicode.east_asian_width", True)

    def _normalize_symbol(self, symbol: str | None) -> str:
        if not symbol:
            return self.default_btc_future_symbol
        s = symbol.strip()
        if s.upper() == "BTC/USDT":
            return self.default_btc_future_symbol
        return s

    def _three_years_ago_ms(self) -> int:
        now_utc = datetime.now(timezone.utc)
        three_years_ago_utc = now_utc - timedelta(days=365 * 3)
        return int(three_years_ago_utc.timestamp() * 1000)

    def _file_symbol(self, symbol: str) -> str:
        # BTC/USDT:USDT -> BTC_USDT
        base = symbol.split(":")[0]
        return base.replace("/", "_")

    def _bars_to_beijing_df(self, bars: list) -> pd.DataFrame:
        df = pd.DataFrame(bars, columns=["timestamp", "open", "high", "low", "close", "volume"])
        df["timestamp"] = (
            pd.to_datetime(df["timestamp"], unit="ms", utc=True)
            .dt.tz_convert(self.beijing_tz)
            .dt.tz_localize(None)
        )
        for col in ["open", "high", "low", "close", "volume"]:
            df[col] = df[col].astype(float)
        return df

    def _fetch_three_year_ohlcv(self, symbol: str, timeframe: str) -> list:
        symbol = self._normalize_symbol(symbol)
        since = self._three_years_ago_ms()
        all_bars = []
        logger.info("start fetch {} {} contract klines for last 3 years", symbol, timeframe)

        while True:
            bars = self.exchange.fetch_ohlcv(symbol, timeframe=timeframe, since=since, limit=1000)
            if not bars:
                break
            all_bars.extend(bars)
            since = bars[-1][0] + 1
            if len(bars) < 1000:
                break
            time.sleep(self.exchange.rateLimit / 1000)

        return all_bars

    def fetch_data(self, symbol="BTC/USDT:USDT", timeframe="4h", limit=10):
        try:
            symbol = self._normalize_symbol(symbol)
            logger.info("fetch {} {} contract data from Binance", symbol, timeframe)
            raw_bars = self.exchange.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
            if not raw_bars:
                logger.error("no data returned: {} {}", symbol, timeframe)
                return Res["ERR"], None

            df = self._bars_to_beijing_df(raw_bars)
            if len(df) > 1:
                df = df.iloc[:-1].copy()
            return Res["OK"], df
        except Exception as e:
            logger.error("fetch_data error: {}", e)
            return Res["ERR"], None

    def fetch_btc_three_year_4h_data(self, symbol="BTC/USDT:USDT", timeframe="4h"):
        try:
            symbol = self._normalize_symbol(symbol)
            bars = self._fetch_three_year_ohlcv(symbol, timeframe)
            df = self._bars_to_beijing_df(bars)
            file_name = f"{self._file_symbol(symbol)}_3year_{timeframe}.xlsx"
            df.to_excel(file_name, index=False)
            logger.success("exported {} rows to {}", len(df), file_name)
            return Res["OK"], df
        except Exception as e:
            logger.error("fetch_btc_three_year_4h_data error: {}", e)
            return Res["ERR"], None

    def fetch_daily_three_year_data(self, symbol="BTC/USDT:USDT"):
        try:
            symbol = self._normalize_symbol(symbol)
            bars = self._fetch_three_year_ohlcv(symbol, "1d")
            df = self._bars_to_beijing_df(bars)
            file_name = f"{self._file_symbol(symbol)}_3year_daily.xlsx"
            df.to_excel(file_name, index=False)
            logger.success("exported {} rows to {}", len(df), file_name)
            return Res["OK"], df
        except Exception as e:
            logger.error("fetch_daily_three_year_data error: {}", e)
            return Res["ERR"], None

    def fetch_btc_three_year_15m_data(self, symbol="BTC/USDT:USDT", timeframe="15m"):
        try:
            symbol = self._normalize_symbol(symbol)
            bars = self._fetch_three_year_ohlcv(symbol, timeframe)
            df = self._bars_to_beijing_df(bars)
            file_name = f"{self._file_symbol(symbol)}_3year_{timeframe}.xlsx"
            df.to_excel(file_name, index=False)
            logger.success("exported {} rows to {}", len(df), file_name)
            return Res["OK"], df
        except Exception as e:
            logger.error("fetch_btc_three_year_15m_data error: {}", e)
            return Res["ERR"], None

    def fetch_btc_three_year_1h_data(self, symbol="BTC/USDT:USDT", timeframe="1h"):
        try:
            symbol = self._normalize_symbol(symbol)
            bars = self._fetch_three_year_ohlcv(symbol, timeframe)
            df = self._bars_to_beijing_df(bars)
            file_name = f"{self._file_symbol(symbol)}_3year_{timeframe}.xlsx"
            df.to_excel(file_name, index=False)
            logger.success("exported {} rows to {}", len(df), file_name)
            return Res["OK"], df
        except Exception as e:
            logger.error("fetch_btc_three_year_1h_data error: {}", e)
            return Res["ERR"], None


if __name__ == "__main__":
    handler = DataHandler()
    handler.fetch_daily_three_year_data()
