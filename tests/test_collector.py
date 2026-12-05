"""Offline regression scenarios adapted from the 2026-12-04 independent audit."""
import contextlib
import hashlib
import io
import json
import math
import os
from datetime import datetime
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

import collector as c

NOW = 1796365865282  # 2026-12-04T06:31:05.282Z
H4 = 14_400_000
D1 = 86_400_000


class Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return cls.fromtimestamp(NOW / 1000, tz)


def candles(step, age, mutation):
    start = ((NOW - age) // step - 220) * step
    rows = []
    for i in range(221):  # the last row is still open when age is zero
        price = 60_000 + i + 30 * math.sin(i / 5)
        rows.append(dict(time=start + i * step, open=price, high=price + 10,
                         low=price - 10, close=price + 1, volume=10, amount=600000))
    if mutation:
        mutation(rows, step)
    return rows


def route(*, age=0, mutate=None, ticker_mutate=None, kline_error=False,
          fallback=False, broken_first_host=False, controls=True):
    def get(url, params=None):
        if url.startswith(c.PIONEX + "/"):
            if url.endswith("/symbols"):
                payload = {"symbols": [{"symbol": c.PIONEX_SYMBOL, "type": "SPOT", "enable": True}]}
            elif url.endswith("/tickers"):
                ticker = dict(symbol=c.PIONEX_SYMBOL, open="60000", close="60100",
                              high="61000", low="59000", volume="1", amount="1",
                              count=1, time=NOW - age)
                if ticker_mutate:
                    ticker_mutate(ticker)
                payload = {"tickers": [ticker]}
            elif url.endswith("/klines"):
                if kline_error:
                    return {"result": False, "data": None}, {}
                step = H4 if params["interval"] == "4H" else D1
                payload = {"klines": candles(step, age, mutate)}
            else:
                raise AssertionError(url)
            return {"result": True, "data": payload}, {}
        if any(url.startswith(host + "/") for host in c.BINANCE_HOSTS):
            if not fallback:
                raise c.CollectorError("Unavailable", "NETWORK_OR_ACCESS", "TEST")
            if url.endswith("/exchangeInfo"):
                return {"symbols": [{"symbol": c.BINANCE_SYMBOL, "status": "TRADING",
                                     "isSpotTradingAllowed": True}]}, {}
            if url.endswith("/ticker/24hr"):
                return dict(lastPrice="60100", openPrice="60000", priceChangePercent="0.1667",
                            highPrice="61000", lowPrice="59000", volume="1", quoteVolume="1",
                            count=1, closeTime=NOW), {}
            if url.endswith("/klines"):
                if broken_first_host and url.startswith(c.BINANCE_HOSTS[0] + "/"):
                    return {"code": -1121, "msg": "Invalid symbol."}, {}
                step = H4 if params["interval"] == "4h" else D1
                return [[row["time"], row["open"], row["high"], row["low"], row["close"],
                         row["volume"], row["time"] + step - 1, row["amount"]]
                        for row in candles(step, 0, None)], {}
        if not controls:
            raise c.CollectorError("Control unavailable", "NETWORK_OR_ACCESS", "TEST")
        metadata = {"obtained_at": Clock.now().astimezone().isoformat()}
        if url.startswith("https://api.exchange.coinbase.com/"):
            return {"price": "60100", "time": "2026-12-04T06:31:05Z"}, metadata
        if url.startswith("https://api.coingecko.com/"):
            return {"bitcoin": {"usd": 60100, "last_updated_at": NOW // 1000}}, metadata
        raise AssertionError(url)
    return get


class CollectorTest(unittest.TestCase):
    def setUp(self):
        tmp = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.raw = tmp / "data/raw"
        self.latest = tmp / "data/latest.json"
        self.log = tmp / "data/run_log.json"
        self.enterContext(patch.multiple(c, ROOT=tmp, RAW=self.raw, LATEST=self.latest,
                                        RUN_LOG=self.log, BASELINES=tmp / "data/baselines",
                                        datetime=Clock))
        self.enterContext(patch.object(c.SESSION, "get", side_effect=AssertionError("Unmocked HTTP")))

    def collect(self, **kwargs):
        with patch.object(c, "get_json", side_effect=route(**kwargs)), contextlib.redirect_stdout(io.StringIO()):
            code = c.main()
        packet = json.loads(self.latest.read_bytes())
        log = json.loads(self.log.read_bytes())
        self.assertEqual(log[-1]["run_id"], packet["run_id"])
        self.assertEqual(log[-1]["status"], packet["status"])
        self.assertEqual(packet["safety"], {"read_only": True, "execution_allowed": False,
                                           "human_gate_required": True})
        return code, packet

    def assert_rejected(self, code, packet, error):
        self.assertEqual(code, 1)
        self.assertEqual(packet["status"], "FAILED")
        self.assertEqual(packet["quality_gate"], "FAIL")
        self.assertIsNone(packet["classification"])
        self.assertFalse(packet["baseline"]["baseline_updated"])
        self.assertFalse(list(self.raw.glob("*.json")))
        self.assertIn(error, [e["error_class"] for e in packet["errors"]])

    def test_primary_complete_with_open_bar_excluded_and_raw_replay(self):
        code, packet = self.collect()
        self.assertEqual((code, packet["source"]["venue"]), (0, "PIONEX"))
        raw = json.loads((c.ROOT / packet["raw_pack"]["path"]).read_bytes())
        canonical = json.dumps(raw, sort_keys=True, separators=(",", ":"), allow_nan=False)
        self.assertEqual(hashlib.sha256(canonical.encode()).hexdigest(), packet["raw_pack"]["sha256"])
        for tf, step in (("4h", H4), ("1d", D1)):
            rows = raw[f"candles_{tf}"]
            self.assertEqual(rows[-1]["close_time"], NOW // step * step - 1)
            self.assertEqual(c.indicators(pd.DataFrame(rows)), packet["indicators"][tf])

    def test_fresh_ticker_does_not_make_old_candles_fresh(self):
        self.assert_rejected(*self.collect(age=10 * D1, ticker_mutate=lambda t: t.update(time=NOW)),
                              "STALE_DATA")

    def test_fresh_candles_do_not_make_old_ticker_fresh(self):
        self.assert_rejected(*self.collect(ticker_mutate=lambda t: t.update(time=NOW - 10 * D1)),
                              "STALE_DATA")

    def test_missing_optional_quote_volume_is_preserved(self):
        code, packet = self.collect(mutate=lambda rows, _: [r.pop("amount") for r in rows])
        self.assertEqual(code, 0)
        raw = json.loads((c.ROOT / packet["raw_pack"]["path"]).read_bytes())
        self.assertTrue(all(row["quote_volume"] is None for row in raw["candles_4h"]))

    def test_incomplete_latest_closed_bar_on_one_timeframe_is_rejected(self):
        def remove_latest(rows, step):
            if step == D1:
                rows.pop(-2)
        self.assert_rejected(*self.collect(mutate=remove_latest), "STALE_DATA")

    def test_missing_ticker_field_falls_back(self):
        code, packet = self.collect(ticker_mutate=lambda t: t.pop("open"), fallback=True)
        self.assertEqual((code, packet["source"]["venue"]), (0, "BINANCE"))
        self.assertEqual(packet["errors"][0]["error_class"], "SCHEMA_OR_PARSE")

    def test_invalid_candle_rows_rejected(self):
        mutations = [
            lambda row: row.update(close="n/a"),
            lambda row: row.pop("time"),
            lambda row: row.update(close=None),
            lambda row: row.update(close="Infinity"),
            lambda row: row.update(open=0, close=-5, low=-10, high=1),
            lambda row: row.update(volume=-1),
            lambda row: row.update(high=row["low"], low=row["high"]),
        ]
        for mutate in mutations:
            with self.subTest(mutation=mutate):
                self.assert_rejected(*self.collect(mutate=lambda rows, _: mutate(rows[100])),
                                      "SCHEMA_OR_PARSE")

    def test_error_body_really_reaches_binance_klines_and_next_host_is_used(self):
        code, packet = self.collect(kline_error=True, fallback=True, broken_first_host=True)
        self.assertEqual((code, packet["source"]["venue"]), (0, "BINANCE"))
        self.assertEqual(packet["source"]["hostname"], c.BINANCE_HOSTS[1].removeprefix("https://"))
        self.assertEqual([e["error_class"] for e in packet["errors"]],
                         ["EMPTY_OR_INCOMPLETE_RESPONSE", "SCHEMA_OR_PARSE"])

    def test_missing_controls_do_not_promote_quality(self):
        code, packet = self.collect(controls=False)
        self.assertEqual((code, packet["quality_gate"]), (0, "WARN"))
        self.assertEqual({value["status"] for value in packet["controls"].values()}, {"N"})

    def test_retention_ignores_equal_mtimes_and_creation_order(self):
        self.raw.mkdir(parents=True)
        names = [f"run-btc-radar-202610{day:02d}T073100CEST.json" for day in range(1, 31)]
        for name in reversed(names):
            path = self.raw / name
            path.write_text("{}")
            os.utime(path, (1700000000, 1700000000))
        self.collect()
        self.assertEqual(len(list(self.raw.glob("*.json"))), 30)
        self.assertFalse((self.raw / names[0]).exists())
        self.assertTrue(all((self.raw / name).exists() for name in names[1:]))
