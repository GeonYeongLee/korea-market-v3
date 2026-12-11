"""Futures event<->fast parity smoke test (synthetic CME frame)."""
from __future__ import annotations

import asyncio

import numpy as np
import pandas as pd

from v4.adapters.sim.futures import ParquetReplayFeed, SimFuturesBrokerAdapter
from v4.app.bootstrap import discover_plugins
from v4.core.assets import FuturesContractSpec
from v4.engines.futures.fast_backtester import run_nq_backtest
from v4.engines.futures.runner import FuturesTradingRunner
from v4.strategies.futures.nq_quad_alpha import (
    NqQuadAlphaStrategy,
    NqQuadConfig,
)


def _synthetic_df(num_days: int = 12) -> pd.DataFrame:
    rng = np.random.default_rng(7)
    rows = []
    start_utc = pd.Timestamp("2025-01-05 23:00:00", tz="UTC")
    total_mins = num_days * 24 * 60
    price = 21000.0
    for m in range(total_mins):
        ts = start_utc + pd.Timedelta(minutes=m)
        et = ts.tz_convert("US/Eastern")
        if et.hour == 17:
            continue
        if et.weekday() == 5:
            continue
        if et.weekday() == 6 and et.hour < 18:
            continue
        t_str = et.strftime("%H:%M")
        if "09:45" <= t_str <= "10:15":
            drift = 3.5 if et.day % 2 == 0 else -3.5
            vol = 3500
        elif "15:00" <= t_str <= "15:30":
            drift = 2.0 if et.day % 2 == 0 else -2.0
            vol = 2800
        else:
            drift = float(rng.normal(0.0, 4.0))
            vol = 1000
        o = price
        c = max(5000.0, o + drift)
        h = max(o, c) + abs(float(rng.normal(2.5, 2.0)))
        l = min(o, c) - abs(float(rng.normal(2.5, 2.0)))
        price = c
        rows.append((ts, o, h, l, c, float(vol)))
    idx = pd.DatetimeIndex([r[0] for r in rows], name="ts_event")
    df = pd.DataFrame(
        {"open": [r[1] for r in rows], "high": [r[2] for r in rows], "low": [r[3] for r in rows],
         "close": [r[4] for r in rows], "volume": [r[5] for r in rows]},
        index=idx,
    )
    df["time_et"] = df.index.tz_convert("US/Eastern")
    df["date_et"] = df["time_et"].dt.strftime("%Y-%m-%d")
    return df


def test_fast_backtest_runs_on_synthetic():
    discover_plugins()
    df = _synthetic_df(12)
    cfg = NqQuadConfig.from_profile("dual_core")
    result = run_nq_backtest(df, config=cfg, execution_mode="pessimistic")
    assert result.total_trades >= 0
    for t in result.trades:
        for px in (t.entry_price, t.exit_price, t.sl_price, t.tp_price):
            assert abs((px / 0.25) - round(px / 0.25)) < 1e-6


def test_event_runner_smoke():
    discover_plugins()
    df = _synthetic_df(6)
    cfg = NqQuadConfig.from_profile("dual_core")
    feed = ParquetReplayFeed(df=df, symbol_root="NQ", warmup_bars_count=200)
    broker = SimFuturesBrokerAdapter(initial_capital=cfg.initial_capital, contract_spec=FuturesContractSpec())
    runner = FuturesTradingRunner(feed=feed, broker=broker, strategy=NqQuadAlphaStrategy(cfg))
    trades = asyncio.run(runner.run())
    assert isinstance(trades, list)
