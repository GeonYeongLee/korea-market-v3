"""
Unit, Causality, Cost/Tick, Recovery Guard, and Wiring Tests for `vcp_intraday` & `combined_vcp`.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta

import pandas as pd

from audit.vcp_verifier import _build_vcp_bars
from core.dynamic_features import DynamicFeatureProvider
from v4.adapters.backtest.condition_emulator import BacktestConditionSearchAdapter
from v4.adapters.backtest.feature_loader import populate_features_and_prev_closes
from v4.adapters.backtest.parquet_loader import DayBarIndex
from v4.models import IntradaySnapshot, MinuteBar, Position, SymbolFeatures
from v4.strategy.factory import build_v4_strategies
from v4.strategy.vcp_entry import VcpIntradayEntryV4
from v4.strategy.vcp_exit import VcpIntradayExitV4
from v4.strategy.vcp_scanner import VcpIntradayScannerV4


def test_prev_20d_high_strictly_shifted_t_minus_1() -> None:
    """`prev_20d_high` uses strictly `.shift(1)` with `min_periods=5` (0% same-day leak)."""
    dates = [date(2025, 1, 2) + timedelta(days=i) for i in range(10)]
    rows = []
    for i, d in enumerate(dates):
        high = 20_000.0 if i == 9 else 10_000.0 + i * 100.0
        rows.append(
            {
                "date": d.isoformat(),
                "symbol": "005930",
                "open": 10_000.0,
                "high": high,
                "low": 9_900.0,
                "close": 10_000.0 + i * 50.0,
                "prev_close": 10_000.0 + max(0, i - 1) * 50.0,
                "turnover": 20_000_000_000.0,
                "adto20": 20_000_000_000.0,
            }
        )
    df = pd.DataFrame(rows)
    fp = DynamicFeatureProvider()
    pcs: dict[str, dict[str, float]] = {}
    h60: dict[str, dict[str, float]] = {}
    h20: dict[str, dict[str, float]] = {}
    dclose: dict[str, dict[str, float]] = {}
    populate_features_and_prev_closes(df, fp, pcs, h60, dclose, h20)

    # First 5 days (< min_periods=5 after shift) absent; day 9 (last day) must NOT see day 9's 20,000 spike!
    assert dates[4].isoformat() not in h20
    assert h20[dates[5].isoformat()]["005930"] == 10_400.0
    assert h20[dates[9].isoformat()]["005930"] == 10_800.0


def test_vcp_scanner_premarket_exclusion_and_both_slots() -> None:
    """Premarket/zero-vol bars are ignored; AM_VCP20 (20d) & VCP60_R15 (60d+RVOL) arm strictly on k."""
    d = date(2025, 11, 26)
    sc = VcpIntradayScannerV4()
    feats = {
        "005930": SymbolFeatures("005930", 0.03, 12e9, 49_000.0, True, prev_60d_high=55_000.0, prev_20d_high=51_600.0),
        "000660": SymbolFeatures("000660", 0.03, 12e9, 98_000.0, True, prev_60d_high=103_000.0, prev_20d_high=103_000.0),
    }
    sc.on_day_open(d, prev_closes={"005930": 49_000.0, "000660": 98_000.0}, features=feats)
    sc.update_turnover_ranks({"005930": 1, "000660": 2})

    # Premarket and zero-volume bars do not set day_open or contaminate VWAP
    sc.on_bar(d, MinuteBar("005930", datetime(2025, 11, 26, 8, 5), 40_000.0, 41_000.0, 39_000.0, 40_500.0, 5000, is_premarket=True))
    sc.on_bar(d, MinuteBar("005930", datetime(2025, 11, 26, 9, 0), 40_000.0, 40_000.0, 40_000.0, 40_000.0, 0))
    assert sc.get_day_open("005930") is None

    # Seed history + evaluate AM_VCP20 bar
    bars_am = _build_vcp_bars(d, "005930")
    sc.seed_symbol_history("005930", bars_am[:-1], IntradaySnapshot("005930", bars_am[-2].dt, 50_000.0, 49_900.0, 51_500.0, 51_300.0, 15e9, 1000))
    res_am = sc.on_bar(d, bars_am[-1])
    assert res_am == ["005930"]
    assert sc.get_entry_context("005930")["vcp_slot"] == "AM_VCP20"

    # Afternoon VCP60_R15 (k=200 => 12:20 > 11:29 AM cutoff) with RVOL >= 1.5
    sc.set_slot_check_fn(lambda: {"AM_VCP20"})
    start = datetime.combine(d, time(9, 0))
    for k in range(200):
        dt = start + timedelta(minutes=k)
        op, hi, lo, cl = (100_000.0, 102_500.0, 99_800.0, 102_000.0) if k < 185 else (102_100.0, 102_400.0, 102_000.0, 102_300.0)
        assert sc.on_bar(d, MinuteBar("000660", dt, op, hi, lo, cl, 1000, 100e6, cum_turnover=18e9)) is None
    res_pm = sc.on_bar(d, MinuteBar("000660", start + timedelta(minutes=200), 102_300.0, 103_400.0, 102_200.0, 103_200.0, 2000, 200e6, cum_turnover=19e9))
    assert res_pm == ["000660"]
    assert sc.get_entry_context("000660")["vcp_slot"] == "VCP60_R15"
    # Consecutive breakout bar at k+1 must NOT overwrite pending arm before entry evaluates
    res_next = sc.on_bar(d, MinuteBar("000660", start + timedelta(minutes=201), 103_200.0, 104_000.0, 103_100.0, 103_900.0, 2000, 200e6, cum_turnover=20e9))
    assert res_next is None
    assert sc.get_entry_context("000660")["armed_dt"] == start + timedelta(minutes=200)


def test_vcp_entry_next_bar_only_and_recovery_guard() -> None:
    """Entry rejects same bar k, skips bar k+2 if k+1 skipped, and obeys G_4_6_8_95 (>=0.20x floor)."""
    d = date(2025, 11, 26)
    en = VcpIntradayEntryV4(slot_notional=5_000_000.0, initial_capital=10_000_000.0)
    en.on_day_open(d)
    ctx = {"vcp_slot": "AM_VCP20", "armed_dt": datetime(2025, 11, 26, 9, 34)}

    # Same bar rejected
    assert en.evaluate_entry("005930", MinuteBar("005930", datetime(2025, 11, 26, 9, 34), 51_300.0, 51_900.0, 51_200.0, 51_800.0, 100), context_state=ctx) is None
    # Bar k+2 without k+1 rejected
    assert en.evaluate_entry("005930", MinuteBar("005930", datetime(2025, 11, 26, 9, 36), 51_800.0, 52_000.0, 51_700.0, 51_900.0, 100), context_state=ctx) is None
    # Exact k+1 accepted at open regardless of close
    sig = en.evaluate_entry("005930", MinuteBar("005930", datetime(2025, 11, 26, 9, 35), 51_837.0, 51_900.0, 48_000.0, 48_100.0, 100), context_state=ctx)
    assert sig is not None and sig.trigger_price == 51_837.0 and sig.collar_cap_price == 51_800.0

    # Recovery guard step checks + 0.20x floor + recovery
    en.record_realized_pnl(-450_000.0)   # -4.5% -> 0.75x
    assert en.guard_multiplier == 0.75
    en.record_realized_pnl(-200_000.0)   # -6.5% -> 0.50x
    assert en.guard_multiplier == 0.50
    en.record_realized_pnl(-200_000.0)   # -8.5% -> 0.30x
    assert en.guard_multiplier == 0.30
    en.record_realized_pnl(-350_000.0)   # -12.0% -> floor 0.20x
    assert en.guard_multiplier == 0.20
    en.record_realized_pnl(+1_500_000.0) # new high -> resets 1.0x
    assert en.guard_multiplier == 1.0


def test_vcp_exit_sl_ambiguous_and_1518_csat() -> None:
    """Exit honors -4.5% SL, pessimistic SL-first ambiguity, and 15:18 (16:18 CSAT) timeout."""
    ex = VcpIntradayExitV4()
    ex.on_day_open(date(2025, 11, 26), market_close_time=time(15, 30))
    pos = Position("005930", 100, 50_000.0, 50_000.0, entry_dt=datetime(2025, 11, 26, 9, 35))
    ex.on_position_opened(pos)
    assert pos.stop_loss_price == 47_750.0

    # Ambiguous at 15:18: hits SL before timeout
    sig_sl = ex.evaluate_exit(pos, MinuteBar("005930", datetime(2025, 11, 26, 15, 18), 48_500.0, 52_000.0, 47_700.0, 51_500.0, 100))
    assert sig_sl is not None and sig_sl.reason == "VCP_STOP_LOSS"

    # Normal 15:18 close
    pos2 = Position("000660", 50, 100_000.0, 103_000.0, entry_dt=datetime(2025, 11, 26, 10, 0))
    ex.on_position_opened(pos2)
    sig_eod = ex.evaluate_exit(pos2, MinuteBar("000660", datetime(2025, 11, 26, 15, 18), 103_000.0, 103_500.0, 102_900.0, 103_400.0, 100))
    assert sig_eod is not None and sig_eod.reason == "HARD_TIMEOUT_1518" and sig_eod.target_price == 103_400.0


def test_factory_vcp_and_top_turnover_emulator() -> None:
    """`vcp_intraday` and `combined_vcp` build cleanly; `top_turnover_n` ranks strictly causally."""
    s_vcp = build_v4_strategies(argparse.Namespace(strategy="vcp_intraday", capital=10_000_000.0), "pessimistic")
    assert len(s_vcp) == 1 and s_vcp[0].strategy_id == "vcp_intraday" and s_vcp[0].allow_overnight is False
    s_comb = build_v4_strategies(argparse.Namespace(strategy="combined_vcp", capital=10_000_000.0), "pessimistic")
    assert [s.strategy_id for s in s_comb] == ["vcp_intraday", "anchor_overnight"]
    assert s_comb[1].exit_policy.hold_minutes == 0

    import asyncio

    d = date(2025, 11, 26)
    t0 = datetime(2025, 11, 26, 9, 30)
    idx = DayBarIndex(
        trade_date=d,
        sorted_minutes=[t0],
        minute_slices={t0: (0, 2)},
        syms=["005930", "000660"],
        dts=[t0, t0],
        opens=[50_000.0, 100_000.0],
        highs=[51_000.0, 101_000.0],
        lows=[49_800.0, 99_500.0],
        closes=[50_800.0, 100_900.0],
        vols=[1000, 1000],
        tos=[50e6, 100e6],
        vwaps=[50_500.0, 100_500.0],
        cum_tos=[10e9, 25e9],
        is_pms=[False, False],
    )
    cond = BacktestConditionSearchAdapter(top_turnover_n=10)
    cond.set_day_metadata(d, prev_closes={"005930": 49_000.0, "000660": 99_000.0})
    asyncio.run(cond.prepare_day(d, idx))
    cond.advance_minute(idx, t0)
    cands = asyncio.run(cond.poll_candidates(t0, seq="1"))
    assert [(c.symbol, c.turnover_rank) for c in cands] == [("000660", 1), ("005930", 2)]
