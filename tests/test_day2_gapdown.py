"""Unit & regression tests for `day2_gapdown`, screener `extra_symbols`, and Day-1 causal stats."""

from __future__ import annotations

import argparse
import asyncio
from datetime import date, datetime, time
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd

from adapters.backtest.broker import BacktestBrokerAdapter
from adapters.backtest.feature_loader import populate_features_and_prev_closes
from adapters.backtest.parquet_loader import CurrentDayStore, DayBarIndex
from adapters.backtest.screener import BacktestScreenerAdapter
from adapters.kis.market_data import KisMarketDataAdapter
from adapters.kis.screener import KisScreenerAdapter
from adapters.kis.venue import KisVenueResolver
from audit.intraday_verifier import _bull_context, _make_day2_cand
from audit.universal_auditor import UniversalStrategyAuditor
from core.dynamic_features import DynamicFeatureProvider
from engine.models import (
    EntrySignal,
    OrderType,
    Position,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
)
from engine.order_executor import OrderExecutor
from engine.risk import DailyRiskGuard
from strategy.factory import build_v4_strategies
from tests.fakes_v4 import FakeClock


def _ns(**overrides: object) -> argparse.Namespace:
    base: dict[str, object] = {
        "strategy": "day2_gapdown",
        "capital": 10_000_000.0,
        "day2_slots": 2,
        "day2_sl_pct": 0.06,
        "day2_tp_pct": 0.10,
        "day2_hold_minutes": 120,
        "day2_min_mkt_med": 0.0,
        "anchor_slots": 2,
        "anchor_premarket_exit": True,
        "anchor_pm_collar": 0.002,
    }
    base.update(overrides)
    return argparse.Namespace(**base)


def test_day2_factory_profiles_and_audit() -> None:
    from engine.live_cli import _strategy_uses_screener

    d2 = build_v4_strategies(_ns(strategy="day2_gapdown"), "pessimistic")
    assert len(d2) == 1
    assert d2[0].strategy_id == "day2_gapdown"
    assert d2[0].allow_overnight is False
    assert d2[0].uses_screener is True
    report = UniversalStrategyAuditor().audit(d2[0])
    assert report.passed, [r.message for r in report.results if not r.passed]

    comb = build_v4_strategies(_ns(strategy="combined"), "pessimistic")
    assert [s.strategy_id for s in comb] == ["anchor_overnight", "day2_gapdown"]
    assert all(UniversalStrategyAuditor().audit(s).passed for s in comb)

    assert _strategy_uses_screener(SimpleNamespace(allow_overnight=True)) is True
    assert _strategy_uses_screener(SimpleNamespace(allow_overnight=False, scanner=SimpleNamespace(uses_screener=True))) is True
    assert _strategy_uses_screener(SimpleNamespace(allow_overnight=False, scanner=SimpleNamespace(uses_screener=False))) is False


def test_day2_scanner_entry_exit_and_risk_guard() -> None:
    strat = build_v4_strategies(_ns(day2_sl_pct=0.06, day2_tp_pct=0.10), "pessimistic")[0]
    feats = {
        "004090": SymbolFeatures("004090", 0.05, 50e9, 25_000.0, prev_day_change_pct=29.8, prev_day_turnover=120e9),
        "024060": SymbolFeatures("024060", 0.05, 40e9, 28_000.0, prev_day_change_pct=27.0, prev_day_turnover=90e9),
        "053050": SymbolFeatures("053050", 0.05, 40e9, 3_500.0, prev_day_change_pct=29.9, prev_day_turnover=200e9),
        "001110": SymbolFeatures("001110", 0.05, 40e9, 1_500.0, prev_day_change_pct=29.9, prev_day_turnover=300e9),
    }
    strat.on_day_open(
        date(2026, 3, 5),
        session=SessionSchedule(trade_date=date(2026, 3, 5), market_open_time=time(9, 0)),
        features=feats,
    )
    assert strat.scanner.requested_extra_symbols() == {"004090", "024060", "053050", "001110"}

    cands = [
        *_bull_context(),
        _make_day2_cand("004090", 25, 25_000.0, gap_pct=-3.0, d1_chg=29.8, d1_to=120e9),
        _make_day2_cand("024060", 26, 28_000.0, gap_pct=-2.0, d1_chg=27.0, d1_to=90e9),
        _make_day2_cand("053050", 27, 3_500.0, gap_pct=0.5, d1_chg=29.9, d1_to=200e9),
        _make_day2_cand("001110", 28, 1_500.0, gap_pct=-3.0, d1_chg=29.9, d1_to=300e9),
    ]
    assert [c.symbol for c in strat.scanner.select_from_screener(cands)] == ["004090", "024060"]

    bear_top = [
        _make_day2_cand(f"000{i:02d}0", i, 10_000.0, gap_pct=-1.0, chg_pct=-1.5, d1_chg=2.0, d1_to=10e9)
        for i in range(1, 7)
    ]
    assert strat.scanner.select_from_screener([*bear_top, *cands[6:]]) == []

    # Static equal slot sizing (1 pick gets 5M = 10M / 2), Bar-0 SL-only, and risk guard
    strat.on_day_open(date(2026, 3, 5))
    c1 = _make_day2_cand("004090", 25, 25_000.0, gap_pct=-3.0, d1_chg=29.8, d1_to=120e9)
    planned = strat.plan_screener_entries([*_bull_context(), c1], datetime(2026, 3, 5, 9, 15, 0))
    assert len(planned) == 1
    sig = planned[0][1]
    assert sig.order_type == OrderType.MARKET and sig.is_auction is False
    assert sig.metadata["slot_notional_override"] == 5_000_000.0

    pos = Position("004090", 200, 24_000.0, 24_000.0, 24_000.0, 24_000.0, entry_dt=datetime(2026, 3, 5, 9, 15, 0))
    strat.exit_policy.on_position_opened(pos)
    b0_sl = strat.exit_policy.evaluate_exit(
        pos, tick=TickEvent("004090", datetime(2026, 3, 5, 9, 15, 50), pos.stop_loss_price, 10)
    )
    assert b0_sl is not None and b0_sl.reason == "DAY2_BAR0_SL"

    rg = DailyRiskGuard.for_strategy(strat)
    assert rg.max_daily_loss == 1_200_000.0
    assert rg.max_consecutive_losses == 2


def test_order_executor_market_buy_uses_trigger_price() -> None:
    strat = build_v4_strategies(_ns(), "pessimistic")[0]
    strat.on_day_open(date(2026, 3, 5), cash=10_000_000.0)
    broker = BacktestBrokerAdapter(initial_capital=10_000_000.0, slippage_rate=0.0)
    broker.current_dt = datetime(2026, 3, 5, 9, 15)
    executor = OrderExecutor(
        strategy=strat,
        broker=broker,
        clock=FakeClock(datetime(2026, 3, 5, 9, 15)),
        risk_guard=DailyRiskGuard.for_strategy(strat),
    )
    sig = EntrySignal(
        symbol="004090",
        dt=datetime(2026, 3, 5, 9, 15),
        trigger_price=20_000.0,
        collar_cap_price=20_300.0,
        order_type=OrderType.MARKET,
        is_auction=False,
        reason="DAY2_GAPDOWN_MR",
    )
    asyncio.run(executor.submit_entry_order("004090", None, sig))
    asyncio.run(executor.drain_order_events())
    pos = broker.get_position("004090")
    assert pos is not None
    # Non-auction MARKET BUY must fill off trigger_price (20,000), not +1.5% collar (20,300).
    assert pos.avg_price == 20_000.0


def test_screener_extra_symbols_parity_backtest_and_kis() -> None:
    d = date(2026, 3, 5)
    dt0 = datetime(2026, 3, 5, 9, 14)
    idx = DayBarIndex(
        trade_date=d,
        sorted_minutes=[dt0],
        minute_slices={dt0: (0, 2)},
        syms=["005930", "004090"],
        dts=[dt0, dt0],
        opens=[50_000.0, 24_000.0],
        highs=[51_000.0, 24_500.0],
        lows=[49_500.0, 23_800.0],
        closes=[50_500.0, 24_200.0],
        vols=[1000, 500],
        tos=[50e9, 12e9],
        vwaps=[50_000.0, 24_000.0],
        cum_tos=[50e9, 12e9],
        is_pms=[False, False],
    )
    store = CurrentDayStore()
    store._date = d
    store._index = idx

    class _FakeBtMD:
        data_dir = "."

        async def get_prev_closes(self, _d: date) -> dict[str, float]:
            return {"005930": 50_000.0, "004090": 25_000.0}

        async def get_symbol_features(self, _d: date) -> dict[str, SymbolFeatures]:
            return {
                "005930": SymbolFeatures("005930", 0.03, 100e9, 50_000.0, prev_day_change_pct=1.0, prev_day_turnover=800e9),
                "004090": SymbolFeatures("004090", 0.06, 20e9, 25_000.0, prev_day_change_pct=29.5, prev_day_turnover=90e9),
            }

    bt_scr = BacktestScreenerAdapter(store, _FakeBtMD())
    as_of = datetime(2026, 3, 5, 9, 15)
    assert [c.symbol for c in asyncio.run(bt_scr.scan_universe(as_of, max_candidates=1))] == ["005930"]
    bt_extra = asyncio.run(bt_scr.scan_universe(as_of, max_candidates=1, extra_symbols={"004090"}))
    assert [(c.symbol, c.turnover_rank) for c in bt_extra] == [("005930", 1), ("004090", 2)]
    assert bt_extra[1].metadata["prev_day_change_pct"] == 29.5
    assert bt_extra[1].metadata["prev_day_turnover"] == 90e9

    calls: list[str] = []

    class _FakeClient:
        def get_volume_rank(self, *_a):
            return [{"mksc_shrn_iscd": "005930", "hts_kor_isnm": "삼성전자", "acml_tr_pbmn": "900000000000", "stck_prpr": "70000"}]

        def get_current_price(self, sym: str, _div: str):
            calls.append(sym)
            if sym == "005930":
                return {"stck_oprc": "69000", "stck_hgpr": "71000", "stck_lwpr": "68500", "stck_prpr": "70000", "stck_sdpr": "69000", "acml_tr_pbmn": "900000000000"}
            return {"stck_oprc": "24000", "stck_hgpr": "24500", "stck_lwpr": "23800", "stck_prpr": "24200", "stck_sdpr": "0", "prdy_vrss": "-800", "acml_tr_pbmn": "5000000000"}

        def get_daily_bars(self, sym: str, count: int, _div: str):
            if count <= 10 and sym == "004090":
                return [
                    {"stck_bsop_date": "20260304", "stck_clpr": "25000", "acml_tr_pbmn": "80000000000"},
                    {"stck_bsop_date": "20260303", "stck_clpr": "20000", "acml_tr_pbmn": "20000000000"},
                ]
            return []

    class _FakeKisMD:
        venue = KisVenueResolver({"005930"})

        async def get_symbol_features(self, _d: date) -> dict[str, SymbolFeatures]:
            return {}

    kis_scr = KisScreenerAdapter(client=_FakeClient(), market_data=_FakeKisMD(), venue=_FakeKisMD.venue)
    kis_extra = asyncio.run(kis_scr.scan_universe(as_of, max_candidates=1, extra_symbols={"005930", "004090"}))
    assert [(c.symbol, c.turnover_rank) for c in kis_extra] == [("005930", 1), ("004090", 2)]
    assert calls.count("005930") == 1  # no duplicate query
    assert kis_extra[1].prev_close == 25_000.0  # prdy_vrss fallback
    assert abs(kis_extra[1].metadata["prev_day_change_pct"] - 25.0) < 1e-9
    assert kis_extra[1].metadata["prev_day_turnover"] == 80_000_000_000.0


def test_feature_loader_and_kis_market_data_day1_causal_and_nan_guards(tmp_path: Path) -> None:
    df = pd.DataFrame(
        {
            "date": ["2026-03-02", "2026-03-03", "2026-03-04", "2026-03-05"],
            "symbol": ["004090"] * 4,
            "open": [10_000.0, 10_000.0, 13_000.0, 12_500.0],
            "high": [10_500.0, 13_000.0, 13_200.0, 13_000.0],
            "low": [9_900.0, 10_000.0, 12_000.0, 12_200.0],
            "close": [10_000.0, 13_000.0, 12_600.0, 12_800.0],
            "prev_close": [10_000.0, 10_000.0, 13_000.0, 12_600.0],
            "turnover": [10e9, 80e9, 40e9, 30e9],
            "adto20": [10e9, 20e9, 25e9, 26e9],
        }
    )
    fp = DynamicFeatureProvider(daily_file=str(tmp_path / "missing.parquet"))
    prev_closes: dict[str, dict[str, float]] = {}
    prev_day_stats: dict[str, dict[str, tuple[float, float]]] = {}
    populate_features_and_prev_closes(df, fp, prev_closes, prev_day_stats_by_date=prev_day_stats)
    # 2026-03-04 sees strictly 2026-03-03 (+30%, 80B) — zero leakage from 03-04!
    chg_04, to_04 = prev_day_stats["2026-03-04"]["004090"]
    assert abs(chg_04 - 30.0) < 1e-9 and to_04 == 80e9

    # KIS adapter: parquet without `change_pct` (>=5 days for ATR20 min_periods), NaN row, staleness zeroing
    pq_path = tmp_path / "daily_bars_2y.parquet"
    df_kis = pd.DataFrame(
        {
            "date": ["2026-02-24", "2026-02-25", "2026-02-26", "2026-02-27", "2026-03-02", "2026-03-03", "2026-03-03"],
            "symbol": ["004090", "004090", "004090", "004090", "004090", "004090", "000010"],
            "open": [10_000.0, 10_000.0, 10_000.0, 10_000.0, 10_000.0, 10_000.0, 1_000.0],
            "high": [10_500.0, 10_500.0, 10_500.0, 10_500.0, 10_500.0, 13_000.0, 1_000.0],
            "low": [9_900.0, 9_900.0, 9_900.0, 9_900.0, 9_900.0, 10_000.0, 1_000.0],
            "close": [10_000.0, 10_000.0, 10_000.0, 10_000.0, 10_000.0, 13_000.0, np.nan],
            "prev_close": [10_000.0, 10_000.0, 10_000.0, 10_000.0, 10_000.0, 10_000.0, 1_000.0],
            "turnover": [10e9, 10e9, 10e9, 10e9, 10e9, 80e9, np.nan],
            "adto20": [10e9, 10e9, 10e9, 10e9, 10e9, 20e9, 1e9],
        }
    )
    df_kis.to_parquet(pq_path, index=False)
    adapter = KisMarketDataAdapter(
        feature_provider=DynamicFeatureProvider(daily_file=str(pq_path)),
        nxt_file=None,
    )
    adapter._ensure_features_loaded()
    assert "000010" not in adapter._prev_day_stats
    assert abs(adapter._prev_day_stats["004090"][0] - 30.0) < 1e-9
    # Fresh day (2026-03-04, prev_weekday == 2026-03-03) keeps Day-1 stats; stale day zeros them.
    fresh = asyncio.run(adapter.get_symbol_features(date(2026, 3, 4)))
    assert abs(fresh["004090"].prev_day_change_pct - 30.0) < 1e-9
    stale = asyncio.run(adapter.get_symbol_features(date(2026, 3, 10)))
    assert stale["004090"].prev_day_change_pct == 0.0
    assert stale["004090"].prev_day_turnover == 0.0
