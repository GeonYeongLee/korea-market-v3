"""Focused unit tests for `krx_open_panic_mr` (Track 1) and `nxt_pm_panic_mr` (Track 2)."""

from __future__ import annotations

import argparse
import asyncio
from datetime import date, datetime, time
from unittest.mock import MagicMock

import pandas as pd
import pytest

from audit.universal_auditor import UniversalStrategyAuditor
from core.dynamic_features import DynamicFeatureProvider
from v4.adapters.backtest.broker import BacktestBrokerAdapter
from v4.adapters.backtest.feature_loader import populate_features_and_prev_closes
from v4.adapters.backtest.parquet_loader import CurrentDayStore, DayBarIndex
from v4.adapters.backtest.screener import BacktestScreenerAdapter
from v4.adapters.kis.market_data import KisMarketDataAdapter
from v4.adapters.kis.screener import KisScreenerAdapter
from v4.models import (
    EntrySignal,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
    SessionSchedule,
    SymbolFeatures,
    TickEvent,
)
from v4.order_executor import OrderExecutor
from v4.portfolio_coordinator import ScopedBrokerAdapter
from v4.risk import DailyRiskGuard
from v4.strategy.factory import build_v4_strategies


def _make_args(strategy: str) -> argparse.Namespace:
    return argparse.Namespace(strategy=strategy, capital=10_000_000.0)


def test_factory_and_universal_auditor_pass_both_tracks() -> None:
    auditor = UniversalStrategyAuditor()
    for profile in ("krx_open_panic_mr", "nxt_pm_panic_mr"):
        strats = build_v4_strategies(_make_args(profile), "pessimistic")
        assert len(strats) == 1 and strats[0].strategy_id == profile
        rep = auditor.audit(strats[0])
        assert rep.passed and rep.total_checks == 8, f"{profile} failed: {[r for r in rep.results if not r.passed]}"


def test_feature_loader_causal_p5d_and_prev_nxt() -> None:
    rows = [
        {"date": f"2026-03-0{i}", "symbol": "004090", "high": c, "low": c, "close": c, "prev_close": c, "turnover": 10e9, "adto20": 10e9, "is_nxt_active": nxt}
        for i, (c, nxt) in enumerate([(100.0, True), (98.0, True), (95.0, False), (92.0, True), (90.0, False), (88.0, True), (999.0, False)], start=1)
    ]
    fp = DynamicFeatureProvider()
    pcs: dict[str, dict[str, float]] = {}
    p5d: dict[str, dict[str, float]] = {}
    pnxt: dict[str, dict[str, bool]] = {}
    populate_features_and_prev_closes(
        pd.DataFrame(rows), fp, pcs, prev_5d_ret_by_date=p5d, prev_nxt_active_by_date=pnxt
    )
    # 2026-03-07: close[t-1]=88, close[t-6]=100 -> -12.0%; is_nxt_active[t-1]=True
    assert p5d["2026-03-07"]["004090"] == pytest.approx(-12.0)
    assert pnxt["2026-03-07"]["004090"] is True
    # 2026-03-06: is_nxt_active[t-1]=False -> omitted from sparse True map
    assert pnxt.get("2026-03-06", {}).get("004090", False) is False


def test_backtest_premarket_screener_scans_strictly_before_0802() -> None:
    async def _run() -> None:
        d = date(2026, 3, 6)
        t0, t1, t2 = datetime(2026, 3, 6, 8, 0), datetime(2026, 3, 6, 8, 1), datetime(2026, 3, 6, 8, 2)
        day_idx = DayBarIndex(
            trade_date=d,
            dts=[t0, t1, t2],
            syms=["005930", "005930", "005930"],
            opens=[47_000.0, 46_800.0, 99_999.0],
            highs=[47_200.0, 47_100.0, 99_999.0],
            lows=[46_500.0, 46_400.0, 99_999.0],
            closes=[46_800.0, 46_900.0, 99_999.0],
            vols=[100, 100, 100],
            tos=[150_000_000.0, 120_000_000.0, 9_999_999_999.0],
            cum_tos=[0.0, 0.0, 0.0],
            is_pms=[True, True, True],
            sorted_minutes=[t0, t1, t2],
            minute_slices={t0: (0, 1), t1: (1, 2), t2: (2, 3)},
            market_open_time=time(9, 0),
            market_close_time=time(15, 30),
        )
        store = CurrentDayStore()
        store._date = d
        store._index = day_idx
        mdata = MagicMock()
        mdata.data_dir = "."

        async def _pcs(_d: date) -> dict[str, float]:
            return {"005930": 50_000.0}

        async def _feats(_d: date) -> dict[str, SymbolFeatures]:
            return {"005930": SymbolFeatures("005930", 0.04, 1e10, 50_000.0, is_nxt_eligible=True)}

        mdata.get_prev_closes = _pcs
        mdata.get_symbol_features = _feats
        screener = BacktestScreenerAdapter(store, mdata, data_dir=".")
        cands = await screener.scan_universe(t2, max_candidates=60)
        assert len(cands) == 1
        c = cands[0]
        assert c.day_open == 47_000.0 and c.current_price == 46_900.0
        assert c.turnover == 270_000_000.0 and c.is_nxt_eligible is True

    asyncio.run(_run())


def test_kis_market_data_prev_ks_trend_and_screeners() -> None:
    async def _run() -> None:
        # 22 prior trading days + 1 same-day row (must be ignored causally!)
        # Each day opens +1% above prior close -> expected prev_ks_trend == +0.01
        bars = []
        px = 2500.0
        for i in range(1, 23):
            op = px * 1.01
            bars.append({"stck_bsop_date": f"202611{i:02d}", "bstp_nmix_oprc": str(op), "bstp_nmix_prpr": str(op)})
            px = op
        bars.append({"stck_bsop_date": "20261123", "bstp_nmix_oprc": "9999.0", "bstp_nmix_prpr": "9999.0"})
        client = MagicMock()
        client.get_index_daily_bars.return_value = list(reversed(bars))
        km = KisMarketDataAdapter(feature_provider=MagicMock(), nxt_file=None, rest_client=client)
        sched = await km.get_session_schedule(date(2026, 11, 23))
        assert sched.prev_ks_trend == pytest.approx(0.01, rel=1e-4)

        # KisScreenerAdapter premarket NX scan (08:02, 4 price-band calls -> up to 120)
        # Gap-down rebounder ("000660" prdy_ctrt == -1.0) must NOT be dropped before quote check
        client.get_volume_rank.side_effect = [
            [{"mksc_shrn_iscd": "005930", "hts_kor_isnm": "삼성전자", "acml_tr_pbmn": "300000000", "prdy_ctrt": "-6.5"}],
            [{"mksc_shrn_iscd": "000660", "hts_kor_isnm": "SK하이닉스", "acml_tr_pbmn": "250000000", "prdy_ctrt": "-1.0"}],
            [], [],
        ]
        client.get_current_price.return_value = {
            "stck_oprc": "47000", "stck_hgpr": "47500", "stck_lwpr": "46500",
            "stck_prpr": "46800", "stck_sdpr": "50000", "acml_tr_pbmn": "320000000",
        }
        mdata = MagicMock()
        mdata.venue = MagicMock(is_nxt=MagicMock(side_effect=lambda s: s in {"005930", "000660"}))

        async def _feats(_d: date) -> dict[str, SymbolFeatures]:
            return {}

        mdata.get_symbol_features = _feats
        screener = KisScreenerAdapter(client=client, market_data=mdata, venue=mdata.venue)
        pm_cands = await screener.scan_universe(datetime(2026, 11, 23, 8, 2), max_candidates=120)
        assert [c.symbol for c in pm_cands] == ["005930", "000660"]
        assert pm_cands[0].is_nxt_eligible is True and pm_cands[0].turnover == 320_000_000.0

        # KisScreenerAdapter regular Top-100 KRX scan (09:02):
        # - skips NXT master AND feat.is_prev_nxt_active=True
        # - skips resolve_h60 (no 90d get_daily_bars) and skips 15d fallback if gap > -3.5%
        client.get_daily_bars.reset_mock()
        client.get_volume_rank.side_effect = [
            [
                {"mksc_shrn_iscd": "005930", "hts_kor_isnm": "삼성전자", "acml_tr_pbmn": "900000000", "prdy_ctrt": "-5.0"},
                {"mksc_shrn_iscd": "001230", "hts_kor_isnm": "전일NXT활성", "acml_tr_pbmn": "700000000", "prdy_ctrt": "-5.0"},
                {"mksc_shrn_iscd": "004090", "hts_kor_isnm": "한국석유", "acml_tr_pbmn": "500000000", "prdy_ctrt": "-5.0"},
            ],
            [], [], [],
        ]

        async def _feats_krx(_d: date) -> dict[str, SymbolFeatures]:
            return {
                "001230": SymbolFeatures("001230", 0.05, 1e10, 0.0, prev_5d_ret=-8.0, is_prev_nxt_active=True),
                "004090": SymbolFeatures("004090", 0.05, 1e10, 0.0, prev_5d_ret=-8.0, is_prev_nxt_active=False),
            }

        mdata.get_symbol_features = _feats_krx
        krx_cands = await screener.scan_universe(datetime(2026, 11, 23, 9, 2), max_candidates=100)
        assert [c.symbol for c in krx_cands] == ["004090"]
        assert krx_cands[0].turnover_rank == 3 and krx_cands[0].metadata["is_prev_nxt_active"] is False
        assert client.get_daily_bars.call_count == 0

        # Stale parquet (p5d == 0.0) with mild gap (49000 / 50000 = -2.0% > -3.5%) skips 15d fallback
        client.get_current_price.return_value = {
            "stck_oprc": "49000", "stck_hgpr": "49500", "stck_lwpr": "48500",
            "stck_prpr": "49200", "stck_sdpr": "50000", "acml_tr_pbmn": "500000000",
        }
        client.get_volume_rank.side_effect = [
            [{"mksc_shrn_iscd": "004090", "hts_kor_isnm": "한국석유", "acml_tr_pbmn": "500000000", "prdy_ctrt": "-1.6"}],
            [], [], [],
        ]
        mdata.get_symbol_features = _feats
        await screener.scan_universe(datetime(2026, 11, 23, 9, 2), max_candidates=100)
        assert client.get_daily_bars.call_count == 0

        # Transient get_index_daily_bars failure must NOT cache None permanently
        fail_client = MagicMock()
        fail_client.get_index_daily_bars.side_effect = [RuntimeError("boom"), list(reversed(bars))]
        km_retry = KisMarketDataAdapter(feature_provider=MagicMock(), nxt_file=None, rest_client=fail_client)
        sched1 = await km_retry.get_session_schedule(date(2026, 11, 23))
        sched2 = await km_retry.get_session_schedule(date(2026, 11, 23))
        assert sched1.prev_ks_trend is None
        assert sched2.prev_ks_trend == pytest.approx(0.01, rel=1e-4)

        # Post-holiday staleness check (2026-12-28 after Christmas 2026-12-25):
        # parquet max 2026-12-24 matches KIS index latest prior trading date 2026-12-24 -> NOT stale.
        hol_client = MagicMock()
        hol_client.get_index_daily_bars.return_value = [
            {"stck_bsop_date": "20261224", "bstp_nmix_oprc": "2600.0", "bstp_nmix_prpr": "2610.0"},
        ]
        km_hol = KisMarketDataAdapter(feature_provider=MagicMock(), nxt_file=None, rest_client=hol_client)
        km_hol._parquet_max_date = date(2026, 12, 24)
        assert km_hol._check_parquet_staleness(date(2026, 12, 28)) is False
        # Real staleness (on 2026-12-29 when 2026-12-28 traded) is still caught!
        hol_client.get_index_daily_bars.return_value = [
            {"stck_bsop_date": "20261228", "bstp_nmix_oprc": "2610.0", "bstp_nmix_prpr": "2620.0"},
        ]
        assert km_hol._check_parquet_staleness(date(2026, 12, 29)) is True

    asyncio.run(_run())


def test_cross_strategy_capital_block_for_both_tracks() -> None:
    async def _run() -> None:
        root_broker = BacktestBrokerAdapter(initial_capital=20_000_000.0)
        # Anchor holds full 10M overnight -> blocks nxt_pm_panic_mr at 08:02
        root_broker.positions["005930"] = Position("005930", 100, 50_000.0, 50_000.0, 50_000.0, 50_000.0, entry_dt=datetime(2026, 3, 4, 15, 20), strategy_id="anchor_overnight")
        root_broker.positions["000660"] = Position("000660", 50, 100_000.0, 100_000.0, 100_000.0, 100_000.0, entry_dt=datetime(2026, 3, 4, 15, 20), strategy_id="anchor_overnight")
        pm_strat = build_v4_strategies(_make_args("nxt_pm_panic_mr"), "pessimistic")[0]
        pm_strat.on_day_open(date(2026, 3, 5), session=SessionSchedule(date(2026, 3, 5)), cash=20_000_000.0)
        clock = MagicMock()
        clock.now.return_value = datetime(2026, 3, 5, 8, 2)
        pm_exec = OrderExecutor(pm_strat, ScopedBrokerAdapter(root_broker, "nxt_pm_panic_mr", drive_mtm=False), clock, DailyRiskGuard.for_strategy(pm_strat), audit_sink=MagicMock())
        sig_pm = EntrySignal(
            symbol="035420", dt=datetime(2026, 3, 5, 8, 2), trigger_price=100_000.0,
            collar_cap_price=100_200.0, reason="NXT_PM_PANIC_MR", order_type=OrderType.LIMIT,
            exchange="NXT", is_auction=False, strategy_id="nxt_pm_panic_mr",
            metadata={"slot_notional_override": 5_000_000.0},
        )
        await pm_exec.submit_entry_order("035420", None, sig_pm)
        assert root_broker.get_pending_orders() == []

        # open_panic_mr holds 10M at 09:02 -> blocks krx_open_panic_mr
        root_broker.positions.clear()
        root_broker.positions["004090"] = Position("004090", 500, 20_000.0, 20_000.0, 20_000.0, 20_000.0, entry_dt=datetime(2026, 3, 5, 9, 0), strategy_id="open_panic_mr")
        k_strat = build_v4_strategies(_make_args("krx_open_panic_mr"), "pessimistic")[0]
        k_strat.on_day_open(date(2026, 3, 5), session=SessionSchedule(date(2026, 3, 5), prev_ks_trend=0.01), cash=20_000_000.0)
        clock.now.return_value = datetime(2026, 3, 5, 9, 2)
        k_exec = OrderExecutor(k_strat, ScopedBrokerAdapter(root_broker, "krx_open_panic_mr", drive_mtm=False), clock, DailyRiskGuard.for_strategy(k_strat), audit_sink=MagicMock())
        sig_k = EntrySignal(
            symbol="024060", dt=datetime(2026, 3, 5, 9, 2), trigger_price=20_000.0,
            collar_cap_price=20_300.0, reason="KRX_OPEN_PANIC_MR", order_type=OrderType.MARKET,
            exchange="KRX", is_auction=False, strategy_id="krx_open_panic_mr",
            metadata={"slot_notional_override": 5_000_000.0},
        )
        await k_exec.submit_entry_order("024060", None, sig_k)
        assert root_broker.get_pending_orders() == []

        # 10M simple-interest cap on 20M account: anchor 5M + nxt_pm 5M blocks 2nd nxt_pm 5M pick
        root_broker = BacktestBrokerAdapter(initial_capital=20_000_000.0)
        root_broker.positions["005930"] = Position("005930", 100, 50_000.0, 50_000.0, 50_000.0, 50_000.0, entry_dt=datetime(2026, 3, 4, 15, 20), strategy_id="anchor_overnight")
        root_broker.positions["035420"] = Position("035420", 50, 100_000.0, 100_000.0, 100_000.0, 100_000.0, entry_dt=datetime(2026, 3, 5, 8, 2), strategy_id="nxt_pm_panic_mr")
        pm_strat2 = build_v4_strategies(_make_args("nxt_pm_panic_mr"), "pessimistic")[0]
        pm_strat2.on_day_open(date(2026, 3, 5), session=SessionSchedule(date(2026, 3, 5)), cash=20_000_000.0)
        clock.now.return_value = datetime(2026, 3, 5, 8, 2)
        pm_exec2 = OrderExecutor(pm_strat2, ScopedBrokerAdapter(root_broker, "nxt_pm_panic_mr", drive_mtm=False), clock, DailyRiskGuard.for_strategy(pm_strat2), audit_sink=MagicMock())
        sig_pm2 = EntrySignal(
            symbol="035720", dt=datetime(2026, 3, 5, 8, 2), trigger_price=100_000.0,
            collar_cap_price=100_200.0, reason="NXT_PM_PANIC_MR", order_type=OrderType.LIMIT,
            exchange="NXT", is_auction=False, strategy_id="nxt_pm_panic_mr",
            metadata={"slot_notional_override": 5_000_000.0},
        )
        await pm_exec2.submit_entry_order("035720", None, sig_pm2)
        assert root_broker.get_pending_orders() == []

        # BacktestBrokerAdapter(touch_limit_fills=True) LIMIT BUY rests when last_px == 0.0
        # and never fills above limit price on touch
        touch_broker = BacktestBrokerAdapter(initial_capital=10_000_000.0, touch_limit_fills=True)
        ev_rest = await touch_broker.submit_order(
            OrderRequest("035420", OrderSide.BUY, OrderType.LIMIT, 10, 100_200.0, created_at=datetime(2026, 3, 5, 8, 2), exchange="NXT")
        )
        assert ev_rest.status == OrderStatus.PENDING
        touch_broker.on_tick(TickEvent("035420", datetime(2026, 3, 5, 8, 2, 10), 100_500.0, 10))
        assert touch_broker.get_position("035420") is None
        touch_broker.on_tick(TickEvent("035420", datetime(2026, 3, 5, 8, 2, 20), 100_100.0, 10))
        pos = touch_broker.get_position("035420")
        assert pos is not None and pos.avg_price <= 100_200.0

        # Stale prior-day price in latest_prices must NOT trigger an immediate phantom BUY fill
        touch_broker.on_tick(TickEvent("039030", datetime(2026, 5, 1, 15, 20), 323_000.0, 10))
        ev_stale = await touch_broker.submit_order(
            OrderRequest("039030", OrderSide.BUY, OrderType.LIMIT, 10, 432_500.0, created_at=datetime(2026, 10, 15, 8, 2), exchange="NXT")
        )
        assert ev_stale.status == OrderStatus.PENDING
        assert touch_broker.get_position("039030") is None
        touch_broker.on_tick(TickEvent("039030", datetime(2026, 10, 15, 8, 2, 1), 431_500.0, 10))
        pos_stale = touch_broker.get_position("039030")
        assert pos_stale is not None and 431_500.0 <= pos_stale.avg_price <= 432_500.0

    asyncio.run(_run())
