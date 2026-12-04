"""
Unit & Integration Tests for NQ Quad-Alpha V1 Core:
- CME 18:00 ET rollover & Sunday stub exclusion
- Pre-09:45 ORB & Pre-14:30 MOC NaN isolation
- 0.25pt CME tick rounding & discrete NQ/MNQ allocation
- Vectorized vs Streaming signal parity
- FuturesBacktestBroker bidirectional LONG/SHORT, margin reservation, Dual-Bounds & Circuit Breaker
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from audit.nq_verifier import _build_synthetic_cme_df
from v4.models import OrderRequest, OrderSide, OrderStatus, OrderType
from v4.nq.broker import FuturesBacktestBroker
from v4.nq.data_loader import CausalFeatureTracker, compute_causal_features
from v4.nq.models import NqQuadConfig, allocate_nq_mnq_contracts, round_cme_tick
from v4.nq.strategies import NqQuadAlphaStrategy
from v4.risk import DailyRiskGuard


def test_nq_profile_factory_and_risk_scale():
    dc = NqQuadConfig.from_profile("dual_core", risk_scale=0.5)
    assert dc.profile == "dual_core"
    assert dc.min_mnq_equiv == 1
    assert dc.daily_loss_limit_usd == 1100.0
    assert dc.e1.enabled is True and dc.e1.risk_usd == 550.0
    assert dc.e2.enabled is False and dc.e3.enabled is False
    assert dc.e4.enabled is True and dc.e4.risk_usd == 625.0

    qa = NqQuadConfig.from_profile("quad_alpha", risk_scale=1.0)
    assert qa.profile == "quad_alpha"
    assert qa.min_mnq_equiv == 2
    assert all(e.enabled for e in (qa.e1, qa.e2, qa.e3, qa.e4))


def test_cme_tick_rounding_and_allocation():
    assert round_cme_tick(21000.10, side="BUY") == 21000.25
    assert round_cme_tick(21000.10, side="SELL") == 21000.00
    assert round_cme_tick(21000.25, side="BUY") == 21000.25

    alloc_hybrid = allocate_nq_mnq_contracts(risk_usd=1250.0, sl_distance_pts=25.0, max_mnq_equiv=15)
    assert alloc_hybrid.total_mnq_equiv == 15
    assert alloc_hybrid.nq_contracts == 1
    assert alloc_hybrid.mnq_contracts == 5
    assert alloc_hybrid.effective_point_value == 30.0
    assert alloc_hybrid.initial_margin_required == 30_000.0

    alloc_mnq = allocate_nq_mnq_contracts(risk_usd=1250.0, sl_distance_pts=25.0, max_mnq_equiv=15, mnq_only=True)
    assert alloc_mnq.nq_contracts == 0
    assert alloc_mnq.mnq_contracts == 15
    assert alloc_mnq.effective_point_value == 30.0


def test_causal_features_masking_and_streaming_parity():
    df = _build_synthetic_cme_df(num_days=25)
    feat = compute_causal_features(df)

    assert feat.loc[feat["time_str"] < "09:45", ["open15_high", "open15_low"]].isna().all().all()
    assert feat.loc[feat["time_str"] < "09:30", ["rth_open", "vwap_rth"]].isna().all().all()
    assert feat.loc[feat["time_str"] < "14:30", "p_1429"].isna().all()
    night_mask = feat["time_str"] >= "18:00"
    if night_mask.any():
        assert feat.loc[night_mask, ["open15_high", "open15_low", "rth_open", "vwap_rth", "p_1429"]].isna().all().all()

    # Sunday 18:00 ET must roll into Monday's cme_date (dow_cme == 0)
    sun_bars = feat[feat["time_et"].dt.weekday == 6]
    assert len(sun_bars) > 0
    assert (sun_bars["dow_cme"] == 0).all()

    tracker = CausalFeatureTracker()
    snaps = [
        tracker.update(ts, o, h, l, c, v)
        for ts, o, h, l, c, v in zip(df.index, df["open"], df["high"], df["low"], df["close"], df["volume"])
    ]
    strat = NqQuadAlphaStrategy()
    for eng in strat.engines:
        vl, vs = eng.evaluate_vectorized(feat)
        sl = np.array([(s := eng.evaluate_bar(sn)) is not None and s.direction == 1 for sn in snaps], dtype=bool)
        ss = np.array([(s := eng.evaluate_bar(sn)) is not None and s.direction == -1 for sn in snaps], dtype=bool)
        assert int((vl != sl).sum()) == 0, f"Long parity mismatch in {eng.name}"
        assert int((vs != ss).sum()) == 0, f"Short parity mismatch in {eng.name}"

    # Verify exact parity across a <100-bar holiday stub session injected between full sessions
    df_stub = df.copy()
    cme_d = pd.to_datetime(
        np.where(df_stub["time_et"].dt.hour >= 18, (df_stub["time_et"] + pd.Timedelta(days=1)).dt.date, df_stub["time_et"].dt.date)
    ).strftime("%Y-%m-%d")
    target_dates = sorted(np.unique(cme_d))
    stub_day = target_dates[15]
    in_stub = cme_d == stub_day
    df_stub = df_stub.loc[~(in_stub & (np.cumsum(in_stub) > 25))].copy()
    feat_stub = compute_causal_features(df_stub)
    tr_stub = CausalFeatureTracker()
    snaps_stub = [
        tr_stub.update(ts, o, h, l, c, v)
        for ts, o, h, l, c, v in zip(df_stub.index, df_stub["open"], df_stub["high"], df_stub["low"], df_stub["close"], df_stub["volume"])
    ]
    vec_atr5 = feat_stub["atr_5d"].values
    str_atr5 = np.array([s.atr_5d for s in snaps_stub], dtype=np.float64)
    assert np.allclose(np.nan_to_num(vec_atr5, nan=-1.0), np.nan_to_num(str_atr5, nan=-1.0))


def test_futures_broker_bidirectional_short_and_margin():
    async def _run():
        broker = FuturesBacktestBroker(initial_capital=50_000.0, point_value=2.0, commission_per_side=0.62, initial_margin_per_contract=2_000.0)
        dt1 = datetime(2025, 2, 3, 10, 0, tzinfo=timezone.utc)
        dt2 = datetime(2025, 2, 3, 10, 15, tzinfo=timezone.utc)

        # Open SHORT 5 MNQ at 21000.00 -> 1 tick adverse slip = 20999.75
        ev_open = await broker.submit_order(OrderRequest(
            symbol="MNQ", side=OrderSide.SELL, order_type=OrderType.MARKET,
            quantity=5, price=21000.0, tag="ENTRY_E1", created_at=dt1,
            asset_class="US_FUTURE", is_entry=True, reduce_only=False,
        ))
        assert ev_open.status == OrderStatus.FILLED
        assert ev_open.filled_price == 20999.75
        pos = broker.get_position("MNQ")
        assert pos is not None and pos.direction == -1 and pos.quantity == 5

        # Excess margin rejection (> 25 MNQ on $50k)
        ev_rej = await broker.submit_order(OrderRequest(
            symbol="NQ_EXTRA", side=OrderSide.BUY, order_type=OrderType.MARKET,
            quantity=30, price=21000.0, created_at=dt1, asset_class="US_FUTURE",
        ))
        assert ev_rej.status == OrderStatus.REJECTED

        # Close SHORT via passive LIMIT BUY at 20950.00
        ev_close = await broker.submit_order(OrderRequest(
            symbol="MNQ", side=OrderSide.BUY, order_type=OrderType.LIMIT,
            quantity=5, price=20950.0, tag="LIMIT_TP", created_at=dt2,
            asset_class="US_FUTURE", is_entry=False, reduce_only=True,
        ))
        assert ev_close.status == OrderStatus.FILLED
        assert ev_close.filled_price == 20950.0
        # Gross: (20999.75 - 20950.00) * 5 * 2.0 = +497.50, RT comm = 5 * 1.24 = 6.20 -> net = 491.30
        assert abs(ev_close.net_pnl - 491.30) < 1e-6
        assert broker.get_position("MNQ") is None

    asyncio.run(_run())


def test_risk_guard_futures_short_entry_blocked_and_exit_allowed():
    guard = DailyRiskGuard(max_daily_loss=2200.0, max_consecutive_losses=999)
    guard.on_day_open(datetime(2025, 2, 3).date())
    guard.on_trade_completed(-2250.0)
    bal = FuturesBacktestBroker(initial_capital=50_000.0).get_balance()

    short_entry = OrderRequest(
        symbol="MNQ", side=OrderSide.SELL, order_type=OrderType.MARKET,
        quantity=5, asset_class="US_FUTURE", is_entry=True, reduce_only=False,
    )
    short_cover = OrderRequest(
        symbol="MNQ", side=OrderSide.BUY, order_type=OrderType.MARKET,
        quantity=5, asset_class="US_FUTURE", is_entry=False, reduce_only=True,
    )
    assert guard.is_circuit_broken
    assert not guard.validate_order(short_entry, bal)
    assert guard.validate_order(short_cover, bal)
