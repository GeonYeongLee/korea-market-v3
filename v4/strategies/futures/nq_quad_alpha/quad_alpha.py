"""
NQ Quad-Alpha V1 Strategy Orchestrator.
Combines E1_ORB, E2_RSI_PB, E3_MOC, and E4_ON under a strict single-position-at-a-time relay.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import numpy as np
import pandas as pd

from v4.core.models.market import MinuteBar
from v4.core.models.order import (
    EntryIntent,
    FuturesAction,
    FuturesContext,
    HoldAction,
    OrderType,
    VectorizedSignalBatch,
)
from v4.core.ports.strategy import (
    IFuturesFeatureTracker,
    IFuturesStrategy,
    IVectorizedFuturesStrategy,
)
from v4.core.registry import StrategyRegistry
from v4.strategies.futures.nq_quad_alpha.am_orb import AmOrbEngine
from v4.strategies.futures.nq_quad_alpha.base import EngineSignal, INqEngine
from v4.strategies.futures.nq_quad_alpha.config import NqQuadConfig
from v4.strategies.futures.nq_quad_alpha.features import compute_causal_features
from v4.strategies.futures.nq_quad_alpha.moc_momentum import MocMomentumEngine
from v4.strategies.futures.nq_quad_alpha.overnight_drift import OvernightDriftEngine
from v4.strategies.futures.nq_quad_alpha.tracker import BarFeatureSnapshot, CausalFeatureTracker
from v4.strategies.futures.nq_quad_alpha.trend_pullback import TrendPullbackRsiEngine


def _intent_from_signal(sig: EngineSignal) -> EntryIntent:
    return EntryIntent(
        engine=sig.engine, direction=sig.direction, sl_dist=sig.sl_dist, tp_dist=sig.tp_dist,
        max_hold=sig.max_hold, eod_time=sig.eod_time, allow_overnight=sig.allow_overnight,
        decay_start=sig.decay_start, decay_floor=sig.decay_floor, risk_budget=sig.risk_usd,
        max_equiv=sig.max_mnq_equiv, order_type=OrderType.MARKET,
    )


class NqQuadAlphaStrategy(IFuturesStrategy, IVectorizedFuturesStrategy):
    """Assembles modular futures sub-engines with strict daily count, cooldown, and circuit breaker."""

    def __init__(
        self,
        config: NqQuadConfig | None = None,
        engines: Sequence[INqEngine] | None = None,
        name: str = "nq_quad_alpha_v1",
    ) -> None:
        self.cfg = config or NqQuadConfig()
        self.name = str(name)
        self.e1 = AmOrbEngine(
            risk_usd=self.cfg.e1.risk_usd,
            max_daily_trades=self.cfg.e1.max_daily_trades,
            max_mnq_equiv=self.cfg.e1.max_mnq_equiv,
        )
        self.e1.enabled = bool(self.cfg.e1.enabled)
        self.e2 = TrendPullbackRsiEngine(
            risk_usd=self.cfg.e2.risk_usd,
            max_daily_trades=self.cfg.e2.max_daily_trades,
            max_mnq_equiv=self.cfg.e2.max_mnq_equiv,
        )
        self.e2.enabled = bool(self.cfg.e2.enabled)
        self.e3 = MocMomentumEngine(
            risk_usd=self.cfg.e3.risk_usd,
            max_daily_trades=self.cfg.e3.max_daily_trades,
            max_mnq_equiv=self.cfg.e3.max_mnq_equiv,
            variant=self.cfg.moc_variant,
        )
        self.e3.enabled = bool(self.cfg.e3.enabled)
        self.e4 = OvernightDriftEngine(
            risk_usd=self.cfg.e4.risk_usd,
            max_daily_trades=self.cfg.e4.max_daily_trades,
            max_mnq_equiv=self.cfg.e4.max_mnq_equiv,
        )
        self.e4.enabled = bool(self.cfg.e4.enabled)
        self._engines: list[INqEngine] = list(engines) if engines is not None else [self.e1, self.e2, self.e3, self.e4]
        self._max_daily_trades: dict[str, int] = {e.name: int(getattr(e, "max_daily_trades", 1)) for e in self._engines}

    @property
    def engines(self) -> list[INqEngine]:
        return list(self._engines)

    def max_daily_trades_for(self, engine_name: str) -> int:
        return int(self._max_daily_trades.get(engine_name, 999))

    def evaluate_bar(
        self,
        snap: BarFeatureSnapshot,
        daily_counts: dict[str, int],
        bars_since_exit: int,
        daily_pnl: float,
        has_open_position: bool,
    ) -> EngineSignal | None:
        """Streaming point-in-time evaluation used by live runner & parity tests."""
        if has_open_position:
            return None
        if daily_pnl <= -self.cfg.daily_loss_limit_usd:
            return None

        for eng in self._engines:
            if not getattr(eng, "enabled", True):
                continue
            if daily_counts.get(eng.name, 0) >= getattr(eng, "max_daily_trades", 1):
                continue
            if getattr(eng, "requires_cooldown", False) and bars_since_exit < self.cfg.cooldown_bars:
                continue
            sig = eng.evaluate_bar(snap)
            if sig is not None:
                return sig


    # -- Core IFuturesStrategy contract ------------------------------------
    def create_tracker(self) -> IFuturesFeatureTracker:
        return CausalFeatureTracker()

    def on_bar_flat(self, bar: MinuteBar, snapshot: Any, ctx: FuturesContext) -> EntryIntent | None:
        if ctx.has_open_position or ctx.daily_pnl <= -self.cfg.daily_loss_limit_usd:
            return None
        sig = self.evaluate_bar(snapshot, ctx.daily_counts, ctx.bars_since_exit, ctx.daily_pnl, False)
        return _intent_from_signal(sig) if sig is not None else None

    def on_bar_position(self, bar: MinuteBar, snapshot: Any, position: Any, ctx: FuturesContext) -> FuturesAction:
        return HoldAction(reason="")

    # -- Core IVectorizedFuturesStrategy contract --------------------------
    def prepare_features(self, df: Any) -> Any:
        return compute_causal_features(df)

    def evaluate_vectorized(self, feat_df: Any) -> VectorizedSignalBatch:
        indices: list[int] = []
        intents: list[EntryIntent] = []
        feat = feat_df
        for eng in self._engines:
            if not getattr(eng, "enabled", True):
                continue
            sig_l, sig_s = eng.evaluate_vectorized(feat)
            idxs = np.where(np.asarray(sig_l) ^ np.asarray(sig_s))[0]
            for i in idxs:
                snap = _snapshot_from_row(feat, int(i))
                direction = 1 if bool(sig_l[i]) else -1
                intents.append(_intent_from_signal(eng.build_params_for_bar(snap, direction)))
                indices.append(int(i))
        order = np.argsort(indices) if indices else np.empty(0, dtype=int)
        return VectorizedSignalBatch(
            indices=tuple(int(indices[i]) for i in order),
            intents=tuple(intents[i] for i in order),
            metadata={"strategy": self.name, "profile": self.cfg.profile},
        )


def _snapshot_from_row(feat: pd.DataFrame, idx: int) -> BarFeatureSnapshot:
    return BarFeatureSnapshot(
        ts_utc=pd.Timestamp(feat.index[idx]), time_et=pd.Timestamp(feat["time_et"].values[idx]),
        cme_date=str(feat["cme_date"].values[idx]), date_et=str(feat["date_et"].values[idx]),
        time_str=str(feat["time_str"].values[idx]), dow_cme=int(feat["dow_cme"].values[idx]),
        open=float(feat["open"].values[idx]), high=float(feat["high"].values[idx]),
        low=float(feat["low"].values[idx]), close=float(feat["close"].values[idx]),
        volume=float(feat["volume"].values[idx]), tr_1d=float(feat["tr_1d"].values[idx]),
        atr_5d=float(feat["atr_5d"].values[idx]), atr_14d=float(feat["atr_14d"].values[idx]),
        sma20_d=float(feat["sma20_d"].values[idx]), mid_open=float(feat["mid_open"].values[idx]),
        vwap_mid=float(feat["vwap_mid"].values[idx]), rth_open=float(feat["rth_open"].values[idx]),
        vwap_rth=float(feat["vwap_rth"].values[idx]), open15_high=float(feat["open15_high"].values[idx]),
        open15_low=float(feat["open15_low"].values[idx]), p_1429=float(feat["p_1429"].values[idx]),
        vol_ratio=float(feat["vol_ratio"].values[idx]), bull_strength=float(feat["bull_strength"].values[idx]),
        bear_strength=float(feat["bear_strength"].values[idx]), is_5m_close=bool(feat["is_5m_close"].values[idx]),
        rsi2_5m=float(feat["rsi2_5m"].values[idx]), ema50_5m=float(feat["ema50_5m"].values[idx]),
    )


def build_nq_quad_alpha(config: NqQuadConfig | None = None, **kwargs: Any) -> NqQuadAlphaStrategy:
    if config is None and kwargs:
        config = NqQuadConfig(**kwargs)
    return NqQuadAlphaStrategy(config)


StrategyRegistry.register("nq_quad_alpha", build_nq_quad_alpha)
