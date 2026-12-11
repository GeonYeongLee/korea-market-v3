"""
Engine 2 (`E2_RSI_PB`): 5-Minute Trend-Aligned RSI(2) Pullback (09:54 ~ 14:39 ET).
Uncorrelated mean-reversion-in-trend alpha that fires ONLY on completed 5m bars when flat.
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

from v4.strategies.futures.nq_quad_alpha.base import EngineSignal, INqEngine
from v4.strategies.futures.nq_quad_alpha.features import BarFeatureSnapshot


class TrendPullbackRsiEngine(INqEngine):
    name: str = "E2_RSI_PB"
    requires_cooldown: bool = True

    def __init__(
        self,
        risk_usd: float = 750.0,
        max_daily_trades: int = 2,
        max_mnq_equiv: int = 15,
        start_time: str = "09:54",
        end_time: str = "14:39",
        eod_time: str = "14:55",
        rsi_threshold: float = 10.0,
        sl_atr_r: float = 0.20,
        tp_atr_r: float = 0.32,
        max_hold: int = 120,
    ) -> None:
        self.risk_usd = float(risk_usd)
        self.max_daily_trades = int(max_daily_trades)
        self.max_mnq_equiv = int(max_mnq_equiv)
        self.start_time = start_time
        self.end_time = end_time
        self.eod_time = eod_time
        self.rsi_threshold = rsi_threshold
        self.sl_atr_r = sl_atr_r
        self.tp_atr_r = tp_atr_r
        self.max_hold = max_hold

    def evaluate_vectorized(self, df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
        t = df["time_str"].values
        is5 = df["is_5m_close"].values.astype(bool)
        c = df["close"].values.astype(np.float64)
        atr = df["atr_5d"].values.astype(np.float64)
        sma20 = df["sma20_d"].values.astype(np.float64)
        ema50 = df["ema50_5m"].values.astype(np.float64)
        vwap = df["vwap_rth"].values.astype(np.float64)
        rsi2 = df["rsi2_5m"].values.astype(np.float64)

        in_win = is5 & (t >= self.start_time) & (t <= self.end_time) & (atr >= 15.0)
        sig_l = in_win & (c > sma20) & (c > ema50) & (c > vwap) & (rsi2 < self.rsi_threshold)
        sig_s = in_win & (c < sma20) & (c < ema50) & (c < vwap) & (rsi2 > (100.0 - self.rsi_threshold))
        return np.nan_to_num(sig_l, nan=False).astype(bool), np.nan_to_num(sig_s, nan=False).astype(bool)

    def build_params_for_bar(self, snap: BarFeatureSnapshot, direction: int) -> EngineSignal:
        atr = snap.atr_5d
        return EngineSignal(
            engine=self.name,
            direction=direction,
            sl_dist=atr * self.sl_atr_r,
            tp_dist=atr * self.tp_atr_r,
            max_hold=self.max_hold,
            eod_time=self.eod_time,
            allow_overnight=False,
            decay_start=None,
            decay_floor=1.0,
            risk_usd=self.risk_usd,
            max_mnq_equiv=self.max_mnq_equiv,
        )

    def evaluate_bar(self, snap: BarFeatureSnapshot) -> EngineSignal | None:
        if not snap.is_5m_close or snap.time_str < self.start_time or snap.time_str > self.end_time:
            return None
        if math.isnan(snap.atr_5d) or snap.atr_5d < 15.0:
            return None
        if any(math.isnan(x) for x in (snap.sma20_d, snap.ema50_5m, snap.vwap_rth, snap.rsi2_5m)):
            return None
        is_l = snap.close > snap.sma20_d and snap.close > snap.ema50_5m and snap.close > snap.vwap_rth and snap.rsi2_5m < self.rsi_threshold
        is_s = snap.close < snap.sma20_d and snap.close < snap.ema50_5m and snap.close < snap.vwap_rth and snap.rsi2_5m > (100.0 - self.rsi_threshold)
        if is_l and not is_s:
            return self.build_params_for_bar(snap, 1)
        if is_s and not is_l:
            return self.build_params_for_bar(snap, -1)
        return None
