"""
Engine 1 (`E1_ORB`): AM Opening Range Momentum (09:45 ~ 11:15 ET).
Strictly causal: `open15_high`/`open15_low` are NaN before 09:45 ET, uses CME-session ATR(5).
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

from v4.strategies.futures.nq_quad_alpha.base import EngineSignal, INqEngine
from v4.strategies.futures.nq_quad_alpha.features import BarFeatureSnapshot


class AmOrbEngine(INqEngine):
    name: str = "E1_ORB"
    requires_cooldown: bool = True

    def __init__(
        self,
        risk_usd: float = 900.0,
        max_daily_trades: int = 2,
        max_mnq_equiv: int = 15,
        start_time: str = "09:45",
        end_time: str = "11:15",
        eod_time: str = "14:50",
        vol_floor_pct: float = 0.0085,
        orb_cap_ratio: float = 0.54,
        body_pct: float = 0.80,
        sl_atr_r: float = 0.12,
        short_sl_mult: float = 1.05,
        decay_start_min: int = 50,
        decay_floor_pct: float = 0.55,
        max_hold: int = 120,
    ) -> None:
        self.risk_usd = float(risk_usd)
        self.max_daily_trades = int(max_daily_trades)
        self.max_mnq_equiv = int(max_mnq_equiv)
        self.start_time = start_time
        self.end_time = end_time
        self.eod_time = eod_time
        self.vol_floor_pct = vol_floor_pct
        self.orb_cap_ratio = orb_cap_ratio
        self.body_pct = body_pct
        self.sl_atr_r = sl_atr_r
        self.short_sl_mult = short_sl_mult
        self.decay_start_min = decay_start_min
        self.decay_floor_pct = decay_floor_pct
        self.max_hold = max_hold

    def evaluate_vectorized(self, df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
        t = df["time_str"].values
        c = df["close"].values.astype(np.float64)
        atr = df["atr_5d"].values.astype(np.float64)
        o15_h = df["open15_high"].values.astype(np.float64)
        o15_l = df["open15_low"].values.astype(np.float64)
        vwap = df["vwap_mid"].values.astype(np.float64)
        mid_open = df["mid_open"].values.astype(np.float64)
        vr = df["vol_ratio"].values.astype(np.float64)
        bull = df["bull_strength"].values.astype(np.float64)
        bear = df["bear_strength"].values.astype(np.float64)

        in_win = (t >= self.start_time) & (t <= self.end_time)
        v_ok = (atr >= 15.0) & ((atr / np.where(c > 0, c, np.nan)) >= self.vol_floor_pct)
        orb_r = (o15_h - o15_l) / np.where(atr > 0, atr, np.nan)
        orb_ok = orb_r <= self.orb_cap_ratio
        buf = np.maximum(0.50, np.round((atr * 0.008) / 0.25) * 0.25)

        req_v_l = np.where((c - o15_h) <= atr * 0.08, 1.15, 1.30)
        req_v_s = np.where((o15_l - c) <= atr * 0.08, 1.15, 1.30)

        sig_l = (
            in_win & v_ok & orb_ok
            & (c >= o15_h + buf)
            & (bull >= self.body_pct)
            & (c > vwap) & (c > mid_open)
            & (vr >= req_v_l)
        )
        sig_s = (
            in_win & v_ok & orb_ok
            & (c <= o15_l - buf)
            & (bear >= self.body_pct)
            & (c < vwap) & (c < mid_open)
            & (vr >= req_v_s)
        )
        return np.nan_to_num(sig_l, nan=False).astype(bool), np.nan_to_num(sig_s, nan=False).astype(bool)

    def build_params_for_bar(self, snap: BarFeatureSnapshot, direction: int) -> EngineSignal:
        atr = snap.atr_5d
        orb_r = (snap.open15_high - snap.open15_low) / atr if (atr > 0 and not math.isnan(snap.open15_high)) else 0.25
        if math.isnan(orb_r):
            orb_r = 0.25
        v_eff = min(max(snap.vol_ratio if not math.isnan(snap.vol_ratio) else 1.5, 1.0), 5.0)
        h1_tp = 0.40 + 0.25 / (1.0 + math.exp(10.0 * (orb_r - 0.22)))
        tp_mult = float(np.clip(h1_tp * ((v_eff / 1.25) ** 0.20), 0.40, 0.70))
        if direction < 0:
            tp_mult += 0.05
        sl_dist = atr * self.sl_atr_r * (self.short_sl_mult if direction < 0 else 1.0)
        tp_dist = atr * tp_mult
        return EngineSignal(
            engine=self.name,
            direction=direction,
            sl_dist=sl_dist,
            tp_dist=tp_dist,
            max_hold=self.max_hold,
            eod_time=self.eod_time,
            allow_overnight=False,
            decay_start=self.decay_start_min,
            decay_floor=self.decay_floor_pct,
            risk_usd=self.risk_usd,
            max_mnq_equiv=self.max_mnq_equiv,
        )

    def evaluate_bar(self, snap: BarFeatureSnapshot) -> EngineSignal | None:
        if snap.time_str < self.start_time or snap.time_str > self.end_time:
            return None
        atr = snap.atr_5d
        if math.isnan(atr) or atr < 15.0 or snap.close <= 0.0:
            return None
        if (atr / snap.close) < self.vol_floor_pct:
            return None
        if math.isnan(snap.open15_high) or math.isnan(snap.open15_low) or math.isnan(snap.vwap_mid) or math.isnan(snap.mid_open) or math.isnan(snap.vol_ratio):
            return None
        orb_r = (snap.open15_high - snap.open15_low) / atr
        if orb_r > self.orb_cap_ratio:
            return None
        buf = max(0.50, round((atr * 0.008) / 0.25) * 0.25)
        is_l = (
            snap.close >= snap.open15_high + buf
            and snap.bull_strength >= self.body_pct
            and snap.close > snap.vwap_mid
            and snap.close > snap.mid_open
            and snap.vol_ratio >= (1.15 if (snap.close - snap.open15_high) <= atr * 0.08 else 1.30)
        )
        is_s = (
            snap.close <= snap.open15_low - buf
            and snap.bear_strength >= self.body_pct
            and snap.close < snap.vwap_mid
            and snap.close < snap.mid_open
            and snap.vol_ratio >= (1.15 if (snap.open15_low - snap.close) <= atr * 0.08 else 1.30)
        )
        if is_l and not is_s:
            return self.build_params_for_bar(snap, 1)
        if is_s and not is_l:
            return self.build_params_for_bar(snap, -1)
        return None
