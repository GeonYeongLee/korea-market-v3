"""
Engine 3 (`E3_MOC`): Institutional Last-Hour MOC Momentum (15:00 -> 15:54 ET).
Captures institutional rebalancing & leveraged ETF gamma flows into the cash close.
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

from v4.strategies.futures.nq_quad_alpha.base import EngineSignal, INqEngine
from v4.strategies.futures.nq_quad_alpha.features import BarFeatureSnapshot


class MocMomentumEngine(INqEngine):
    name: str = "E3_MOC"

    def __init__(
        self,
        risk_usd: float = 1250.0,
        max_daily_trades: int = 1,
        max_mnq_equiv: int = 15,
        entry_time: str = "15:00",
        eod_time: str = "15:54",
        variant: str = "open_and_1430",  # 'open_and_1430' | 'open_1500'
        sl_atr_r: float = 0.18,
        tp_atr_r: float = 0.50,
        max_hold: int = 56,
    ) -> None:
        self.risk_usd = float(risk_usd)
        self.max_daily_trades = int(max_daily_trades)
        self.max_mnq_equiv = int(max_mnq_equiv)
        self.entry_time = entry_time
        self.eod_time = eod_time
        self.variant = variant
        self.sl_atr_r = sl_atr_r
        self.tp_atr_r = tp_atr_r
        self.max_hold = max_hold

    def evaluate_vectorized(self, df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
        t = df["time_str"].values
        c = df["close"].values.astype(np.float64)
        atr = df["atr_5d"].values.astype(np.float64)
        rth_open = df["rth_open"].values.astype(np.float64)
        vwap = df["vwap_rth"].values.astype(np.float64)
        p1429 = df["p_1429"].values.astype(np.float64)

        at_entry = (t == self.entry_time) & (atr >= 15.0)
        r_open = (c - rth_open) / np.where(rth_open > 0, rth_open, np.nan)
        if self.variant == "open_and_1430":
            r_1430 = (c - p1429) / np.where(atr > 0, atr, np.nan)
            sig_l = at_entry & (r_open >= 0.0020) & (r_1430 >= 0.04) & (c > vwap)
            sig_s = at_entry & (r_open <= -0.0020) & (r_1430 <= -0.04) & (c < vwap)
        else:
            sig_l = at_entry & (r_open >= 0.0025) & (c > vwap)
            sig_s = at_entry & (r_open <= -0.0025) & (c < vwap)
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
        if snap.time_str != self.entry_time:
            return None
        if math.isnan(snap.atr_5d) or snap.atr_5d < 15.0 or math.isnan(snap.rth_open) or snap.rth_open <= 0.0 or math.isnan(snap.vwap_rth):
            return None
        r_open = (snap.close - snap.rth_open) / snap.rth_open
        if self.variant == "open_and_1430":
            if math.isnan(snap.p_1429):
                return None
            r_1430 = (snap.close - snap.p_1429) / snap.atr_5d
            is_l = r_open >= 0.0020 and r_1430 >= 0.04 and snap.close > snap.vwap_rth
            is_s = r_open <= -0.0020 and r_1430 <= -0.04 and snap.close < snap.vwap_rth
        else:
            is_l = r_open >= 0.0025 and snap.close > snap.vwap_rth
            is_s = r_open <= -0.0025 and snap.close < snap.vwap_rth
        if is_l and not is_s:
            return self.build_params_for_bar(snap, 1)
        if is_s and not is_l:
            return self.build_params_for_bar(snap, -1)
        return None
