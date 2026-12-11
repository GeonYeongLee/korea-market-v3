"""
Engine 4 (`E4_ON`): Mon-Thu Pre-Macro Overnight Anchor Drift (15:55 -> next 08:25 ET).
Strictly avoids Friday weekend gap risk (dow_cme < 4) and exits 5 mins before 08:30 ET macro bombs.
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

from v4.strategies.futures.nq_quad_alpha.base import EngineSignal, INqEngine
from v4.strategies.futures.nq_quad_alpha.features import BarFeatureSnapshot


class OvernightDriftEngine(INqEngine):
    name: str = "E4_ON"

    def __init__(
        self,
        risk_usd: float = 1250.0,
        max_daily_trades: int = 1,
        max_mnq_equiv: int = 12,
        entry_time: str = "15:55",
        exit_time: str = "08:25",
        sl_atr_r: float = 0.45,
        tp_atr_r: float = 0.90,
        max_hold: int = 1100,
    ) -> None:
        self.risk_usd = float(risk_usd)
        self.max_daily_trades = int(max_daily_trades)
        self.max_mnq_equiv = int(max_mnq_equiv)
        self.entry_time = entry_time
        self.exit_time = exit_time
        self.sl_atr_r = sl_atr_r
        self.tp_atr_r = tp_atr_r
        self.max_hold = max_hold

    def evaluate_vectorized(self, df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
        t = df["time_str"].values
        dow = df["dow_cme"].values
        c = df["close"].values.astype(np.float64)
        atr14 = df["atr_14d"].values.astype(np.float64)
        sma20 = df["sma20_d"].values.astype(np.float64)

        sig_l = (t == self.entry_time) & (dow < 4) & (atr14 >= 15.0) & (c > sma20)
        sig_s = np.zeros(len(df), dtype=bool)
        return np.nan_to_num(sig_l, nan=False).astype(bool), sig_s

    def build_params_for_bar(self, snap: BarFeatureSnapshot, direction: int) -> EngineSignal:
        atr14 = snap.atr_14d
        return EngineSignal(
            engine=self.name,
            direction=1,
            sl_dist=atr14 * self.sl_atr_r,
            tp_dist=atr14 * self.tp_atr_r,
            max_hold=self.max_hold,
            eod_time=self.exit_time,
            allow_overnight=True,
            decay_start=None,
            decay_floor=1.0,
            risk_usd=self.risk_usd,
            max_mnq_equiv=self.max_mnq_equiv,
        )

    def evaluate_bar(self, snap: BarFeatureSnapshot) -> EngineSignal | None:
        if snap.time_str != self.entry_time or snap.dow_cme >= 4:
            return None
        if math.isnan(snap.atr_14d) or snap.atr_14d < 15.0 or math.isnan(snap.sma20_d):
            return None
        if snap.close > snap.sma20_d:
            return self.build_params_for_bar(snap, 1)
        return None
