"""Streaming causal feature tracker (moved from legacy data_loader)."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from datetime import timedelta

import numpy as np
import pandas as pd

from v4.core.models.market import MinuteBar
from v4.core.ports.strategy import IFuturesFeatureTracker


@dataclass(slots=True)
class BarFeatureSnapshot:
    ts_utc: pd.Timestamp
    time_et: pd.Timestamp
    cme_date: str
    date_et: str
    time_str: str
    dow_cme: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    tr_1d: float
    atr_5d: float
    atr_14d: float
    sma20_d: float
    mid_open: float
    vwap_mid: float
    rth_open: float
    vwap_rth: float
    open15_high: float
    open15_low: float
    p_1429: float
    vol_ratio: float
    bull_strength: float
    bear_strength: float
    is_5m_close: bool
    rsi2_5m: float
    ema50_5m: float


class CausalFeatureTracker(IFuturesFeatureTracker):
    """Bar-by-bar causal tracker with parity to compute_causal_features."""

    def __init__(self) -> None:
        self._cur_cme_date: str | None = None
        self._sess_high: float = -np.inf
        self._sess_low: float = np.inf
        self._sess_close: float = np.nan
        self._sess_bars: int = 0
        self._prev_full_close: float = np.nan
        self._tr_hist: deque[float] = deque(maxlen=14)
        self._close_hist: deque[float] = deque(maxlen=20)
        self._tr_1d: float = np.nan
        self._atr_5d: float = np.nan
        self._atr_14d: float = np.nan
        self._sma20_d: float = np.nan
        self._cur_date_et: str | None = None
        self._mid_open: float = np.nan
        self._mid_tpv: float = 0.0
        self._mid_v: float = 0.0
        self._rth_open: float = np.nan
        self._rth_tpv: float = 0.0
        self._rth_v: float = 0.0
        self._o15_high: float = np.nan
        self._o15_low: float = np.nan
        self._p1429: float = np.nan
        self._vol_hist: deque[float] = deque(maxlen=20)
        self._cur_5m_end: pd.Timestamp | None = None
        self._cur_5m_close: float = np.nan
        self._prev_5m_close: float | None = None
        self._au2: float = 0.0
        self._ad2: float = 0.0
        self._ema50_5m: float = np.nan
        self._5m_initialized: bool = False

    def reset(self) -> None:
        self.__init__()

    def _roll_cme_session(self, new_cme_date: str) -> None:
        if self._cur_cme_date is not None and self._sess_bars >= 100:
            prev_c = self._prev_full_close
            if np.isnan(prev_c):
                tr = self._sess_high - self._sess_low
            else:
                tr = max(self._sess_high - self._sess_low, abs(self._sess_high - prev_c), abs(self._sess_low - prev_c))
            self._tr_hist.append(tr)
            self._close_hist.append(self._sess_close)
            self._prev_full_close = self._sess_close
            self._tr_1d = tr
            self._atr_5d = float(np.mean(list(self._tr_hist)[-5:])) if len(self._tr_hist) >= 3 else np.nan
            self._atr_14d = float(np.mean(self._tr_hist)) if len(self._tr_hist) >= 5 else np.nan
            self._sma20_d = float(np.mean(self._close_hist)) if len(self._close_hist) >= 10 else np.nan
        self._cur_cme_date = new_cme_date
        self._sess_high = -np.inf
        self._sess_low = np.inf
        self._sess_close = np.nan
        self._sess_bars = 0
        self._rth_open = np.nan
        self._rth_tpv = 0.0
        self._rth_v = 0.0
        self._o15_high = np.nan
        self._o15_low = np.nan
        self._p1429 = np.nan

    def _commit_5m_close(self, c5: float) -> float:
        if not self._5m_initialized:
            self._prev_5m_close = c5
            self._au2 = 0.0
            self._ad2 = 0.0
            self._ema50_5m = c5
            self._5m_initialized = True
        else:
            dc = c5 - float(self._prev_5m_close)
            up = dc if dc > 0 else 0.0
            dn = -dc if dc < 0 else 0.0
            self._au2 = 0.5 * up + 0.5 * self._au2
            self._ad2 = 0.5 * dn + 0.5 * self._ad2
            alpha = 2.0 / 51.0
            self._ema50_5m = alpha * c5 + (1.0 - alpha) * self._ema50_5m
            self._prev_5m_close = c5
        denom = self._ad2 if self._ad2 > 1e-9 else 1e-9
        return 100.0 - 100.0 / (1.0 + self._au2 / denom)


    def update(self, bar: MinuteBar) -> BarFeatureSnapshot:
        return self.update_values(bar.dt, bar.open, bar.high, bar.low, bar.close, float(bar.volume))

    def update_values(self, ts_utc, open_p: float, high_p: float, low_p: float, close_p: float, volume: float) -> BarFeatureSnapshot:
        ts_utc = pd.Timestamp(ts_utc)
        if ts_utc.tzinfo is None:
            ts_utc = ts_utc.tz_localize("UTC")
        time_et = ts_utc.tz_convert("US/Eastern")
        date_et = time_et.strftime("%Y-%m-%d")
        time_str = time_et.strftime("%H:%M")
        cme_dt = (time_et + timedelta(days=1)).date() if time_et.hour >= 18 else time_et.date()
        cme_date = cme_dt.strftime("%Y-%m-%d")
        dow_cme = cme_dt.weekday()
        if cme_date != self._cur_cme_date:
            self._roll_cme_session(cme_date)
        if date_et != self._cur_date_et:
            self._cur_date_et = date_et
            self._mid_open = open_p
            self._mid_tpv = 0.0
            self._mid_v = 0.0
        self._sess_high = max(self._sess_high, high_p)
        self._sess_low = min(self._sess_low, low_p)
        self._sess_close = close_p
        self._sess_bars += 1
        tp = (high_p + low_p + close_p) / 3.0
        self._mid_tpv += tp * volume
        self._mid_v += volume
        vwap_mid = (self._mid_tpv / self._mid_v) if self._mid_v > 0 else np.nan
        if "09:30" <= time_str < "16:00":
            if np.isnan(self._rth_open):
                self._rth_open = open_p
            self._rth_tpv += tp * volume
            self._rth_v += volume
        rth_open = self._rth_open if time_str >= "09:30" else np.nan
        vwap_rth = (self._rth_tpv / self._rth_v) if (time_str >= "09:30" and self._rth_v > 0) else np.nan
        if "09:30" <= time_str < "09:45":
            self._o15_high = high_p if np.isnan(self._o15_high) else max(self._o15_high, high_p)
            self._o15_low = low_p if np.isnan(self._o15_low) else min(self._o15_low, low_p)
        o15_h = self._o15_high if time_str >= "09:45" else np.nan
        o15_l = self._o15_low if time_str >= "09:45" else np.nan
        if time_str == "14:29":
            self._p1429 = close_p
        p_1429 = self._p1429 if time_str >= "14:30" else np.nan
        self._vol_hist.append(volume)
        if len(self._vol_hist) >= 5:
            v_sma = float(np.mean(self._vol_hist))
            vol_ratio = (volume / v_sma) if v_sma > 0 else np.nan
        else:
            vol_ratio = np.nan
        rng = max(high_p - low_p, 1e-6)
        bull_str = (close_p - low_p) / rng
        bear_str = (high_p - close_p) / rng
        bucket_end = ts_utc.floor("5min") + pd.Timedelta(minutes=5)
        if self._cur_5m_end is not None and bucket_end > self._cur_5m_end:
            self._commit_5m_close(self._cur_5m_close)
            self._cur_5m_end = None
        self._cur_5m_end = bucket_end
        self._cur_5m_close = close_p
        is_5m_close = (ts_utc + pd.Timedelta(minutes=1)) == bucket_end
        if is_5m_close:
            rsi2_val = self._commit_5m_close(self._cur_5m_close)
            ema50_val = self._ema50_5m
            self._cur_5m_end = None
        else:
            rsi2_val = np.nan
            ema50_val = np.nan
        return BarFeatureSnapshot(
            ts_utc=ts_utc, time_et=time_et, cme_date=cme_date, date_et=date_et,
            time_str=time_str, dow_cme=dow_cme, open=open_p, high=high_p,
            low=low_p, close=close_p, volume=volume,
            tr_1d=self._tr_1d, atr_5d=self._atr_5d, atr_14d=self._atr_14d, sma20_d=self._sma20_d,
            mid_open=self._mid_open, vwap_mid=vwap_mid, rth_open=rth_open, vwap_rth=vwap_rth,
            open15_high=o15_h, open15_low=o15_l, p_1429=p_1429,
            vol_ratio=vol_ratio, bull_strength=bull_str, bear_strength=bear_str,
            is_5m_close=is_5m_close, rsi2_5m=rsi2_val, ema50_5m=ema50_val,
        )
