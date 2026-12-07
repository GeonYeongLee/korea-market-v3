"""
Strictly Causal NQ 1-Minute Parquet Data Loader & Point-in-Time Feature Engine.
Enforces:
- 18:00 ET CME session rollover (`cme_date`) to prevent Sunday 6h ATR distortion.
- Holiday stub exclusion (`bars >= 100`) before shifting daily TR/ATR/SMA20.
- Explicit NaN masking of `open15_high/low` before 09:45 ET, `rth_open`/`vwap_rth` before 09:30 ET,
  and `p_1429` before 14:30 ET so lookahead bias is structurally impossible.
- Exact 100% parity between vectorized `compute_causal_features()` and streaming `CausalFeatureTracker`.
"""
from __future__ import annotations

import os
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Deque, Dict, Optional

import numpy as np
import pandas as pd

DEFAULT_NQ_DATA_DIR = Path(os.getenv("NQ_DATA_DIR", r"d:\repo\nq-trade\data\processed"))


def resolve_nq_data_dir(data_dir: Optional[str | Path] = None) -> Path:
    path = Path(data_dir) if data_dir is not None else DEFAULT_NQ_DATA_DIR
    if not path.exists():
        raise FileNotFoundError(f"NQ processed parquet directory not found: {path}")
    return path


def load_nq_parquet_bars(
    start_year: Optional[int] = None,
    end_year: Optional[int] = None,
    data_dir: Optional[str | Path] = None,
) -> pd.DataFrame:
    """Loads local processed NQ 1-minute parquet files without touching any paid API."""
    root = resolve_nq_data_dir(data_dir)
    files = sorted(root.glob("NQ_c_0_1m_processed_20*.parquet"))
    files = [f for f in files if "latest" not in f.name]
    selected = []
    for f in files:
        try:
            yr = int(f.stem.split("_")[-1])
        except ValueError:
            continue
        if start_year is not None and yr < start_year:
            continue
        if end_year is not None and yr > end_year:
            continue
        selected.append(f)
    if not selected:
        raise ValueError(f"No NQ parquet files in {root} for years {start_year}..{end_year}")

    df = pd.concat([pd.read_parquet(f) for f in selected])
    df = df[~df.index.duplicated(keep="first")].sort_index()
    if "time_et" not in df.columns:
        idx = df.index if df.index.tz is not None else df.index.tz_localize("UTC")
        df["time_et"] = idx.tz_convert("US/Eastern")
    if "date_et" not in df.columns:
        df["date_et"] = df["time_et"].dt.strftime("%Y-%m-%d")
    return df


from v4.nq.ports import IFuturesFeatureTracker


def compute_causal_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Computes all strictly causal features across 1-minute bars.
    Corrupting or truncating bars after any timestamp `t` leaves every feature at `<= t` identical.
    """
    out = df.copy()
    time_et = out["time_et"]
    is_night = time_et.dt.hour >= 18
    cme_date_s = pd.to_datetime(
        np.where(is_night, (time_et + pd.Timedelta(days=1)).dt.date, time_et.dt.date)
    ).strftime("%Y-%m-%d").values
    date_et_s = out["date_et"].values
    time_str_s = time_et.dt.strftime("%H:%M").values
    dow_cme_s = pd.to_datetime(cme_date_s).dayofweek.values

    opens = out["open"].values.astype(np.float64)
    highs = out["high"].values.astype(np.float64)
    lows = out["low"].values.astype(np.float64)
    closes = out["close"].values.astype(np.float64)
    vols = out["volume"].values.astype(np.float64)

    out["cme_date"] = cme_date_s
    out["time_str"] = time_str_s
    out["dow_cme"] = dow_cme_s

    tmp = pd.DataFrame({
        "cme_date": cme_date_s, "date_et": date_et_s,
        "o": opens, "h": highs, "l": lows, "c": closes, "v": vols, "t": time_str_s,
    })

    # 1. Causal Daily CME Session Features (exclude <100-bar holiday stubs, ffill across stubs BEFORE shift(1)
    # so a partial/holiday session D deterministically inherits D-1 and matches CausalFeatureTracker 1:1)
    sess = tmp.groupby("cme_date", sort=True).agg(
        o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), bars=("c", "count")
    )
    sess_full = sess[sess["bars"] >= 100].copy()
    sess_full["prev_c"] = sess_full["c"].shift(1)
    hl = sess_full["h"] - sess_full["l"]
    sess_full["tr"] = np.where(
        sess_full["prev_c"].isna(),
        hl,
        np.maximum(
            hl,
            np.maximum((sess_full["h"] - sess_full["prev_c"]).abs(), (sess_full["l"] - sess_full["prev_c"]).abs()),
        ),
    )
    sess_full["post_tr_1d"] = sess_full["tr"]
    sess_full["post_atr_5d"] = sess_full["tr"].rolling(5, min_periods=3).mean()
    sess_full["post_atr_14d"] = sess_full["tr"].rolling(14, min_periods=5).mean()
    sess_full["post_sma20_d"] = sess_full["c"].rolling(20, min_periods=10).mean()

    # Reindex post-session indicators onto all cme_dates, forward-fill across <100-bar stubs, THEN shift(1)
    all_cme_dates = pd.DataFrame(index=sess.index)
    for col, post_col in (
        ("tr_1d", "post_tr_1d"),
        ("atr_5d", "post_atr_5d"),
        ("atr_14d", "post_atr_14d"),
        ("sma20_d", "post_sma20_d"),
    ):
        joined = sess_full[post_col].reindex(all_cme_dates.index).ffill().shift(1)
        m = joined.to_dict()
        out[col] = np.array([m.get(d, np.nan) for d in cme_date_s], dtype=np.float64)

    # 2. Midnight Open (00:00 ET) & Midnight VWAP (strictly causal cumsum)
    mid_open_map = tmp.groupby("date_et")["o"].first().to_dict()
    out["mid_open"] = np.array([mid_open_map.get(d, np.nan) for d in date_et_s], dtype=np.float64)

    tp = (highs + lows + closes) / 3.0
    tmp["tp_v"] = tp * vols
    cum_tp_v = tmp.groupby("date_et")["tp_v"].cumsum().values
    cum_v = tmp.groupby("date_et")["v"].cumsum().values
    out["vwap_mid"] = np.where(cum_v > 0, cum_tp_v / np.where(cum_v > 0, cum_v, 1.0), np.nan)

    # 3. RTH Open & RTH VWAP (strictly masked to NaN before 09:30 ET AND after 18:00 ET rollover)
    is_daytime = time_str_s < "18:00"
    rth_mask = (time_str_s >= "09:30") & (time_str_s < "16:00")
    rth_open_map = tmp[rth_mask].groupby("cme_date")["o"].first().to_dict()
    rth_open_raw = np.array([rth_open_map.get(d, np.nan) for d in cme_date_s], dtype=np.float64)
    out["rth_open"] = np.where((time_str_s >= "09:30") & is_daytime, rth_open_raw, np.nan)

    tmp["rth_tp_v"] = np.where(rth_mask, tp * vols, 0.0)
    tmp["rth_v"] = np.where(rth_mask, vols, 0.0)
    rth_ctpv = tmp.groupby("cme_date")["rth_tp_v"].cumsum().values
    rth_cv = tmp.groupby("cme_date")["rth_v"].cumsum().values
    vwap_rth_raw = np.where(rth_cv > 0, rth_ctpv / np.where(rth_cv > 0, rth_cv, 1.0), np.nan)
    out["vwap_rth"] = np.where((time_str_s >= "09:30") & is_daytime, vwap_rth_raw, np.nan)

    # 4. 15-Minute Opening Range (09:30 - 09:44 ET) -> STRICTLY NaN before 09:45 ET or after 18:00 ET rollover
    o15_mask = (time_str_s >= "09:30") & (time_str_s < "09:45")
    o15_g = tmp[o15_mask].groupby("cme_date").agg(h=("h", "max"), l=("l", "min"))
    o15_h_map = o15_g["h"].to_dict()
    o15_l_map = o15_g["l"].to_dict()
    o15_h_raw = np.array([o15_h_map.get(d, np.nan) for d in cme_date_s], dtype=np.float64)
    o15_l_raw = np.array([o15_l_map.get(d, np.nan) for d in cme_date_s], dtype=np.float64)
    out["open15_high"] = np.where((time_str_s >= "09:45") & is_daytime, o15_h_raw, np.nan)
    out["open15_low"] = np.where((time_str_s >= "09:45") & is_daytime, o15_l_raw, np.nan)

    # 5. 14:29 ET Anchor Close -> STRICTLY NaN before 14:30 ET or after 18:00 ET rollover
    p1429_map = tmp[time_str_s == "14:29"].groupby("cme_date")["c"].last().to_dict()
    p1429_raw = np.array([p1429_map.get(d, np.nan) for d in cme_date_s], dtype=np.float64)
    out["p_1429"] = np.where((time_str_s >= "14:30") & is_daytime, p1429_raw, np.nan)

    # 6. Causal 1m Volume Ratio & Bar Strength
    vol_sma20 = pd.Series(vols).rolling(20, min_periods=5).mean().values
    out["vol_ratio"] = vols / np.where(vol_sma20 > 0, vol_sma20, np.nan)
    rng = np.maximum(highs - lows, 1e-6)
    out["bull_strength"] = (closes - lows) / rng
    out["bear_strength"] = (highs - closes) / rng

    # 7. Causal Completed 5-Minute RSI(2) & EMA(50)
    df5 = out[["open", "high", "low", "close", "volume"]].resample(
        "5min", label="right", closed="left"
    ).agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}).dropna()
    c5 = df5["close"].values.astype(np.float64)
    dc5 = np.diff(c5, prepend=c5[0])
    up5 = np.where(dc5 > 0, dc5, 0.0)
    dn5 = np.where(dc5 < 0, -dc5, 0.0)
    au2 = pd.Series(up5).ewm(alpha=0.5, adjust=False).mean().values
    ad2 = pd.Series(dn5).ewm(alpha=0.5, adjust=False).mean().values
    rsi2_5m = pd.Series(
        100.0 - 100.0 / (1.0 + au2 / np.where(ad2 > 1e-9, ad2, 1e-9)),
        index=df5.index,
    )
    ema50_5m = pd.Series(c5, index=df5.index).ewm(span=50, adjust=False).mean()

    bar_end_idx = out.index + pd.Timedelta(minutes=1)
    out["is_5m_close"] = bar_end_idx.isin(df5.index)
    out["rsi2_5m"] = rsi2_5m.reindex(bar_end_idx).values
    out["ema50_5m"] = ema50_5m.reindex(bar_end_idx).values
    return out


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
    """
    Bar-by-bar stateful streaming feature calculator with 100% parity to `compute_causal_features`.
    Used both for live IBKR 1m streaming and for automated lookahead truncation audits.
    """

    def __init__(self) -> None:
        self._cur_cme_date: Optional[str] = None
        self._sess_high: float = -np.inf
        self._sess_low: float = np.inf
        self._sess_close: float = np.nan
        self._sess_bars: int = 0
        self._prev_full_close: float = np.nan
        self._tr_hist: Deque[float] = deque(maxlen=14)
        self._close_hist: Deque[float] = deque(maxlen=20)
        self._tr_1d: float = np.nan
        self._atr_5d: float = np.nan
        self._atr_14d: float = np.nan
        self._sma20_d: float = np.nan

        self._cur_date_et: Optional[str] = None
        self._mid_open: float = np.nan
        self._mid_tpv: float = 0.0
        self._mid_v: float = 0.0

        self._rth_open: float = np.nan
        self._rth_tpv: float = 0.0
        self._rth_v: float = 0.0
        self._o15_high: float = np.nan
        self._o15_low: float = np.nan
        self._p1429: float = np.nan

        self._vol_hist: Deque[float] = deque(maxlen=20)

        # 5m resampling state (label='right', closed='left')
        self._cur_5m_end: Optional[pd.Timestamp] = None
        self._cur_5m_close: float = np.nan
        self._prev_5m_close: Optional[float] = None
        self._au2: float = 0.0
        self._ad2: float = 0.0
        self._ema50_5m: float = np.nan
        self._5m_initialized: bool = False

    def _roll_cme_session(self, new_cme_date: str) -> None:
        if self._cur_cme_date is not None and self._sess_bars >= 100:
            prev_c = self._prev_full_close
            if np.isnan(prev_c):
                tr = self._sess_high - self._sess_low
            else:
                tr = max(
                    self._sess_high - self._sess_low,
                    abs(self._sess_high - prev_c),
                    abs(self._sess_low - prev_c),
                )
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

    def update(
        self,
        ts_utc: pd.Timestamp,
        open_p: float,
        high_p: float,
        low_p: float,
        close_p: float,
        volume: float,
    ) -> BarFeatureSnapshot:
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

        # 5-min bar aggregation matching pandas resample('5min', label='right', closed='left')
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
