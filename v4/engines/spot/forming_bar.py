"""Intra-Minute Forming Bar Maintenance & Seeding (`v4/engines/spot/forming_bar.py`)."""
from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set

from v4.core.models import ConditionCandidate, IntradaySnapshot, MinuteBar, TickEvent

if TYPE_CHECKING:
    from v4.engines.spot.composite import CompositeSpotStrategy


def update_forming_bar(
    forming_bars: Dict[str, MinuteBar],
    tick: TickEvent,
    mid_promoted: Optional[Set[str]] = None,
) -> MinuteBar:
    sym = tick.symbol
    floor_dt = tick.dt.replace(second=0, microsecond=0)
    prev = forming_bars.get(sym)
    if prev is not None and floor_dt < prev.dt:
        return prev
    if prev is None or prev.dt != floor_dt:
        if prev is not None and mid_promoted is not None:
            mid_promoted.discard(sym)
        cum_to = tick.cum_turnover if tick.cum_turnover > 0.0 else (prev.cum_turnover if prev is not None else 0.0)
        bar = MinuteBar(
            symbol=sym,
            dt=floor_dt,
            open=tick.price,
            high=tick.price,
            low=tick.price,
            close=tick.price,
            volume=max(0, int(tick.volume)),
            turnover=max(0.0, float(tick.turnover)),
            cum_turnover=max(0.0, float(cum_to)),
        )
        forming_bars[sym] = bar
        return bar

    prev.high = max(prev.high, tick.price)
    prev.low = min(prev.low, tick.price)
    prev.close = tick.price
    prev.volume += max(0, int(tick.volume))
    prev.turnover += max(0.0, float(tick.turnover))
    if tick.cum_turnover > prev.cum_turnover:
        prev.cum_turnover = tick.cum_turnover
    return prev


def _merge_seeded_bar(existing: Optional[MinuteBar], seeded: MinuteBar) -> MinuteBar:
    if existing is None or existing.dt < seeded.dt:
        return seeded
    if existing.dt > seeded.dt:
        return existing
    low_cands = [x for x in (seeded.low, existing.low) if x > 0.0]
    return MinuteBar(
        symbol=seeded.symbol,
        dt=seeded.dt,
        open=seeded.open if seeded.open > 0.0 else existing.open,
        high=max(seeded.high, existing.high),
        low=min(low_cands) if low_cands else seeded.low,
        close=existing.close if existing.close > 0.0 else seeded.close,
        volume=max(seeded.volume, existing.volume),
        turnover=max(seeded.turnover, existing.turnover),
        cum_turnover=max(seeded.cum_turnover, existing.cum_turnover),
    )


def seed_forming_or_mid_promoted(
    strategy: "CompositeSpotStrategy",
    symbol: str,
    eval_min: datetime,
    cand: ConditionCandidate,
    snapshot: Optional[IntradaySnapshot],
    recent_bars: Optional[List[MinuteBar]],
) -> None:
    snap_px = snapshot.current_price if snapshot else 0.0
    snap_to = snapshot.cum_turnover if snapshot else 0.0
    existing = strategy._forming_bars.get(symbol)
    if recent_bars and recent_bars[-1].open > 0.0 and recent_bars[-1].dt.replace(second=0, microsecond=0) == eval_min:
        b = recent_bars[-1]
        seeded = MinuteBar(
            symbol=symbol, dt=eval_min, open=b.open,
            high=max(b.high, snap_px) if snap_px > 0.0 else b.high,
            low=min(b.low, snap_px) if (snap_px > 0.0 and b.low > 0.0) else b.low,
            close=snap_px if snap_px > 0.0 else b.close,
            volume=b.volume, turnover=b.turnover, cum_turnover=max(b.cum_turnover, snap_to, cand.regular_cum_turnover),
        )
        strategy._forming_bars[symbol] = _merge_seeded_bar(existing, seeded)
        strategy._mid_minute_promoted.discard(symbol)
        return
    if cand.bar_open > 0.0 and (cand.bar_dt is None or cand.bar_dt.replace(second=0, microsecond=0) == eval_min):
        high_p = max(cand.bar_high, cand.bar_open, snap_px)
        low_p = min(x for x in (cand.bar_low, cand.bar_open, snap_px) if x > 0.0)
        close_p = snap_px if snap_px > 0.0 else (cand.bar_close if cand.bar_close > 0.0 else high_p)
        seeded = MinuteBar(
            symbol=symbol, dt=eval_min, open=cand.bar_open, high=high_p, low=low_p, close=close_p,
            volume=max(0, int(cand.bar_volume)), turnover=max(0.0, float(cand.bar_turnover)),
            cum_turnover=max(cand.regular_cum_turnover, snap_to),
        )
        strategy._forming_bars[symbol] = _merge_seeded_bar(existing, seeded)
        strategy._mid_minute_promoted.discard(symbol)
        return
    strategy._mid_minute_promoted.add(symbol)


def merge_bar0_ref_bar(bar: MinuteBar, fb: Optional[MinuteBar], pos: Any, bar_min: datetime) -> MinuteBar:
    """Preserves intra-minute forming open/high/low/volume/turnover onto Bar 0 close."""
    src_o = src_h = src_l = src_to = 0.0
    src_v = 0
    if fb is not None and fb.dt == bar_min:
        src_o, src_h, src_l, src_v, src_to = fb.open, fb.high, fb.low, fb.volume, fb.turnover
    else:
        rb = pos.metadata.get("ref_bar")
        rb_dt = rb.get("dt") if isinstance(rb, dict) else None
        if isinstance(rb_dt, datetime) and rb_dt.replace(second=0, microsecond=0) == bar_min:
            src_o, src_h, src_l = float(rb.get("open") or 0.0), float(rb.get("high") or 0.0), float(rb.get("low") or 0.0)
            src_v, src_to = int(rb.get("volume") or 0), float(rb.get("turnover") or 0.0)
    if src_o <= 0.0:
        return bar
    lows = [x for x in (src_l, bar.low) if x > 0.0]
    return MinuteBar(
        symbol=bar.symbol, dt=bar.dt, open=src_o, high=max(src_h, bar.high),
        low=min(lows) if lows else bar.low, close=bar.close, volume=max(src_v, bar.volume),
        turnover=max(src_to, bar.turnover), vwap=bar.vwap,
        cum_turnover=max(fb.cum_turnover, bar.cum_turnover) if (fb and fb.dt == bar_min) else bar.cum_turnover,
        is_premarket=bar.is_premarket, source=bar.source,
    )
