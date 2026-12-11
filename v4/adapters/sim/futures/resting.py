"""Resting STOP/LIMIT matching for the Sim futures broker."""
from __future__ import annotations

from v4.adapters.common._futures_ledger import round_futures_tick
from v4.core.models import MinuteBar, OrderEvent, OrderRequest, OrderSide, OrderType


def trigger_price(bar: MinuteBar, req: OrderRequest) -> float | None:
    """Return fill price if the resting order triggers on this bar, else None."""
    if req.order_type == OrderType.LIMIT:
        px = float(req.price or 0.0)
        if px <= 0.0:
            return None
        if req.side == OrderSide.BUY and bar.low <= px:
            return px
        if req.side == OrderSide.SELL and bar.high >= px:
            return px
        return None
    if req.order_type in (OrderType.STOP, OrderType.STOP_LIMIT):
        stop_px = float(req.stop_price or req.price or 0.0)
        if stop_px <= 0.0:
            return None
        # Fast oracle: round(trigger +/- slip_sl, ADVERSE) so SELL snaps down,
        # BUY snaps up (worse price), identical to round_cme_tick in fast path.
        slip_sl = 0.375
        if req.side == OrderSide.BUY and bar.high >= stop_px:
            raw = max(stop_px, bar.open) + slip_sl
            return round_futures_tick(raw, tick_size=0.25, side=req.side.value)
        if req.side == OrderSide.SELL and bar.low <= stop_px:
            raw = min(stop_px, bar.open) - slip_sl
            return round_futures_tick(raw, tick_size=0.25, side=req.side.value)
        return None
    return None


_PRICE_GROUP_ROOTS = {"NQ": "NQ", "MNQ": "NQ"}


def _root_of(symbol: str) -> str:
    import re as _re

    s = symbol.strip().upper()
    m = _re.match(r"^([A-Z]+)([HMUZ])\d{1,4}$", s)
    root = m.group(1) if m else s
    return _PRICE_GROUP_ROOTS.get(root, root)


def _symbol_matches(order_symbol: str, bar_symbol: str) -> bool:
    """Match exact symbol, same root, or same price group (NQ/MNQ share CME_NDX bars)."""
    if order_symbol == bar_symbol:
        return True
    return _root_of(order_symbol) == _root_of(bar_symbol)


def pick_winner(
    bar: MinuteBar,
    pending: dict[str, OrderEvent],
    requests: dict[str, OrderRequest],
    execution_mode: str,
) -> tuple[OrderEvent, OrderRequest, float] | None:
    """Pick the first resting fill on this bar (STOP first if pessimistic)."""
    filled: list[tuple[OrderEvent, OrderRequest]] = []
    for oid, pend in pending.items():
        if not _symbol_matches(pend.symbol, bar.symbol):
            continue
        req = requests.get(oid)
        if req is None or trigger_price(bar, req) is None:
            continue
        filled.append((pend, req))
    if not filled:
        return None
    stops = [x for x in filled if x[1].order_type in (OrderType.STOP, OrderType.STOP_LIMIT)]
    limits = [x for x in filled if x[1].order_type == OrderType.LIMIT]
    ordered = (stops + limits) if execution_mode == "pessimistic" else (limits + stops)
    pend, req = ordered[0]
    px = trigger_price(bar, req)
    if px is None:
        return None
    return pend, req, float(px)


def pick_all_winners(
    bar: MinuteBar,
    pending: dict[str, OrderEvent],
    requests: dict[str, OrderRequest],
    execution_mode: str,
) -> list[tuple[OrderEvent, OrderRequest, float]]:
    """Return every resting fill triggered on this bar (all legs), STOP-first if pessimistic."""
    filled: list[tuple[OrderEvent, OrderRequest]] = []
    for oid, pend in pending.items():
        if not _symbol_matches(pend.symbol, bar.symbol):
            continue
        req = requests.get(oid)
        if req is None or trigger_price(bar, req) is None:
            continue
        filled.append((pend, req))
    stops = [x for x in filled if x[1].order_type in (OrderType.STOP, OrderType.STOP_LIMIT)]
    limits = [x for x in filled if x[1].order_type == OrderType.LIMIT]
    if execution_mode == "pessimistic":
        # Ambiguity is per-leg: a STOP+LIMIT pair on the *same leg symbol* resolves
        # to STOP, but sibling legs (e.g. MNQ) still fill at their own trigger.
        keep: list[tuple[OrderEvent, OrderRequest]] = []
        keep.extend(stops)
        stop_syms = {r.symbol for _, r in stops}
        keep.extend(x for x in limits if x[1].symbol not in stop_syms)
        ordered = keep
    else:
        keep = []
        limit_syms = {r.symbol for _, r in limits}
        keep.extend(limits)
        keep.extend(x for x in stops if x[1].symbol not in limit_syms)
        ordered = keep
    out: list[tuple[OrderEvent, OrderRequest, float]] = []
    for pend, req in ordered:
        px = trigger_price(bar, req)
        if px is not None:
            out.append((pend, req, float(px)))
    return out
