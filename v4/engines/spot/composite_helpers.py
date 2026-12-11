"""Composite spot strategy helpers (sizing + lifecycle hooks)."""
from __future__ import annotations

import logging
from typing import Any

from v4.core.models import EntrySignal, MinuteBar, OrderEvent, OrderStatus, Position

logger = logging.getLogger("korea_market.v4.engines.spot.composite_helpers")


def make_ref_bar_dict(bar: MinuteBar, prior_atr20_pct: float | None = None) -> dict[str, Any]:
    return {
        "open": bar.open, "high": bar.high, "low": bar.low, "close": bar.close,
        "dt": bar.dt, "turnover": bar.turnover, "volume": bar.volume,
        "prior_atr20_pct": prior_atr20_pct,
    }


def make_ref_bar_dict_with_signal(bar: MinuteBar, signal: EntrySignal | None) -> dict[str, Any]:
    prior_atr = signal.metadata.get("prior_atr20_pct") if signal else None
    d = make_ref_bar_dict(bar, prior_atr20_pct=prior_atr)
    if signal and "is_nxt_eligible" in signal.metadata:
        d["is_nxt_eligible"] = bool(signal.metadata["is_nxt_eligible"])
    return d


def compute_order_quantity(
    strategy: Any, collar_cap_price: float, available_cash: float | None = None,
    target_notional: float | None = None,
) -> int:
    notional = (
        min(strategy.effective_capital, float(target_notional))
        if (target_notional is not None and target_notional > 0.0)
        else strategy.current_slot_notional
    )
    unit_px = collar_cap_price * strategy.market_rules.contract_multiplier
    if notional <= 0.0 or unit_px <= 0.0:
        return 0
    target_qty = int(notional // (unit_px * 1.002))
    if available_cash is not None:
        return min(target_qty, max(0, int((available_cash * 0.995) // unit_px)))
    return target_qty


def handle_entry_event(strategy: Any, event: OrderEvent, current_position: Position | None) -> None:
    if event.status in (OrderStatus.REJECTED, OrderStatus.CANCELLED):
        strategy._pending_entry_symbols.discard(event.symbol)
        has_filled = bool(current_position and current_position.quantity > 0) or event.filled_quantity > 0 or event.cum_filled_quantity > 0
        if not has_filled:
            strategy._daily_trade_count = max(0, strategy._daily_trade_count - 1)
            strategy._active_positions.discard(event.symbol)
            rej_cnt = strategy._rejection_counts.get(event.symbol, 0) + (1 if event.status == OrderStatus.REJECTED else 0)
            if event.status == OrderStatus.REJECTED:
                strategy._rejection_counts[event.symbol] = rej_cnt
            if event.status == OrderStatus.REJECTED and rej_cnt >= 3:
                logger.error("[REJECTION LOCKOUT] %s rejected %dx today (%s)", event.symbol, rej_cnt, event.message)
            else:
                strategy.entry.rollback_entered_symbol(event.symbol)
        strategy._pending_ref_bars.pop(event.symbol, None)
    elif event.status in (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED):
        if event.status == OrderStatus.FILLED:
            strategy._pending_entry_symbols.discard(event.symbol)
        strategy._active_positions.add(event.symbol)
        if current_position is not None:
            strategy._apply_entry_fill_to_position(current_position, event)


def handle_exit_event(strategy: Any, event: OrderEvent, current_position: Position | None) -> None:
    strategy._pending_exit_symbols.discard(event.symbol)
    if event.status == OrderStatus.FILLED and (current_position is None or current_position.quantity <= 0):
        strategy._active_positions.discard(event.symbol)
