"""Fail-closed IBKR kill switch (cancel, verify, flatten)."""
from __future__ import annotations

import logging
from typing import Any

from v4.core.models import OrderRequest, OrderSide, OrderStatus, OrderType

logger = logging.getLogger("korea_market.v4.adapters.ibkr.kill_switch")


async def emergency_kill_switch_for_broker(broker: Any, reason: str = "EMERGENCY_KILL_SWITCH") -> dict[str, Any]:
    logger.critical("[%s] EMERGENCY KILL SWITCH ACTIVATED: %s", broker.broker_name, reason)
    broker._killed = True
    cancelled_ids: list[str] = []
    flattened: list[str] = []
    uncancelled_map: dict[str, str] = {}
    orders_query_failed = False

    for oid, ev in list(broker._pending_orders.items()):
        q = ev.unfilled_quantity or ev.requested_quantity
        if await broker.cancel_order(oid, symbol=ev.symbol, qty=q):
            cancelled_ids.append(oid)
        else:
            uncancelled_map[oid] = ev.symbol

    orders_ok, open_trades = broker._find_open_trades()
    if not orders_ok:
        orders_query_failed = True
        logger.critical("[%s] Kill switch openTrades() failed - aborting MARKET flattens!", broker.broker_name)
    else:
        still_open_ids = {str(getattr(getattr(t, "order", None), "orderId", "")) for t in open_trades}
        for oid in list(uncancelled_map.keys()):
            if oid not in still_open_ids:
                uncancelled_map.pop(oid, None)
        for t in open_trades:
            contract = getattr(t, "contract", None)
            order = getattr(t, "order", None)
            if contract is None or order is None or not broker._is_futures_contract(contract):
                continue
            oid = str(getattr(order, "orderId", "") or "").strip()
            from v4.adapters.ibkr.symbols import contract_to_symbol as _contract_to_symbol

            sym = _contract_to_symbol(contract)
            if not oid or oid in cancelled_ids:
                continue
            if await broker.cancel_order(oid, symbol=sym):
                cancelled_ids.append(oid)
                uncancelled_map.pop(oid, None)
            else:
                uncancelled_map[oid] = sym

    uncancelled_orders = list(uncancelled_map.keys())
    uncancelled_symbols = {s for s in uncancelled_map.values() if s}

    if not orders_query_failed:
        skip_step4_symbols: set[str] = set()
        for sym, pos in list(broker._positions.items()):
            orig_qty = int(pos.quantity)
            if orig_qty <= 0 or sym in uncancelled_symbols:
                continue
            close_side = OrderSide.SELL if pos.direction > 0 else OrderSide.BUY
            req = OrderRequest(
                symbol=sym, side=close_side, order_type=OrderType.MARKET,
                quantity=orig_qty, price=pos.current_price or pos.avg_price,
                tag=reason, created_at=broker.clock.now(),
                strategy_id=pos.strategy_id, asset_class="US_FUTURE",
                is_entry=False, reduce_only=True,
            )
            ev = await broker.submit_order(req)
            if ev.status == OrderStatus.FILLED and ev.filled_quantity > 0:
                flattened.append(f"{sym}:{close_side.value}:{ev.filled_quantity}")
                if ev.filled_quantity >= orig_qty:
                    skip_step4_symbols.add(sym)
            elif "FILL_UNVERIFIED" in str(ev.message or ""):
                skip_step4_symbols.add(sym)

        rem_summary = await broker.query_remote_positions()
        if rem_summary.query_ok:
            for is_long, qty_map in ((True, rem_summary.long_qty), (False, rem_summary.short_qty)):
                for sym, qty in qty_map.items():
                    if qty <= 0 or sym in skip_step4_symbols or sym in uncancelled_symbols:
                        continue
                    close_side = OrderSide.SELL if is_long else OrderSide.BUY
                    req = OrderRequest(
                        symbol=sym, side=close_side, order_type=OrderType.MARKET,
                        quantity=qty, price=broker._latest_prices.get(sym, 0.0),
                        tag=reason, created_at=broker.clock.now(),
                        asset_class="US_FUTURE", is_entry=False, reduce_only=True,
                    )
                    ev_rem = await broker.submit_order(req)
                    if ev_rem.status == OrderStatus.FILLED and ev_rem.filled_quantity > 0:
                        flattened.append(f"REMOTE:{sym}:{close_side.value}:{ev_rem.filled_quantity}")

    return {
        "reason": reason,
        "cancelled_orders": cancelled_ids,
        "flattened_positions": flattened,
        "uncancelled_orders": uncancelled_orders,
        "orders_query_failed": orders_query_failed,
    }
