"""IBKR remote position / open-order state helpers."""
from __future__ import annotations

import logging
from typing import Any

from v4.core.models import OrderEvent, OrderSide, OrderStatus, Position, RemotePositionSummary
from v4.core.ports.store import IPositionStore

logger = logging.getLogger("korea_market.v4.adapters.ibkr.state")


def _contract_to_symbol(contract: Any) -> str:
    from v4.adapters.ibkr.symbols import contract_to_symbol

    return contract_to_symbol(contract)


async def query_remote(broker: Any) -> RemotePositionSummary:
    ib = broker._ib
    if ib is None:
        return RemotePositionSummary(query_ok=False)
    try:
        rows = list(ib.positions())
    except Exception as exc:
        logger.error("IBKR positions() query failed: %s", exc)
        return RemotePositionSummary(query_ok=False)
    long_qty: dict[str, int] = {}
    short_qty: dict[str, int] = {}
    for row in rows:
        if not broker._account_matches(row):
            continue
        contract = getattr(row, "contract", None)
        if contract is None or not broker._is_futures_contract(contract):
            continue
        pos_val = int(round(float(getattr(row, "position", 0) or 0)))
        if pos_val == 0:
            continue
        sym = _contract_to_symbol(contract)
        if pos_val > 0:
            long_qty[sym] = long_qty.get(sym, 0) + pos_val
        else:
            short_qty[sym] = short_qty.get(sym, 0) + abs(pos_val)
    return RemotePositionSummary(query_ok=True, long_qty=long_qty, short_qty=short_qty)


async def reconcile(broker: Any, position_store: IPositionStore | None = None) -> dict[str, Position]:
    ib = broker._ib
    if ib is None:
        broker._last_reconcile_ok = False
        if position_store is not None and not broker._positions:
            loaded = position_store.load()
            with broker._lock:
                broker._positions = {p.symbol: p for p in loaded.values() if p.quantity > 0}
        return broker.get_positions()
    try:
        rows = list(ib.positions())
    except Exception as exc:
        broker._last_reconcile_ok = False
        logger.critical("IBKR positions() failed during reconciliation; preserving cached ledger: %s", exc)
        if position_store is not None and not broker._positions:
            loaded = position_store.load()
            with broker._lock:
                broker._positions = {p.symbol: p for p in loaded.values() if p.quantity > 0}
        return broker.get_positions()
    broker._last_reconcile_ok = True
    remote: dict[str, Position] = {}
    remote_dir_map: dict[str, int] = {}
    for row in rows:
        if not broker._account_matches(row):
            continue
        contract = getattr(row, "contract", None)
        if contract is None or not broker._is_futures_contract(contract):
            continue
        signed_qty = int(round(float(getattr(row, "position", 0) or 0)))
        if signed_qty == 0:
            continue
        sym = _contract_to_symbol(contract)
        pv, _ = broker.contract_spec(sym)
        explicit_px = getattr(row, "avgPrice", None)
        if explicit_px is not None and float(explicit_px) > 0.0:
            avg_px = float(explicit_px)
        else:
            avg_cost = float(getattr(row, "avgCost", 0.0) or 0.0)
            avg_px = (avg_cost / pv) if (pv > 0 and avg_cost > 0.0) else float(broker._latest_prices.get(sym, 0.0))
        cur_px = float(broker._latest_prices.get(sym, avg_px) or avg_px)
        direction = 1 if signed_qty > 0 else -1
        remote_dir_map[sym] = direction
        remote[sym] = Position(
            symbol=sym, quantity=abs(signed_qty), avg_price=avg_px, current_price=cur_px,
            high_water_mark=cur_px, low_water_mark=cur_px,
            asset_class=broker._contract_spec.asset_class if broker._contract_spec else "US_FUTURE",
            venue="CME", contract_multiplier=pv, direction=direction,
        )
    if position_store is not None:
        remote = position_store.reconcile_with_broker_positions(remote)
        for sym, bpos in remote.items():
            if sym in remote_dir_map:
                bpos.direction = remote_dir_map[sym]
    with broker._lock:
        broker._positions = remote
    return dict(broker._positions)


def lookup_fill_tuple(broker: Any, order_id: str) -> tuple[float, int] | None:
    total_qty = 0
    weighted_px = 0.0
    trade = broker._trades_by_id.get(order_id)
    fills: list[Any] = list(getattr(trade, "fills", []) or []) if trade is not None else []
    ib = broker._ib
    if not fills and ib is not None and hasattr(ib, "fills"):
        try:
            for f in ib.fills():
                ex = getattr(f, "execution", None)
                if ex is not None and str(getattr(ex, "orderId", "")) == order_id:
                    fills.append(f)
        except Exception as exc:
            logger.warning("IBKR fills() lookup failed for oid=%s: %s", order_id, exc)
    for f in fills:
        ex = getattr(f, "execution", None)
        if ex is None:
            continue
        q = int(round(float(getattr(ex, "shares", 0) or getattr(ex, "cumQty", 0) or 0)))
        px = float(getattr(ex, "price", 0.0) or getattr(ex, "avgPrice", 0.0) or 0.0)
        if q > 0 and px > 0.0:
            total_qty += q
            weighted_px += px * q
    if total_qty > 0:
        return (weighted_px / total_qty), total_qty
    return None


async def sync_open(broker: Any) -> list[OrderEvent]:
    ok, trades = broker._find_open_trades()
    broker._last_sync_orders_ok = ok
    if not ok:
        return broker.get_pending_orders()
    events: list[OrderEvent] = []
    with broker._lock:
        broker._pending_orders.clear()
        for t in trades:
            contract = getattr(t, "contract", None)
            order = getattr(t, "order", None)
            st = getattr(t, "orderStatus", None)
            if contract is None or order is None or not broker._is_futures_contract(contract):
                continue
            oid = str(getattr(order, "orderId", "") or "").strip()
            if not oid:
                continue
            sym = _contract_to_symbol(contract)
            action = str(getattr(order, "action", "BUY") or "BUY").upper()
            side = OrderSide.BUY if action == "BUY" else OrderSide.SELL
            tot_q = int(round(float(getattr(order, "totalQuantity", 0) or 0)))
            rem_q = int(round(float(getattr(st, "remaining", tot_q) if st is not None else tot_q)))
            ev = OrderEvent(
                order_id=oid, symbol=sym, side=side, status=OrderStatus.PENDING,
                unfilled_quantity=max(0, rem_q), requested_quantity=max(0, tot_q), dt=broker.clock.now(),
            )
            broker._pending_orders[oid] = ev
            broker._trades_by_id[oid] = t
            events.append(ev)
    return events
