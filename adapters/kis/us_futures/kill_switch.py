"""Fail-closed KIS overseas-futures kill switch."""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from core.models import OrderRequest, OrderSide, OrderStatus, OrderType

logger = logging.getLogger("korea_market.adapters.kis.us_futures.kill_switch")
KST = ZoneInfo("Asia/Seoul")


async def emergency_kill_switch_for_broker(broker: Any, reason: str = "EMERGENCY_KILL_SWITCH") -> dict[str, Any]:
    logger.critical("EMERGENCY KILL SWITCH ACTIVATED: %s", reason)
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

    if not broker.dry_run:
        try:
            open_rows = await broker.client.inquire_daily_orders(open_only=True)
        except Exception:
            open_rows = []
            orders_query_failed = True
            logger.critical("Kill switch TR_DAILY_ORDERS query failed - aborting MARKET flattens to avoid double-fill flip!")
        else:
            still_open_ids = {str(r.get("odno") or r.get("ODNO") or "").strip() for r in open_rows}
            for oid in list(uncancelled_map.keys()):
                if oid not in still_open_ids:
                    uncancelled_map.pop(oid, None)
            for row in open_rows:
                odno = str(row.get("odno") or row.get("ODNO") or "").strip()
                sym = str(row.get("ovrs_futr_fx_pdno") or row.get("OVRS_FUTR_FX_PDNO") or "").strip()
                qty = int(float(row.get("nccs_qty") or row.get("NCCS_QTY") or row.get("fm_ord_qty") or row.get("FM_ORD_QTY") or 1))
                ord_dt = str(row.get("ord_dt") or row.get("ORD_DT") or broker._order_dates.get(odno) or datetime.now(KST).strftime("%Y%m%d")).strip()
                if odno and ord_dt:
                    broker._order_dates[odno] = ord_dt
                if not odno or odno in cancelled_ids:
                    continue
                if await broker.cancel_order(odno, symbol=sym, qty=qty):
                    cancelled_ids.append(odno)
                    uncancelled_map.pop(odno, None)
                else:
                    uncancelled_map[odno] = sym

    uncancelled_orders = list(uncancelled_map.keys())
    uncancelled_symbols = {s for s in uncancelled_map.values() if s}

    if broker.dry_run or not orders_query_failed:
        skip_step4_symbols: set[str] = set()
        for sym, pos in list(broker._positions.items()):
            orig_qty = int(pos.quantity)
            if orig_qty <= 0:
                continue
            if sym in uncancelled_symbols:
                logger.critical("Kill switch skipped local flatten %s x%d - uncancelled open orders remain (%s)!", sym, orig_qty, uncancelled_orders)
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
                logger.critical("Kill switch local flatten %s x%d returned FILL_UNVERIFIED - blocking Step 4 duplicate flatten!", sym, orig_qty)
                skip_step4_symbols.add(sym)
            else:
                logger.critical("Kill switch failed local flatten %s x%d: %s", sym, orig_qty, ev.message)

        if not broker.dry_run:
            rem = await broker.query_remote_positions()
            if rem.query_ok:
                for is_long, qty_map in ((True, rem.long_qty), (False, rem.short_qty)):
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
