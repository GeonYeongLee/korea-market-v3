"""Fail-closed execution guard for futures protective orders."""
from __future__ import annotations

import logging
from datetime import datetime

from v4.core.assets import FuturesContractSpec
from v4.core.models import OrderEvent, OrderSide, OrderStatus, OrderType, TradeGroup
from v4.core.ports.broker import IBrokerPort

logger = logging.getLogger("korea_market.v4.engines.futures.execution_guard")


class ExecutionGuard:
    """Arms protective STOP/LIMIT legs and verifies remote state before trusting fills."""

    def __init__(self, broker: IBrokerPort, spec: FuturesContractSpec) -> None:
        self.broker = broker
        self.spec = spec

    async def arm_protective_legs(
        self,
        group: TradeGroup,
        dt: datetime,
        *,
        only_symbols: set[str] | None = None,
    ) -> dict[str, str]:
        """Place native STOP + LIMIT TP legs when supported; return armed order ids by symbol."""
        if not self.broker.capabilities().supports_native_stop:
            return {}
        from v4.core.models import OrderRequest

        armed: dict[str, str] = {}
        stop_side = OrderSide.SELL if group.direction > 0 else OrderSide.BUY
        for sym, qty in group.leg_quantities.items():
            if qty <= 0 or (only_symbols is not None and sym not in only_symbols):
                continue
            req = OrderRequest(
                symbol=sym, side=stop_side, order_type=OrderType.STOP,
                quantity=int(qty), price=float(group.local_sl), stop_price=float(group.local_sl),
                tag=f"PROTECT_SL_{group.engine}", created_at=dt,
                strategy_id=group.strategy_id, asset_class=self.spec.asset_class,
                is_entry=False, reduce_only=True, oco_group=group.oco_group or None,
            )
            ev = await self.broker.submit_order(req)
            if ev.status in (OrderStatus.PENDING, OrderStatus.FILLED) and ev.order_id:
                armed[sym] = ev.order_id
                group.protective_order_ids[sym] = ev.order_id
            else:
                logger.warning("protective STOP failed %s: %s", sym, ev.message)
            if self.broker.capabilities().supports_limit_tp:
                tp_req = OrderRequest(
                    symbol=sym, side=stop_side, order_type=OrderType.LIMIT,
                    quantity=int(qty), price=float(group.tp_price),
                    tag=f"PROTECT_TP_{group.engine}", created_at=dt,
                    strategy_id=group.strategy_id, asset_class=self.spec.asset_class,
                    is_entry=False, reduce_only=True, oco_group=group.oco_group or None,
                )
                tp_ev = await self.broker.submit_order(tp_req)
                if tp_ev.status in (OrderStatus.PENDING, OrderStatus.FILLED) and tp_ev.order_id:
                    group.tp_order_ids[sym] = tp_ev.order_id
                else:
                    logger.warning("protective LIMIT TP failed %s: %s", sym, tp_ev.message)
        return armed

    async def refresh_protective_stops(self, group: TradeGroup, dt: datetime) -> None:
        """Re-arm decayed STOP legs at the current local SL when modify is unsupported."""
        if not self.broker.capabilities().supports_native_stop:
            return
        for sym, oid in list(group.protective_order_ids.items()):
            qty = int(group.leg_quantities.get(sym, 0) or 0)
            if qty <= 0 or not oid:
                continue
            # Cancel the resting STOP and its peer TP first, then re-arm both
            # legs at the (possibly decayed) levels.
            tp_oid = group.tp_order_ids.get(sym)
            cancelled = await self.broker.cancel_order(oid, symbol=sym)
            if tp_oid and tp_oid != oid:
                await self.broker.cancel_order(tp_oid, symbol=sym)
            if cancelled:
                group.protective_order_ids.pop(sym, None)
                group.tp_order_ids.pop(sym, None)
                await self.arm_protective_legs(group, dt, only_symbols={sym})

    async def verify_open_orders(self) -> tuple[bool, list[OrderEvent]]:
        events = await self.broker.sync_open_orders()
        return bool(self.broker.last_sync_orders_ok), list(events)

    async def remote_position_ok(self, symbol: str, direction: int, expected_qty: int) -> bool:
        summary = await self.broker.query_remote_positions()
        if not summary.query_ok:
            return False
        if summary.opposite_qty_for_direction(symbol, direction) > 0:
            return False
        return summary.qty_for_direction(symbol, direction) >= expected_qty
