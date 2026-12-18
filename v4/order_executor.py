"""
Canonical Order Execution & Lifecycle Queue Manager for Korea Market v4.
Handles single-stream OrderEvent draining, BUY/SELL submission, stale BUY timeout
(exempting closing-auction orders), cash reservation, and IRiskGuard feedback.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime, time

from v4.audit_sink import NullAuditSink
from v4.exit_execution import LimitExitTracker
from v4.interfaces import (
    IAuditSink,
    IBrokerPort,
    IClock,
    IOrderBookPort,
    IPositionStore,
    IRiskGuard,
)
from v4.models import (
    EntrySignal,
    MinuteBar,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    Position,
)
from v4.strategy.composite import CompositeStrategyV4

logger = logging.getLogger("korea_market.v4.order_executor")


class OrderExecutor:
    """Owns the canonical OrderEvent asyncio.Queue and coordinates order lifecycle with IBrokerPort."""

    _TERMINAL_STATUSES = (OrderStatus.FILLED, OrderStatus.CANCELLED, OrderStatus.REJECTED)

    def __init__(
        self,
        strategy: CompositeStrategyV4,
        broker: IBrokerPort,
        clock: IClock,
        risk_guard: IRiskGuard,
        stale_buy_timeout_sec: float = 45.0,
        unsubscribe_if_idle: Callable[[str], object] | None = None,
        audit_sink: IAuditSink | None = None,
        position_store: IPositionStore | None = None,
        limit_exit_tracker: LimitExitTracker | None = None,
        order_book: IOrderBookPort | None = None,
    ) -> None:
        self.strategy = strategy
        self.broker = broker
        self.clock = clock
        self.risk_guard = risk_guard
        self.stale_buy_timeout_sec = stale_buy_timeout_sec
        self._unsubscribe_if_idle = unsubscribe_if_idle
        self.audit_sink: IAuditSink = audit_sink if audit_sink is not None else NullAuditSink()
        self.position_store: IPositionStore | None = position_store
        self._limit_exits: LimitExitTracker = limit_exit_tracker or LimitExitTracker(enabled=False)
        self._order_book: IOrderBookPort | None = order_book

        self._order_queue: asyncio.Queue[OrderEvent] = asyncio.Queue()
        self._buy_submit_times: dict[str, datetime] = {}
        self._auction_order_ids: set[str] = set()
        self._reserved_buy_notional: dict[str, float] = {}
        self._terminal_order_ids: set[str] = set()
        self.broker.on_execution_event(self._enqueue_order_event)

    def reset_day(self) -> None:
        self._buy_submit_times.clear()
        self._auction_order_ids.clear()
        self._reserved_buy_notional.clear()
        self._terminal_order_ids.clear()
        self._limit_exits.reset_day()

    def _enqueue_order_event(self, event: OrderEvent) -> None:
        self._order_queue.put_nowait(event)

    @staticmethod
    def _matches_event(ev: OrderEvent, ret: OrderEvent) -> bool:
        return (
            ev.order_id == ret.order_id
            and ev.status == ret.status
            and ev.symbol == ret.symbol
            and ev.side == ret.side
        )

    async def _maybe_unsubscribe_idle(self, symbol: str) -> None:
        pos = self.broker.get_position(symbol)
        if pos is None or pos.quantity <= 0:
            self.strategy._active_positions.discard(symbol)
            if self._unsubscribe_if_idle is not None:
                res = self._unsubscribe_if_idle(symbol)
                if asyncio.iscoroutine(res):
                    await res

    async def drain_order_events(self) -> list[OrderEvent]:
        drained: list[OrderEvent] = []
        while not self._order_queue.empty():
            ev = self._order_queue.get_nowait()
            drained.append(ev)
            processed = self._process_order_event(ev)
            if processed and (
                (ev.side == OrderSide.SELL and ev.status == OrderStatus.FILLED)
                or (
                    ev.side == OrderSide.BUY
                    and ev.status in (OrderStatus.CANCELLED, OrderStatus.REJECTED)
                )
            ):
                await self._maybe_unsubscribe_idle(ev.symbol)
        return drained

    def _is_duplicate_terminal(self, ev: OrderEvent) -> bool:
        return bool(ev.order_id) and ev.order_id in self._terminal_order_ids

    def _reconcile_submit_result(self, ret: OrderEvent, drained: list[OrderEvent]) -> bool:
        already_handled = any(
            self._matches_event(ev, ret) for ev in drained
        ) or self._is_duplicate_terminal(ret)
        if ret.status != OrderStatus.PENDING and not already_handled:
            self._process_order_event(ret)
        return already_handled

    def _process_order_event(self, ev: OrderEvent) -> bool:
        if self._is_duplicate_terminal(ev):
            logger.debug(
                "Skipping post-terminal OrderEvent %s (%s %s)",
                ev.order_id,
                ev.symbol,
                ev.status.value,
            )
            return False
        is_terminal = ev.status in self._TERMINAL_STATUSES
        if is_terminal and ev.order_id:
            self._terminal_order_ids.add(ev.order_id)

        self.audit_sink.emit(
            "ORDER_EVENT",
            ev.dt or self.clock.now(),
            symbol=ev.symbol,
            side=ev.side.value,
            status=ev.status.value,
            requested_price=ev.requested_price,
            filled_price=ev.filled_price,
            filled_quantity=ev.filled_quantity,
            net_pnl=ev.net_pnl,
            tag=ev.tag,
            strategy_id=ev.strategy_id or self.strategy.strategy_id,
        )
        if ev.side == OrderSide.SELL and ev.status == OrderStatus.FILLED:
            self.risk_guard.on_trade_completed(ev.net_pnl)
        if is_terminal:
            self._buy_submit_times.pop(ev.order_id, None)
            self._auction_order_ids.discard(ev.order_id)
            self._reserved_buy_notional.pop(ev.order_id, None)
            self._limit_exits.discard(ev.order_id)
        pos = self.broker.get_position(ev.symbol)
        self.strategy.handle_order_event(ev, pos)
        if (
            ev.side == OrderSide.BUY
            and ev.status == OrderStatus.REJECTED
            and any(
                t in (ev.message or "").upper()
                for t in ("초과", "부족", "예수금", "가능금액", "INSUFFICIENT", "BALANCE")
            )
        ):
            bal = self.broker.get_balance()
            self.strategy.refresh_effective_capital(bal.sizing_cash if bal is not None else None)
        if self.position_store is not None and ev.status == OrderStatus.FILLED:
            self.position_store.save(getattr(self.broker, "inner", self.broker).get_positions())
        return True

    async def cancel_stale_buy_orders(self, now_dt: datetime) -> None:
        if not self.strategy.allow_overnight or now_dt.time() < time(15, 20):
            for pend in self.broker.get_pending_orders():
                if (
                    pend.side == OrderSide.BUY
                    and pend.order_id not in self._auction_order_ids
                    and "AUCTION" not in (pend.tag or "").upper()
                ):
                    ref_dt = (
                        self._buy_submit_times.get(pend.order_id) or pend.submitted_at or pend.dt
                    )
                    if (
                        ref_dt is not None
                        and (now_dt - ref_dt).total_seconds() >= self.stale_buy_timeout_sec
                    ):
                        await self.broker.cancel_order(pend.order_id, symbol=pend.symbol)
                        await self.drain_order_events()

    async def cancel_pending_sells_for_transition(self, symbol: str) -> bool:
        """Cancels resting SELL orders (e.g. NXT premarket TP) before KRX open auction submission."""
        cancelled_any = False
        for pend in self.broker.get_pending_orders():
            if pend.symbol == symbol and pend.side == OrderSide.SELL:
                ok = await self.broker.cancel_order(pend.order_id, symbol=symbol)
                cancelled_any = cancelled_any or ok
                await self.drain_order_events()
        return cancelled_any

    async def _emit_orderbook_snapshot(self, symbol: str, req: OrderRequest, phase: str) -> None:
        """Post-submit book snapshot (telemetry only; never blocks orders)."""
        if self._order_book is None:
            return
        try:
            snap = await self._order_book.get_orderbook(symbol, self.clock.now())
        except Exception as exc:  # telemetry must never block the order path
            logger.debug("orderbook snapshot failed for %s: %s", symbol, exc, exc_info=True)
            return
        if snap is None:
            return
        self.audit_sink.emit(
            "ORDERBOOK_SNAPSHOT",
            snap.dt,
            symbol=symbol,
            side=req.side.value,
            phase=phase,
            qty=req.quantity,
            requested_price=req.price,
            book=snap.as_dict(),
            strategy_id=req.strategy_id or self.strategy.strategy_id,
        )

    async def submit_entry_order(
        self, symbol: str, ref_bar: MinuteBar | None, signal: EntrySignal
    ) -> Position | None:
        bal = self.broker.get_balance()
        reserved = sum(self._reserved_buy_notional.values())
        # Hard cap against over-ordering: size against the KIS max-orderable
        # basis (bal.sizing_cash) minus this executor's reserved buy notional.
        avail_cash = max(0.0, bal.sizing_cash - reserved) if bal is not None else None
        override_notional = signal.metadata.get("slot_notional_override")
        qty = self.strategy.compute_order_quantity(
            signal.collar_cap_price, avail_cash, target_notional=override_notional
        )
        entry_dt = signal.dt or self.clock.now()
        self.audit_sink.emit(
            "ENTRY_SIGNAL",
            entry_dt,
            symbol=symbol,
            trigger_price=signal.trigger_price,
            qty=qty,
            reason=signal.reason,
            regime=signal.metadata.get("regime", ""),
            tier=signal.metadata.get("tier", 0),
            strategy_id=signal.strategy_id or self.strategy.strategy_id,
        )
        if qty <= 0:
            self.strategy.entry.rollback_entered_symbol(symbol)
            return None
        # Hard slot/cap gate (defense in depth): callers check first, but the
        # executor is the last line before a real order is submitted.
        if (
            self.strategy.is_entry_capacity_exhausted
            or symbol in self.strategy._pending_buy_symbols
        ):
            logger.warning(
                "[SLOT GUARD] entry blocked for %s (slots_in_use=%s, daily_count=%s)",
                symbol,
                self.strategy._slots_in_use,
                self.strategy._daily_trade_count,
            )
            self.strategy.entry.rollback_entered_symbol(symbol)
            return None

        req = OrderRequest(
            symbol=symbol,
            side=OrderSide.BUY,
            order_type=signal.order_type,
            quantity=qty,
            price=signal.collar_cap_price,
            tag=signal.reason,
            created_at=entry_dt,
            exchange=signal.exchange,
            is_auction=signal.is_auction,
            strategy_id=signal.strategy_id or self.strategy.strategy_id,
            asset_class=self.strategy.market_rules.asset_class.value,
        )
        if not self.risk_guard.validate_order(req, bal):
            self.strategy.entry.rollback_entered_symbol(symbol)
            return None

        if ref_bar is not None:
            self.strategy._pending_ref_bars[symbol] = self.strategy.make_ref_bar_dict(
                ref_bar, signal
            )
        elif isinstance(signal.metadata.get("ref_bar"), dict):
            self.strategy._pending_ref_bars[symbol] = dict(signal.metadata["ref_bar"])
        self.strategy._daily_trade_count += 1
        self.strategy._active_positions.add(symbol)
        self.strategy._active_candidates.discard(symbol)
        self.strategy._pending_buy_symbols.add(symbol)

        try:
            ret = await self.broker.submit_order(req)
        except Exception as exc:
            logger.error(f"[ORDER SUBMIT ERROR] BUY {symbol} failed: {exc}", exc_info=True)
            drained = await self.drain_order_events()
            pos_now = self.broker.get_position(symbol)
            has_pos = pos_now is not None and pos_now.quantity > 0
            if not has_pos and not any(
                ev.symbol == symbol
                and ev.side == OrderSide.BUY
                and ev.status
                in (
                    OrderStatus.FILLED,
                    OrderStatus.PARTIALLY_FILLED,
                    OrderStatus.CANCELLED,
                    OrderStatus.REJECTED,
                )
                for ev in drained
            ):
                self.strategy._pending_buy_symbols.discard(symbol)
                self.strategy._daily_trade_count = max(0, self.strategy._daily_trade_count - 1)
                self.strategy._active_positions.discard(symbol)
                self.strategy._pending_ref_bars.pop(symbol, None)
                self.strategy.entry.rollback_entered_symbol(symbol)
            return None

        if (
            ret.order_id
            and ret.status in (OrderStatus.PENDING, OrderStatus.PARTIALLY_FILLED)
            and ret.order_id not in self._terminal_order_ids
        ):
            self._buy_submit_times[ret.order_id] = self.clock.now()
            self._reserved_buy_notional[ret.order_id] = (
                float(qty)
                * float(signal.collar_cap_price)
                * self.strategy.market_rules.contract_multiplier
                * 1.002
            )
            if signal.is_auction:
                self._auction_order_ids.add(ret.order_id)
        drained = await self.drain_order_events()
        self._reconcile_submit_result(ret, drained)
        # Post-submit snapshot: the book right after our order hits the market
        # (what remains after our sweep) — the slippage measurement point.
        if ret.status != OrderStatus.REJECTED:
            await self._emit_orderbook_snapshot(symbol, req, phase="post_submit")
        return self.broker.get_position(symbol)

    async def fallback_due_limit_exits(
        self, now_dt: datetime, *, symbol: str | None = None, tick_price: float | None = None
    ) -> None:
        for entry in self._limit_exits.pop_due(now_dt, symbol=symbol, tick_price=tick_price):
            await self.broker.cancel_order(entry.order_id, symbol=entry.symbol)
            await self.drain_order_events()
            pos = self.broker.get_position(entry.symbol)
            if pos is None or pos.quantity <= 0:
                continue
            if entry.symbol in self.strategy._pending_sell_symbols:
                self._limit_exits.retrack(entry)
                continue
            fb_px = (
                tick_price
                if (tick_price and tick_price > 0.0)
                else (pos.current_price or entry.limit_price)
            )
            await self.submit_exit_order(
                entry.symbol,
                pos.quantity,
                fb_px,
                f"{entry.tag}_MKT_FB",
                now_dt,
                order_type=OrderType.MARKET,
                allow_limit_upgrade=False,
            )

    async def submit_exit_order(
        self,
        symbol: str,
        quantity: int,
        price: float | None,
        tag: str,
        dt: datetime,
        *,
        order_type: OrderType = OrderType.MARKET,
        exchange: str | None = None,
        is_auction: bool = False,
        allow_limit_upgrade: bool = True,
    ) -> OrderEvent | None:
        eff_type, eff_price, upgraded = (
            self._limit_exits.plan(order_type, price, tag, is_auction)
            if allow_limit_upgrade
            else (order_type, price, False)
        )
        bal = self.broker.get_balance()
        req = OrderRequest(
            symbol=symbol,
            side=OrderSide.SELL,
            order_type=eff_type,
            quantity=quantity,
            price=eff_price,
            tag=tag,
            created_at=dt,
            exchange=exchange,
            is_auction=is_auction,
            strategy_id=self.strategy.strategy_id,
            asset_class=self.strategy.market_rules.asset_class.value,
        )
        if not self.risk_guard.validate_order(req, bal):
            return None

        self.strategy._pending_sell_symbols.add(symbol)
        try:
            ret = await self.broker.submit_order(req)
        except Exception as exc:
            logger.error(f"[ORDER SUBMIT ERROR] SELL {symbol} failed: {exc}", exc_info=True)
            self.strategy._pending_sell_symbols.discard(symbol)
            await self.drain_order_events()
            return None

        if (
            upgraded
            and ret.order_id
            and ret.status in (OrderStatus.PENDING, OrderStatus.PARTIALLY_FILLED)
            and ret.order_id not in self._terminal_order_ids
        ):
            self._limit_exits.track(
                ret.order_id,
                symbol,
                float(eff_price or 0.0),
                tag,
                ret.submitted_at or self.clock.now(),
            )
        drained = await self.drain_order_events()
        already_handled = self._reconcile_submit_result(ret, drained)
        if ret.status != OrderStatus.REJECTED:
            await self._emit_orderbook_snapshot(symbol, req, phase="post_submit")
        if ret.status not in (OrderStatus.PENDING, OrderStatus.PARTIALLY_FILLED) and not (
            already_handled and ret.status == OrderStatus.FILLED
        ):
            await self._maybe_unsubscribe_idle(symbol)
        return ret
