"""Event-driven futures runner (live/replay parity oracle)."""
from __future__ import annotations

import logging
from datetime import date, datetime, time
from typing import Any

from v4.core.assets import Currency, FuturesContractSpec
from v4.core.models import (
    BarCloseEvent,
    FuturesContext,
    MinuteBar,
    OrderEvent,
    TradeGroup,
    TradeRecord,
)
from v4.core.models.market import ExecutionMode
from v4.core.ports.audit import IAuditSink, NullAuditSink
from v4.core.ports.broker import IBrokerPort
from v4.core.ports.feed import IContractRollableFeed
from v4.core.ports.risk import DailyRiskGuard
from v4.core.ports.store import IDailyStateStore, IPositionStore
from v4.core.ports.strategy import IFuturesStrategy
from v4.engines.futures.contract_resolver import ContractResolver
from v4.engines.futures.coordinator import FuturesPositionCoordinator
from v4.engines.futures.execution_guard import ExecutionGuard
from v4.engines.futures.sizers import RiskBasedSizer

logger = logging.getLogger("korea_market.v4.engines.futures.runner")


def _parse_hhmm(value: str) -> time:
    hh, mm = value.split(":")[:2]
    return time(int(hh), int(mm))


class FuturesTradingRunner:
    """Drives tracker -> gap/EOD -> broker.on_bar -> drain -> strategy per bar."""

    def __init__(
        self,
        *,
        feed: IContractRollableFeed,
        broker: IBrokerPort,
        strategy: IFuturesStrategy,
        spec: FuturesContractSpec | None = None,
        coordinator: FuturesPositionCoordinator | None = None,
        guard: ExecutionGuard | None = None,
        resolver: ContractResolver | None = None,
        position_store: IPositionStore | None = None,
        daily_state_store: IDailyStateStore | None = None,
        audit_sink: IAuditSink | None = None,
        execution_mode: ExecutionMode = "pessimistic",
        daily_loss_limit: float = 2200.0,
        strategy_id: str = "nq_quad_alpha_v1",
    ) -> None:
        self.feed = feed
        self.broker = broker
        self.strategy = strategy
        self.spec = spec or FuturesContractSpec()
        self.tracker = strategy.create_tracker()
        self.coordinator = coordinator or FuturesPositionCoordinator(broker, self.spec, RiskBasedSizer(), strategy_id=strategy_id)
        self.guard = guard or ExecutionGuard(broker, self.spec)
        self.resolver = resolver or ContractResolver(self.spec, broker, feed)
        self.position_store = position_store
        self.daily_state_store = daily_state_store
        self.audit_sink: IAuditSink = audit_sink or NullAuditSink()
        self.execution_mode: ExecutionMode = execution_mode
        self.risk_guard = DailyRiskGuard(currency=Currency.USD, max_daily_loss=float(daily_loss_limit), max_consecutive_losses=999)
        self._running = False
        self._group: TradeGroup | None = None
        self._cur_session: str | None = None
        self._daily_counts: dict[str, int] = {}
        self._daily_pnl: float = 0.0
        self._bars_since_exit: int = 999
        self._events: list[OrderEvent] = []
        self._prev_bar: MinuteBar | None = None
        broker.on_execution_event(self._on_broker_event)
        setter = getattr(self.broker, "set_execution_mode", None)
        if callable(setter):
            setter(self.execution_mode)

    @property
    def group(self) -> TradeGroup | None:
        return self._group

    def _on_broker_event(self, ev: OrderEvent) -> None:
        self._events.append(ev)

    def request_stop(self) -> None:
        self._running = False
        self.feed.request_stop()

    async def warmup(self, bars: list[MinuteBar]) -> None:
        for b in bars:
            snap = self.tracker.update(b)
            self._cur_session = str(getattr(snap, "cme_date", "") or self._cur_session or "")
            self._prev_bar = b
        if self._cur_session:
            self.risk_guard.on_day_open(datetime.strptime(self._cur_session, "%Y-%m-%d").date())
            self._restore_daily_state()

    def _restore_daily_state(self) -> None:
        from v4.engines.futures.persist import restore_daily_state

        restore_daily_state(self)

    def _persist_daily_state(self) -> None:
        from v4.engines.futures.persist import persist_daily_state

        persist_daily_state(self)

    def _sync_store(self) -> None:
        from v4.engines.futures.persist import sync_store

        sync_store(self)

    def _session_of(self, group: TradeGroup) -> str:
        return str(group.metadata.get("cme_date") or group.entry_dt.date().isoformat())

    def _eod_due(self, group: TradeGroup, snap: Any, bar: MinuteBar | None = None) -> bool:
        # Fast oracle: EOD fires on the bar whose open is the first tick at/after
        # eod_time (or the first bar of a new session for overnight trades).
        cur_t = bar.time if bar is not None else self._prev_bar_end()
        if cur_t is None:
            return False
        try:
            eod_t = _parse_hhmm(group.eod_time)
        except Exception:
            return False
        session = str(getattr(snap, "cme_date", "") or "")
        if not group.allow_overnight:
            return session != self._session_of(group) or cur_t >= eod_t
        return session != self._session_of(group) and eod_t <= cur_t < time(16, 0)

    def _prev_bar_end(self) -> time | None:
        if self._prev_bar is None:
            return None
        dt = self._prev_bar.dt
        return time(dt.hour, dt.minute)

    def _broker_closed_group(self) -> bool:
        if self._group is None:
            return False
        return all(self.broker.get_position(sym) is None for sym in self._group.leg_quantities)

    def _after_group_closed(self) -> None:
        pnl = float(sum(ev.net_pnl for ev in self._events))
        # Attribute PnL to the ENTRY session (fast `day_pnl[d]` parity); a close
        # after midnight must not pollute the new session's circuit breaker.
        if self._group is not None and self._session_of(self._group) == self._cur_session:
            self._daily_pnl += pnl
            if pnl != 0.0:
                self.risk_guard.on_trade_completed(pnl)
        self._bars_since_exit = 0
        self._group = None
        self.resolver.unpin_all()
        self._persist_daily_state()

    async def _close_group(self, reason: str, dt: datetime, price_hint: float) -> None:
        if self._group is None:
            return
        group = self._group
        for oid in list(group.protective_order_ids.values()) + list(group.tp_order_ids.values()):
            await self.broker.cancel_order(oid, symbol="")
        self._events.clear()
        await self.coordinator.close_group(group, reason, dt, float(price_hint))
        self._after_group_closed()
        self.audit_sink.emit("NQ_EXIT_SIGNAL", dt, reason=reason, engine=group.engine)

    async def process_bar(self, bar: MinuteBar) -> None:
        snap = self.tracker.update(bar)
        session = str(getattr(snap, "cme_date", "") or "")
        exited_on_bar = False
        if session and session != self._cur_session:
            self._cur_session = session
            self._daily_counts.clear()
            self._daily_pnl = 0.0
            self.risk_guard.on_day_open(datetime.strptime(session, "%Y-%m-%d").date())
            self.strategy.reset_session()
            self._restore_daily_state()
            self.audit_sink.emit("NQ_SESSION_OPEN", getattr(snap, "time_et", bar.dt), cme_date=session)
        if self._group is not None and self._eod_due(self._group, snap, bar):
            reason = "ON_PREMACRO_EXIT" if self._group.allow_overnight else "EOD_EXIT"
            await self._close_group(reason, bar.dt, float(bar.open))
            exited_on_bar = True
        # Fast parity: this bar is step `bars_held`; decay the SL and re-arm the
        # protective STOP BEFORE intrabar matching so the decayed level is live.
        if self._group is not None and not exited_on_bar:
            self._group.bars_held += 1
            _g = self._group
            if (
                _g.decay_start is not None
                and _g.bars_held >= _g.decay_start
                and self.broker.capabilities().supports_native_stop
            ):
                _g.local_sl = float(self.coordinator.decayed_sl(_g))
                await self.guard.refresh_protective_stops(_g, bar.dt)
        self._events.clear()
        self.broker.on_bar(bar)
        if self._group is not None and self._broker_closed_group():
            self._after_group_closed()
            exited_on_bar = True
        ctx = FuturesContext(
            session_date=session,
            bars_since_exit=int(self._bars_since_exit),
            daily_counts=dict(self._daily_counts),
            daily_pnl=float(self._daily_pnl),
            has_open_position=self._group is not None,
            supports_native_stop=bool(self.broker.capabilities().supports_native_stop),
            supports_modify_stop=bool(self.broker.capabilities().supports_modify_stop),
            supports_oco=bool(self.broker.capabilities().supports_oco),
        )
        if self._group is not None:
            if not exited_on_bar:
                # `bars_held` already advanced pre-broker (decay parity); the entry
                # session in group metadata is immutable (overnight attribution).
                # TIME_CUT fires at bars_held == max_hold if SL/TP did not hit.
                if self._group.bars_held >= self._group.max_hold:
                    await self._close_group("TIME_CUT", bar.dt, float(bar.close))
                    self._sync_store()
                    self._prev_bar = bar
                    return
                reason = self.coordinator.local_exit_decision(self._group, float(bar.high), float(bar.low))
                native = bool(self.broker.capabilities().supports_native_stop)
                # Sim broker matches resting STOP/LIMIT in on_bar; local decision is only a fallback.
                if reason is not None and self.broker.is_simulated:
                    reason = None
                elif reason == "STOP_LOSS" and native and not self.broker.is_simulated:
                    reason = None
                elif reason == "LIMIT_TP" and native:
                    reason = None
                if reason is not None:
                    await self._close_group(reason, bar.dt, float(bar.close))
            self._sync_store()
            self._prev_bar = bar
            return
        self._prev_bar = bar
        if exited_on_bar:
            return
        self._bars_since_exit += 1
        ctx = FuturesContext(
            session_date=session, bars_since_exit=int(self._bars_since_exit),
            daily_counts=dict(self._daily_counts), daily_pnl=float(self._daily_pnl),
            has_open_position=False,
            supports_native_stop=bool(self.broker.capabilities().supports_native_stop),
            supports_modify_stop=bool(self.broker.capabilities().supports_modify_stop),
            supports_oco=bool(self.broker.capabilities().supports_oco),
        )
        intent = self.strategy.on_bar_flat(bar, snap, ctx)
        if intent is None:
            return
        if self._daily_counts.get(intent.engine, 0) >= self.strategy.max_daily_trades_for(intent.engine):
            return
        legs = self.resolver.resolve_all(as_of=bar.dt.date() if isinstance(bar.dt, datetime) else None)
        group = await self.coordinator.open_group(intent, legs, float(bar.close), bar.dt)
        if group is None:
            return
        group.metadata["cme_date"] = session
        self._group = group
        self._daily_counts[intent.engine] = self._daily_counts.get(intent.engine, 0) + 1
        self.resolver.pin_open_legs(group.leg_contracts)
        setup = getattr(self.broker, "set_sim_tp_hint", None)
        if callable(setup):
            for sym in group.leg_quantities:
                setup(sym, float(group.tp_price))
        if self.broker.capabilities().supports_native_stop:
            await self.guard.arm_protective_legs(group, bar.dt)
        self._sync_store()
        self.audit_sink.emit("NQ_ORDER", getattr(snap, "time_et", bar.dt), engine=intent.engine, side=intent.direction, entry_price=float(group.entry_price))

    async def run(self, start_date: date | None = None, end_date: date | None = None) -> list[TradeRecord]:
        await self.broker.start()
        await self.feed.start()
        self._running = True
        warm: list[MinuteBar] = []
        try:
            warm = await self.feed.fetch_history(self.spec.primary_root, int(getattr(self.strategy, "warmup_bars", 200)), as_of=start_date)
            if start_date is None and not warm:
                warm = []
        except Exception:
            warm = []
        if warm:
            await self.warmup(warm)
        try:
            async for ev in self.feed.stream_events(start_date=start_date, end_date=end_date):
                if not self._running:
                    break
                if isinstance(ev, BarCloseEvent):
                    await self.process_bar(ev.bar)
        finally:
            self._running = False
            if self._group is not None:
                end_dt = self._prev_bar.dt if self._prev_bar is not None else datetime.now().astimezone()
                end_px = float(self._prev_bar.close) if self._prev_bar is not None else float(self._group.entry_price)
                await self._close_group("RUN_END", end_dt, end_px)
            await self.feed.stop()
            await self.broker.stop()
        self._persist_daily_state()
        return list(self.broker.get_completed_trades())
