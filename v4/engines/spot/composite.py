"""Composite Spot Strategy Orchestrator (`v4/engines/spot/composite.py`)."""
from __future__ import annotations

import logging
from datetime import date, datetime, time
from typing import Any

from v4.core.models import (
    EntrySignal,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderStatus,
    Position,
    ScreenerCandidate,
    SessionSchedule,
    SymbolFeatures,
)
from v4.core.ports import (
    DiscoveryMode,
    IEntryComponent,
    IExitComponent,
    IScannerComponent,
    ISpotStrategy,
    SpotStrategyBlueprint,
)
from v4.core.rules import IMarketRules, KrxEquityMarketRules
from v4.engines.spot.composite_helpers import (
    compute_order_quantity as _compute_order_quantity_helper,
)
from v4.engines.spot.composite_helpers import (
    handle_entry_event,
    handle_exit_event,
    make_ref_bar_dict,
    make_ref_bar_dict_with_signal,
)

logger = logging.getLogger("korea_market.v4.engines.spot.composite")

__all__ = ["CompositeSpotStrategy", "make_ref_bar_dict"]


class CompositeSpotStrategy(ISpotStrategy):
    """Unified bidirectional composite spot strategy assembled from `SpotStrategyBlueprint`."""

    def __init__(
        self,
        scanner: IScannerComponent,
        entry: IEntryComponent,
        exit_policy: IExitComponent,
        total_capital: float = 10_000_000.0,
        max_daily_positions: int = 2,
        base_slots: int = 2,
        dynamic_slots: bool = True,
        execution_mode: ExecutionMode = "pessimistic",
        name: str = "CompositeSpotStrategy",
        strategy_id: str = "spot",
        allow_overnight: bool = False,
        enable_premarket: bool = False,
        discovery_mode: DiscoveryMode = DiscoveryMode.CONDITION_SEARCH,
        market_rules: IMarketRules | None = None,
    ) -> None:
        self.scanner, self.entry, self.exit_policy = scanner, entry, exit_policy
        self.total_capital = float(total_capital)
        self.base_max_daily_positions = self.max_daily_positions = int(max_daily_positions)
        self.base_slots, self.dynamic_slots = int(base_slots), dynamic_slots
        self.execution_mode: ExecutionMode = execution_mode
        self.name = name
        self.strategy_id = str(strategy_id or "spot")
        self.allow_overnight, self.enable_premarket = bool(allow_overnight), bool(enable_premarket)
        self.discovery_mode = discovery_mode
        self.market_rules: IMarketRules = market_rules or KrxEquityMarketRules()

        self.effective_capital: float = self.total_capital
        self.current_slot_notional: float = (
            self.effective_capital / self.max_daily_positions if self.max_daily_positions > 0 else 0.0
        )
        self._active_candidates: set[str] = set()
        self._candidate_bar_min: dict[str, datetime] = {}
        self._active_positions: set[str] = set()
        self._pending_entry_symbols: set[str] = set()
        self._pending_exit_symbols: set[str] = set()
        self._forming_bars: dict[str, MinuteBar] = {}
        self._mid_minute_promoted: set[str] = set()
        self._daily_trade_count: int = 0
        self._pending_ref_bars: dict[str, dict[str, Any]] = {}
        self._rejection_counts: dict[str, int] = {}

    @classmethod
    def from_blueprint(cls, bp: SpotStrategyBlueprint) -> CompositeSpotStrategy:
        return cls(
            scanner=bp.scanner, entry=bp.entry, exit_policy=bp.exit_policy,
            total_capital=bp.total_capital, max_daily_positions=bp.max_daily_positions,
            base_slots=bp.base_slots, dynamic_slots=bp.dynamic_slots,
            execution_mode=bp.execution_mode, name=bp.name, strategy_id=bp.strategy_id,
            allow_overnight=bp.allow_overnight, enable_premarket=bp.enable_premarket,
            discovery_mode=bp.discovery_mode, market_rules=bp.market_rules,
        )

    @property
    def is_daily_trading_completed(self) -> bool:
        return self._daily_trade_count >= self.max_daily_positions

    def should_continue_day(self, t: time) -> bool:
        return (self.allow_overnight or not self.is_daily_trading_completed) and t <= self.cutoff_time

    @property
    def daily_trade_count(self) -> int: return self._daily_trade_count
    @daily_trade_count.setter
    def daily_trade_count(self, value: int) -> None: self._daily_trade_count = int(value)
    @property
    def pending_ref_bars(self) -> dict[str, dict[str, Any]]: return self._pending_ref_bars

    def reset_for_audit(self) -> None:
        for coll in (self._active_candidates, self._candidate_bar_min, self._active_positions, self._pending_entry_symbols, self._pending_exit_symbols, self._forming_bars, self._mid_minute_promoted, self._pending_ref_bars, self._rejection_counts):
            coll.clear()
        self._daily_trade_count = 0

    def plan_screener_entries(
        self, raw_candidates: list[ScreenerCandidate], dt: datetime
    ) -> list[tuple[ScreenerCandidate, EntrySignal]]:
        selected = self.scanner.select_from_screener(raw_candidates)
        if not selected:
            return []
        slot_notional = self.entry.resolve_slot_notional(
            len(selected), self.effective_capital, self.current_slot_notional
        )
        planned: list[tuple[ScreenerCandidate, EntrySignal]] = []
        for cand in selected:
            if self.is_daily_trading_completed:
                break
            alloc_frac = cand.metadata.get("alloc_frac")
            cand_notional = (
                min(self.effective_capital, self.effective_capital * float(alloc_frac))
                if (alloc_frac is not None and float(alloc_frac) > 0.0)
                else slot_notional
            )
            sig = self.entry.evaluate_screener_entry(cand, dt, slot_notional=cand_notional)
            if sig is not None:
                sig.strategy_id = self.strategy_id
                planned.append((cand, sig))
        return planned

    @property
    def cutoff_time(self) -> time:
        latest = max(self.scanner.end_time, self.entry.end_time)
        total_min = min(23 * 60 + 59, latest.hour * 60 + latest.minute + 5)
        return time(total_min // 60, total_min % 60)

    def is_locked_out(self, symbol: str) -> bool:
        return self._rejection_counts.get(symbol, 0) >= 3

    def compute_order_quantity(
        self, collar_cap_price: float, available_cash: float | None = None,
        target_notional: float | None = None,
    ) -> int:
        return _compute_order_quantity_helper(self, collar_cap_price, available_cash, target_notional)

    def build_entry_context(self, symbol: str) -> dict[str, Any]:
        return {"day_open": self.scanner.get_day_open(symbol), "prev_close": self.scanner.get_prev_close(symbol)}

    @staticmethod
    def make_ref_bar_dict(bar: MinuteBar, signal: EntrySignal | None = None) -> dict[str, Any]:
        return make_ref_bar_dict_with_signal(bar, signal)

    def refresh_effective_capital(self, available_cash: float | None) -> None:
        if available_cash is not None and available_cash > 0.0:
            self.effective_capital = available_cash * 0.995 if available_cash < self.total_capital else self.total_capital
        else:
            self.effective_capital = self.total_capital
        self.current_slot_notional = self.effective_capital / self.max_daily_positions if self.max_daily_positions > 0 else 0.0
        self.entry.target_notional = self.current_slot_notional

    def on_day_open(
        self, context_or_date: Any, current_date: date | None = None, *,
        session: SessionSchedule | None = None, features: dict[str, SymbolFeatures] | None = None,
        prev_closes: dict[str, float] | None = None, cash: float | None = None,
        execution_mode: ExecutionMode | None = None, carried_positions: dict[str, Position] | None = None,
    ) -> None:
        if isinstance(context_or_date, date) and current_date is None:
            ctx, d = None, context_or_date
        else:
            ctx, d = context_or_date, current_date
            if cash is None and ctx is not None and hasattr(ctx, "get_balance"):
                bal = ctx.get_balance()
                cash = bal.cash if bal else None

        self.reset_for_audit()
        if self.allow_overnight and carried_positions:
            self._active_positions = {sym for sym, p in carried_positions.items() if p.quantity > 0}
        if execution_mode is not None:
            self.execution_mode = execution_mode

        slots = self.base_max_daily_positions if not self.dynamic_slots else max(1, self.base_slots)
        self.max_daily_positions = max(0, slots)
        self.refresh_effective_capital(cash)

        m_open = session.market_open_time if session is not None else time(9, 0)
        m_close = session.market_close_time if session is not None else time(15, 30)
        assert d is not None
        self.scanner.on_day_open(d, prev_closes=prev_closes, features=features, market_open_time=m_open, market_close_time=m_close, execution_mode=self.execution_mode)
        self.entry.on_day_open(d, features=features, market_open_time=m_open, market_close_time=m_close)
        self.exit_policy.on_day_open(d, market_open_time=m_open, market_close_time=m_close, execution_mode=self.execution_mode)

    def apply_fill_targets(self, ev: OrderEvent, pos: Position | None) -> None:
        if pos is not None:
            self._apply_entry_fill_to_position(pos, ev)

    def handle_order_event(self, event: OrderEvent, current_position: Position | None) -> None:
        if bool(event.is_entry and not event.reduce_only):
            handle_entry_event(self, event, current_position)
        elif event.status in (OrderStatus.FILLED, OrderStatus.REJECTED, OrderStatus.CANCELLED):
            handle_exit_event(self, event, current_position)

    def _apply_entry_fill_to_position(self, position: Position, event: OrderEvent) -> None:
        ref_bar = self._pending_ref_bars.get(event.symbol)
        if ref_bar:
            position.metadata.setdefault("ref_bar", ref_bar)
            if ref_bar.get("prior_atr20_pct") is not None:
                position.metadata.setdefault("prior_atr20_pct", ref_bar["prior_atr20_pct"])
            if "is_nxt_eligible" in ref_bar:
                position.metadata.setdefault("is_nxt_eligible", bool(ref_bar["is_nxt_eligible"]))
        if self.strategy_id and not position.strategy_id:
            position.strategy_id = self.strategy_id
        if event.status == OrderStatus.FILLED:
            self._pending_ref_bars.pop(event.symbol, None)
        self.exit_policy.apply_fill_targets(position)

    def on_start(self, context: Any) -> None: logger.info("[%s Started]", self.name)
    def on_stop(self, context: Any) -> None: logger.info("[%s Stopped]", self.name)
    def on_order_event(self, context: Any, event: OrderEvent) -> None:
        self.handle_order_event(event, context.get_position(event.symbol) if hasattr(context, "get_position") else None)

    def on_bar(self, context: Any, bar: MinuteBar) -> None:
        pos = context.get_position(bar.symbol)
        if pos and pos.quantity > 0:
            bar_min = bar.dt.replace(second=0, microsecond=0)
            entry_min = pos.entry_dt.replace(second=0, microsecond=0) if pos.entry_dt else None
            if entry_min is not None and bar_min <= entry_min:
                if bar_min == entry_min:
                    self.exit_policy.elevate_to_phase2(pos, ref_bar=bar)
                return
            sig = self.exit_policy.evaluate_exit(pos, bar)
            if sig:
                is_sl = "SL" in sig.reason or "STOP" in sig.reason
                exec_p = min(bar.open, sig.target_price) if (is_sl and sig.target_price and sig.target_price > 0) else bar.close
                context.liquidate(pos.symbol, price=exec_p, tag=sig.reason)
            return

        if self.is_daily_trading_completed or self.current_slot_notional <= 0.0 or bar.symbol in self._pending_entry_symbols:
            return
        cands = self.scanner.on_bar(bar.date, bar)
        if cands:
            self._active_candidates.update(cands)
        if self.scanner.is_disqualified(bar.symbol) and (not cands or bar.symbol not in cands):
            self._active_candidates.discard(bar.symbol)
            return
        if bar.symbol not in self._active_candidates:
            return
        entry_sig = self.entry.evaluate_entry(bar.symbol, bar, context_state=self.build_entry_context(bar.symbol))
        if not entry_sig:
            return
        bal = context.get_balance() if hasattr(context, "get_balance") else None
        qty = self.compute_order_quantity(entry_sig.collar_cap_price, bal.cash if bal is not None else None)
        if qty <= 0:
            self.entry.rollback_entered_symbol(bar.symbol)
            return
        self._pending_ref_bars[bar.symbol] = self.make_ref_bar_dict(bar, entry_sig)
        if context.buy(symbol=bar.symbol, quantity=qty, price=entry_sig.collar_cap_price, tag=entry_sig.reason):
            self._daily_trade_count += 1
            self._active_positions.add(bar.symbol)
            self._active_candidates.discard(bar.symbol)
        else:
            self._pending_ref_bars.pop(bar.symbol, None)
            self.entry.rollback_entered_symbol(bar.symbol)
