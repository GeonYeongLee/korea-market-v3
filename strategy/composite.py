"""
Composite Strategy Orchestrator for Korea Market v4.
Assembles scanner, entry, and exit components and manages their order lifecycle.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time
from typing import Any

from engine.interfaces import IEntryComponent, IExitComponent, IScannerComponent
from engine.market_rules import IMarketRules, KrxEquityMarketRules
from engine.models import (
    EntrySignal,
    ExecutionMode,
    MinuteBar,
    OrderEvent,
    OrderSide,
    OrderStatus,
    Position,
    ScreenerCandidate,
    SessionSchedule,
    SymbolFeatures,
    is_balance_rejection,
)

logger = logging.getLogger("korea_market.strategy.composite")


class CompositeStrategyV4:
    """Unified composite strategy orchestrator (`anchor_overnight`, `day2_gapdown`, `combined`)."""

    def __init__(
        self,
        scanner: IScannerComponent,
        entry: IEntryComponent,
        exit_policy: IExitComponent,
        total_capital: float = 10_000_000.0,
        max_daily_positions: int = 2,
        base_slots: int = 2,
        dynamic_slots: bool = False,
        max_trades_per_day: int | None = None,
        execution_mode: ExecutionMode = "pessimistic",
        name: str = "CompositeStrategyV4",
        strategy_id: str = "default",
        allow_overnight: bool = False,
        enable_premarket: bool = False,
        market_rules: IMarketRules | None = None,
    ) -> None:
        self.scanner = scanner
        self.entry = entry
        self.exit_policy = exit_policy
        self.total_capital = float(total_capital)
        self.base_max_daily_positions = self.max_daily_positions = int(max_daily_positions)
        self.base_slots = int(base_slots)
        self.dynamic_slots = dynamic_slots
        self.max_trades_per_day = None if max_trades_per_day is None else int(max_trades_per_day)
        self.execution_mode: ExecutionMode = execution_mode
        self.name = name
        self.strategy_id = str(strategy_id or "default")
        self.allow_overnight = bool(allow_overnight)
        self.enable_premarket = bool(enable_premarket)
        self.market_rules: IMarketRules = market_rules or KrxEquityMarketRules()

        self.effective_capital: float = self.total_capital
        self.current_slot_notional: float = (
            self.effective_capital / self.max_daily_positions
            if self.max_daily_positions > 0
            else 0.0
        )
        self._active_positions: set[str] = set()
        self._pending_buy_symbols: set[str] = set()
        self._pending_sell_symbols: set[str] = set()
        self._daily_trade_count: int = 0
        self._pending_ref_bars: dict[str, dict[str, Any]] = {}
        self._rejection_counts: dict[str, int] = {}

    @property
    def _slots_in_use(self) -> int:
        # A symbol sits in both sets between submit and fill (optimistic lock);
        # count distinct symbols so one entry never consumes two slots.
        return len(self._active_positions | self._pending_buy_symbols)

    @property
    def is_daily_trading_completed(self) -> bool:
        if (
            self.max_trades_per_day is not None
            and self._daily_trade_count >= self.max_trades_per_day
        ):
            return True
        return self._slots_in_use >= self.max_daily_positions

    @property
    def uses_screener(self) -> bool:
        return bool(self.allow_overnight or getattr(self.scanner, "uses_screener", False))

    def should_continue_day(self, t: time) -> bool:
        """Returns True while this strategy may still scan/enter/hold to session cutoff."""
        return (
            self.allow_overnight or not self.is_daily_trading_completed
        ) and t <= self.cutoff_time

    def plan_screener_entries(
        self, raw_candidates: list[ScreenerCandidate], dt: datetime
    ) -> list[tuple[ScreenerCandidate, EntrySignal]]:
        """Selects cross-sectional screener winners and builds EntrySignals."""
        selected = self.scanner.select_from_screener(raw_candidates)
        if not selected:
            return []
        resolver = getattr(self.entry, "resolve_slot_notional", None)
        slot_notional = (
            resolver(len(selected), self.effective_capital, self.current_slot_notional)
            if callable(resolver)
            else self.current_slot_notional
        )
        planned: list[tuple[ScreenerCandidate, EntrySignal]] = []
        raw_notionals: list[float] = []
        for cand in selected:
            alloc_frac = cand.metadata.get("alloc_frac")
            cand_notional = (
                min(self.effective_capital, self.effective_capital * float(alloc_frac))
                if (alloc_frac is not None and float(alloc_frac) > 0.0)
                else slot_notional
            )
            raw_notionals.append(cand_notional)
        total_raw = sum(raw_notionals)
        scale = (
            self.effective_capital / total_raw
            if (self.effective_capital > 0.0 and total_raw > self.effective_capital)
            else 1.0
        )
        for cand, raw_notional in zip(selected, raw_notionals, strict=True):
            if self.is_daily_trading_completed:
                break
            sig = self.entry.evaluate_screener_entry(cand, dt, slot_notional=raw_notional * scale)
            if sig is not None:
                sig.strategy_id = self.strategy_id
                planned.append((cand, sig))
        return planned

    @property
    def cutoff_time(self) -> time:
        latest = max(
            getattr(self.scanner, "end_time", time(9, 15)),
            getattr(self.entry, "end_time", time(9, 15)),
        )
        total_min = min(23 * 60 + 59, latest.hour * 60 + latest.minute + 5)
        return time(total_min // 60, total_min % 60)

    def is_locked_out(self, symbol: str) -> bool:
        return self._rejection_counts.get(symbol, 0) >= 3

    def compute_order_quantity(
        self,
        collar_cap_price: float,
        available_cash: float | None = None,
        target_notional: float | None = None,
    ) -> int:
        notional = (
            min(self.effective_capital, float(target_notional))
            if (target_notional is not None and target_notional > 0.0)
            else self.current_slot_notional
        )
        unit_px = collar_cap_price * self.market_rules.contract_multiplier
        if notional <= 0.0 or unit_px <= 0.0:
            return 0
        target_qty = int(notional // (unit_px * 1.002))
        if available_cash is not None:
            return min(target_qty, max(0, int((available_cash * 0.995) // unit_px)))
        return target_qty

    @staticmethod
    def make_ref_bar_dict(bar: MinuteBar, signal: EntrySignal | None = None) -> dict[str, Any]:
        d: dict[str, Any] = {
            "open": bar.open,
            "high": bar.high,
            "low": bar.low,
            "close": bar.close,
            "dt": bar.dt,
            "turnover": bar.turnover,
            "volume": bar.volume,
        }
        if signal and "is_nxt_eligible" in signal.metadata:
            d["is_nxt_eligible"] = bool(signal.metadata["is_nxt_eligible"])
        return d

    def refresh_effective_capital(self, available_cash: float | None) -> None:
        """
        Recomputes slot notional from the available sizing basis (capped at
        simple-interest total_capital). Callers pass `AccountBalance.sizing_cash`
        (KIS max-orderable amount when present, else deposit cash).
        """
        if available_cash is not None and available_cash > 0.0:
            self.effective_capital = (
                available_cash * 0.995
                if available_cash < self.total_capital
                else self.total_capital
            )
        else:
            self.effective_capital = self.total_capital
        self.current_slot_notional = (
            self.effective_capital / self.max_daily_positions
            if self.max_daily_positions > 0
            else 0.0
        )
        if hasattr(self.entry, "target_notional"):
            self.entry.target_notional = self.current_slot_notional

    def on_day_open(
        self,
        context_or_date: Any,
        current_date: date | None = None,
        *,
        session: SessionSchedule | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        prev_closes: dict[str, float] | None = None,
        cash: float | None = None,
        execution_mode: ExecutionMode | None = None,
        carried_positions: dict[str, Position] | None = None,
    ) -> None:
        if isinstance(context_or_date, date) and current_date is None:
            d = context_or_date
        else:
            ctx, d = context_or_date, current_date
            if cash is None and ctx is not None and hasattr(ctx, "get_balance"):
                bal = ctx.get_balance()
                cash = bal.cash if bal else None

        if self.allow_overnight and carried_positions:
            self._active_positions = {sym for sym, p in carried_positions.items() if p.quantity > 0}
        else:
            self._active_positions.clear()
        self._pending_buy_symbols.clear()
        self._pending_sell_symbols.clear()
        self._daily_trade_count = 0
        self._pending_ref_bars.clear()
        self._rejection_counts.clear()

        if execution_mode is not None:
            self.execution_mode = execution_mode

        slots = self.base_max_daily_positions if not self.dynamic_slots else max(1, self.base_slots)
        self.max_daily_positions = max(0, slots)
        self.refresh_effective_capital(cash)

        m_open = session.market_open_time if session is not None else time(9, 0)
        m_close = session.market_close_time if session is not None else time(15, 30)
        self.scanner.on_day_open(
            d,
            prev_closes=prev_closes,
            features=features,
            market_open_time=m_open,
            market_close_time=m_close,
            execution_mode=self.execution_mode,
        )
        note_regime = getattr(self.scanner, "note_market_regime", None)
        if session is not None and callable(note_regime):
            note_regime(session.prev_ks_trend)
        self.entry.on_day_open(
            d, features=features, market_open_time=m_open, market_close_time=m_close
        )
        self.exit_policy.on_day_open(
            d,
            market_open_time=m_open,
            market_close_time=m_close,
            execution_mode=self.execution_mode,
        )

    def handle_order_event(self, event: OrderEvent, current_position: Position | None) -> None:
        if event.side == OrderSide.BUY:
            if event.status in (OrderStatus.REJECTED, OrderStatus.CANCELLED):
                self._pending_buy_symbols.discard(event.symbol)
                has_filled = (
                    bool(current_position and current_position.quantity > 0)
                    or event.filled_quantity > 0
                    or getattr(event, "cum_filled_quantity", 0) > 0
                )
                if not has_filled:
                    self._daily_trade_count = max(0, self._daily_trade_count - 1)
                    self._active_positions.discard(event.symbol)
                    is_terminal_rej = event.status == OrderStatus.REJECTED and (
                        is_balance_rejection(event.message)
                        or "BUY_LOCKOUT" in (event.message or "").upper()
                    )
                    rej_cnt = (
                        (3 if is_terminal_rej else self._rejection_counts.get(event.symbol, 0) + 1)
                        if event.status == OrderStatus.REJECTED
                        else 0
                    )
                    if event.status == OrderStatus.REJECTED:
                        self._rejection_counts[event.symbol] = rej_cnt
                    if event.status == OrderStatus.REJECTED and rej_cnt >= 3:
                        logger.error(
                            f"[REJECTION LOCKOUT] {event.symbol} rejected {rej_cnt}x today ({event.message})"
                        )
                    else:
                        self.entry.rollback_entered_symbol(event.symbol)
                self._pending_ref_bars.pop(event.symbol, None)
            elif event.status in (OrderStatus.FILLED, OrderStatus.PARTIALLY_FILLED):
                if event.status == OrderStatus.FILLED:
                    self._pending_buy_symbols.discard(event.symbol)
                self._active_positions.add(event.symbol)
                if current_position is not None:
                    self._apply_buy_fill_to_position(current_position, event)
        elif event.side == OrderSide.SELL and event.status in (
            OrderStatus.FILLED,
            OrderStatus.REJECTED,
            OrderStatus.CANCELLED,
        ):
            self._pending_sell_symbols.discard(event.symbol)
            if event.status == OrderStatus.FILLED and (
                current_position is None or current_position.quantity <= 0
            ):
                self._active_positions.discard(event.symbol)
        elif event.side == OrderSide.SELL and event.status == OrderStatus.PARTIALLY_FILLED:
            rb = getattr(self.exit_policy, "rollback_live_exit", None)
            if callable(rb):
                tag_u = (event.tag or "").upper()
                rb(
                    event.symbol,
                    is_krx_open=("KRX_OPEN" in tag_u or "KRX_FALLBACK" in tag_u),
                    at=event.dt,
                )

    def _apply_buy_fill_to_position(self, position: Position, event: OrderEvent) -> None:
        ref_bar = self._pending_ref_bars.get(event.symbol)
        if ref_bar:
            position.metadata.setdefault("ref_bar", ref_bar)
            if "is_nxt_eligible" in ref_bar:
                position.metadata.setdefault("is_nxt_eligible", bool(ref_bar["is_nxt_eligible"]))
        rb = ref_bar or position.metadata.get("ref_bar")
        rb_dt = rb.get("dt") if isinstance(rb, dict) else None
        if isinstance(rb_dt, datetime):
            rb_min = rb_dt.replace(second=0, microsecond=0)
            if (
                position.entry_dt is None
                or position.entry_dt.replace(second=0, microsecond=0) < rb_min
            ):
                position.entry_dt = rb_dt
        if self.strategy_id and not position.strategy_id:
            position.strategy_id = self.strategy_id
        if event.status == OrderStatus.FILLED:
            self._pending_ref_bars.pop(event.symbol, None)
        if position.stop_loss_price <= 0.0:
            self.exit_policy.on_position_opened(position)
