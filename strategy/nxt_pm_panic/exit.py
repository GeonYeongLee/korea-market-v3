"""
NXT Premarket Open-Panic Exit Policy (`08:30` NXT LIMIT + `08:55` KRX Auction Safety Fallback).
Pure sync, Zero-I/O DIP compliant (<= 300 lines).
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

from core.krx_ticks import round_to_krx_tick
from engine.interfaces import IExitComponent
from engine.models import ExecutionMode, ExitSignal, MinuteBar, OrderType, Position, TickEvent

_MAX_RAPID_ATTEMPTS = 3
_RETRY_INTERVAL = timedelta(minutes=5)


class NxtPmPanicExitV4(IExitComponent):
    """
    Causal exit policy for `nxt_pm_panic_mr`:
      - Bar 0 (`ev_min <= entry_min`): suppressed (no exit).
      - `08:30` (`entry_min + hold_minutes`) to `08:49`: `LIMIT` SELL on `exchange="NXT"`
        with protective `sell_collar_pct` (`0.2%`).
      - `>= 08:55`: cancels resting NXT sell (`cancel_sells=True`) and submits KRX
        opening-auction `MARKET` SELL fallback so no position leaks into regular open.
    """

    name: str = "nxt_pm_panic_exit"

    def __init__(
        self,
        hold_minutes: int = 28,
        pm_cutoff: time = time(8, 49),
        hard_timeout: time = time(8, 55),
        sell_collar_pct: float = 0.002,
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.hold_minutes = max(1, int(hold_minutes))
        self.pm_cutoff: time = min(pm_cutoff, time(8, 49))
        self.hard_timeout: time = min(hard_timeout, time(8, 55))
        self.sell_collar_pct = max(0.0, float(sell_collar_pct))
        self.execution_mode: ExecutionMode = execution_mode

        self._pm_submitted: set[str] = set()
        self._pm_attempts: dict[str, int] = {}
        self._fallback_submitted: set[str] = set()
        self._fallback_attempts: dict[str, int] = {}
        self._last_failed_at: dict[str, datetime] = {}

    def on_day_open(
        self,
        current_date: date,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        _ = (current_date, market_open_time, market_close_time)
        if execution_mode is not None:
            self.execution_mode = execution_mode
        for store in (
            self._pm_submitted,
            self._pm_attempts,
            self._fallback_submitted,
            self._fallback_attempts,
            self._last_failed_at,
        ):
            store.clear()

    def on_position_opened(self, position: Position) -> None:
        position.stop_loss_price = 0.0
        position.take_profit_price = 0.0
        position.phase = 1

    def rollback_live_exit(
        self, symbol: str, *, is_krx_open: bool = False, at: datetime | None = None
    ) -> None:
        if is_krx_open:
            self._fallback_submitted.discard(symbol)
        else:
            self._pm_submitted.discard(symbol)
        if at is not None:
            self._last_failed_at[symbol] = at

    def _can_retry(
        self, submitted: set[str], attempts: dict[str, int], symbol: str, dt: datetime
    ) -> bool:
        if symbol in submitted:
            return False
        if attempts.get(symbol, 0) < _MAX_RAPID_ATTEMPTS:
            return True
        last_fail = self._last_failed_at.get(symbol)
        return last_fail is not None and (dt - last_fail) >= _RETRY_INTERVAL

    def _is_pm_due(self, position: Position, dt: datetime) -> bool:
        if dt.time() >= self.pm_cutoff:
            return False
        if position.entry_dt is None:
            return False
        entry_min = position.entry_dt.replace(second=0, microsecond=0)
        return dt >= entry_min + timedelta(minutes=self.hold_minutes)

    def _build_pm_exit(self, symbol: str, dt: datetime, price: float) -> ExitSignal | None:
        if price <= 0.0:
            return None
        lim = float(
            round_to_krx_tick(price * (1.0 - self.sell_collar_pct), side="SELL", round_mode="floor")
        )
        if lim <= 0.0:
            return None
        return ExitSignal(
            symbol=symbol,
            dt=dt,
            reason="NXT_PM_PANIC_TIME_EXIT",
            target_price=lim,
            order_type=OrderType.LIMIT,
            exchange="NXT",
            is_auction=False,
        )

    @staticmethod
    def _build_krx_fallback(symbol: str, dt: datetime, price: float) -> ExitSignal:
        return ExitSignal(
            symbol=symbol,
            dt=dt,
            reason="NXT_PM_PANIC_KRX_FALLBACK_EXIT",
            target_price=price,
            order_type=OrderType.MARKET,
            exchange="KRX",
            is_auction=True,
        )

    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        if position.quantity <= 0 or position.avg_price <= 0.0:
            return None
        ev_dt = tick.dt if tick is not None else (bar.dt if bar is not None else None)
        if ev_dt is None:
            return None
        entry_min = position.entry_dt.replace(second=0, microsecond=0) if position.entry_dt else None
        if entry_min is not None and ev_dt.replace(second=0, microsecond=0) <= entry_min:
            return None

        if tick is not None:
            if tick.price <= 0.0:
                return None
            px = tick.price
        elif bar is not None and bar.volume > 0 and bar.close > 0.0:
            px = bar.close
        else:
            return None

        if ev_dt.time() >= self.hard_timeout:
            return self._build_krx_fallback(position.symbol, ev_dt, px)
        if self._is_pm_due(position, ev_dt):
            return self._build_pm_exit(position.symbol, ev_dt, px)
        return None

    def planned_live_exit_actions(
        self, positions: dict[str, Position], dt: datetime
    ) -> list[tuple[ExitSignal, bool]]:
        actions: list[tuple[ExitSignal, bool]] = []
        t = dt.time()
        for sym, pos in sorted(positions.items()):
            if pos.quantity <= 0:
                continue
            px = pos.current_price if pos.current_price > 0.0 else pos.avg_price
            if t >= self.hard_timeout:
                if self._can_retry(self._fallback_submitted, self._fallback_attempts, sym, dt):
                    self._fallback_submitted.add(sym)
                    self._fallback_attempts[sym] = self._fallback_attempts.get(sym, 0) + 1
                    actions.append((self._build_krx_fallback(sym, dt, px), True))
            elif self._is_pm_due(pos, dt) and self._can_retry(
                self._pm_submitted, self._pm_attempts, sym, dt
            ):
                sig = self._build_pm_exit(sym, dt, px)
                if sig is not None:
                    self._pm_submitted.add(sym)
                    self._pm_attempts[sym] = self._pm_attempts.get(sym, 0) + 1
                    actions.append((sig, False))
        return actions
