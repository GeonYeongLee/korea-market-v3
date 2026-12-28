"""
Opening Panic Mean-Reversion Exit Policy (v4 Lego Block).
`09:10` time exit (`hold_minutes=10`, hard timeout `<= 09:14`, 0% overlap with `day2_gapdown`)
with optional Bar-0 SL-only and Bar-1+ Dual-Bounds SL/TP brackets.
Pure sync, Zero-I/O DIP compliant (<= 300 lines).
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

from core.krx_ticks import round_to_krx_tick
from engine.interfaces import IExitComponent
from engine.models import ExecutionMode, ExitSignal, MinuteBar, OrderType, Position, TickEvent

_MAX_RAPID_ATTEMPTS = 3
_RETRY_INTERVAL = timedelta(minutes=5)


class OpenPanicExitV4(IExitComponent):
    """
    Causal exit policy for `open_panic_mr`:
      - Bar 0 (`ev_min <= entry_min`): Emergency SL ONLY when `sl_pct > 0` (no TP, no time exit).
      - Bar 1+ (`ev_min > entry_min`): Optional Dual-Bounds SL (`MARKET`) vs TP (`LIMIT` 0-slip),
        plus scheduled time exit (`hold_minutes`, hard-capped at `<= 09:14`) via `MARKET` SELL.
    """

    name: str = "open_panic_exit"

    def __init__(
        self,
        hold_minutes: int = 10,
        hard_timeout: time = time(9, 14),
        sl_pct: float = 0.0,
        tp_pct: float = 0.0,
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.hold_minutes = max(1, int(hold_minutes))
        self.hard_timeout: time = min(hard_timeout, time(9, 14))
        self.sl_pct = max(0.0, float(sl_pct))
        self.tp_pct = max(0.0, float(tp_pct))
        self.execution_mode: ExecutionMode = execution_mode

        self._submitted: set[str] = set()
        self._attempts: dict[str, int] = {}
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
        self._submitted.clear()
        self._attempts.clear()
        self._last_failed_at.clear()

    def on_position_opened(self, position: Position) -> None:
        if position.avg_price <= 0.0:
            return
        position.stop_loss_price = (
            float(
                round_to_krx_tick(
                    position.avg_price * (1.0 - self.sl_pct), side="SELL", round_mode="floor"
                )
            )
            if self.sl_pct > 0.0
            else 0.0
        )
        position.take_profit_price = (
            float(
                round_to_krx_tick(
                    position.avg_price * (1.0 + self.tp_pct), side="SELL", round_mode="ceil"
                )
            )
            if self.tp_pct > 0.0
            else 0.0
        )
        position.phase = 1

    def rollback_live_exit(
        self, symbol: str, *, is_krx_open: bool = False, at: datetime | None = None
    ) -> None:
        _ = is_krx_open
        self._submitted.discard(symbol)
        if at is not None:
            self._last_failed_at[symbol] = at

    def _can_retry(self, symbol: str, dt: datetime) -> bool:
        if symbol in self._submitted:
            return False
        if self._attempts.get(symbol, 0) < _MAX_RAPID_ATTEMPTS:
            return True
        last_fail = self._last_failed_at.get(symbol)
        return last_fail is not None and (dt - last_fail) >= _RETRY_INTERVAL

    def _mark_submitted(self, symbol: str) -> None:
        self._submitted.add(symbol)
        self._attempts[symbol] = self._attempts.get(symbol, 0) + 1

    def _ensure_targets(self, position: Position) -> tuple[float, float]:
        if (self.sl_pct > 0.0 and position.stop_loss_price <= 0.0) or (
            self.tp_pct > 0.0 and position.take_profit_price <= 0.0
        ):
            self.on_position_opened(position)
        return position.stop_loss_price, position.take_profit_price

    @staticmethod
    def _make_exit(
        symbol: str,
        dt: datetime,
        reason: str,
        target_price: float,
        order_type: OrderType = OrderType.MARKET,
    ) -> ExitSignal:
        return ExitSignal(
            symbol=symbol, dt=dt, reason=reason, target_price=target_price, order_type=order_type
        )

    def _is_time_due(self, position: Position, dt: datetime) -> bool:
        if dt.time() >= self.hard_timeout:
            return True
        if position.entry_dt is None:
            return False
        entry_min = position.entry_dt.replace(second=0, microsecond=0)
        return dt >= entry_min + timedelta(minutes=self.hold_minutes)

    def _resolve_bracket(
        self,
        symbol: str,
        dt: datetime,
        *,
        hit_sl: bool,
        hit_tp: bool,
        sl_exec_px: float,
        tp_px: float,
        is_bar0: bool,
    ) -> ExitSignal | None:
        if is_bar0:
            return self._make_exit(symbol, dt, "OPEN_PANIC_BAR0_SL", sl_exec_px) if hit_sl else None
        order = ("sl", "tp") if self.execution_mode == "pessimistic" else ("tp", "sl")
        for leg in order:
            if leg == "sl" and hit_sl:
                return self._make_exit(symbol, dt, "OPEN_PANIC_SL", sl_exec_px)
            if leg == "tp" and hit_tp:
                return self._make_exit(symbol, dt, "OPEN_PANIC_TP_LIMIT", tp_px, OrderType.LIMIT)
        return None

    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        if position.quantity <= 0 or position.avg_price <= 0.0:
            return None
        sl_px, tp_px = self._ensure_targets(position)
        ev_dt = tick.dt if tick is not None else (bar.dt if bar is not None else None)
        if ev_dt is None:
            return None
        entry_min = position.entry_dt.replace(second=0, microsecond=0) if position.entry_dt else None
        is_bar0 = entry_min is not None and ev_dt.replace(second=0, microsecond=0) <= entry_min

        if tick is not None:
            if tick.price <= 0.0:
                return None
            sig = self._resolve_bracket(
                position.symbol,
                tick.dt,
                hit_sl=self.sl_pct > 0.0 and sl_px > 0.0 and tick.price <= sl_px,
                hit_tp=self.tp_pct > 0.0 and tp_px > 0.0 and tick.price >= tp_px,
                sl_exec_px=tick.price,
                tp_px=tp_px,
                is_bar0=is_bar0,
            )
            if sig is not None:
                return sig
            if not is_bar0 and self._is_time_due(position, tick.dt):
                return self._make_exit(position.symbol, tick.dt, "OPEN_PANIC_TIME_EXIT", tick.price)
            return None

        if bar is not None and bar.volume > 0:
            sig = self._resolve_bracket(
                position.symbol,
                bar.dt,
                hit_sl=self.sl_pct > 0.0 and sl_px > 0.0 and bar.low <= sl_px,
                hit_tp=self.tp_pct > 0.0 and tp_px > 0.0 and bar.high >= tp_px,
                sl_exec_px=min(bar.open, sl_px),
                tp_px=tp_px,
                is_bar0=is_bar0,
            )
            if sig is not None:
                return sig
            if not is_bar0 and self._is_time_due(position, bar.dt):
                return self._make_exit(position.symbol, bar.dt, "OPEN_PANIC_TIME_EXIT", bar.close)
        return None

    def planned_live_exit_actions(
        self, positions: dict[str, Position], dt: datetime
    ) -> list[tuple[ExitSignal, bool]]:
        actions: list[tuple[ExitSignal, bool]] = []
        for sym, pos in sorted(positions.items()):
            if pos.quantity <= 0 or not self._can_retry(sym, dt):
                continue
            sl_px, _ = self._ensure_targets(pos)
            px = pos.current_price if pos.current_price > 0.0 else pos.avg_price
            if self._is_time_due(pos, dt):
                self._mark_submitted(sym)
                actions.append((self._make_exit(sym, dt, "OPEN_PANIC_TIME_EXIT", px), True))
            elif self.sl_pct > 0.0 and sl_px > 0.0 and 0.0 < pos.current_price <= sl_px:
                self._mark_submitted(sym)
                actions.append((self._make_exit(sym, dt, "OPEN_PANIC_SL", pos.current_price), True))
        return actions
