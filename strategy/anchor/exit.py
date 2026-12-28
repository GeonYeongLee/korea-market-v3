"""Anchor Overnight Exit (NXT 08:30 profit LIMIT + KRX 08:55 opening-call fallback)."""

from __future__ import annotations

import logging
from datetime import date, datetime, time, timedelta

from core.krx_ticks import round_to_krx_tick
from engine.interfaces import IExitComponent
from engine.models import (
    OPEN_BLOCKED_BAR_SOURCES as _OPEN_BLOCKED_BAR_SOURCES,
    ExecutionMode,
    ExitSignal,
    MinuteBar,
    OrderType,
    Position,
    TickEvent,
    shift_from_0900,
)

logger = logging.getLogger("korea_market.strategy.anchor_exit")

_MAX_RAPID_ATTEMPTS = 3
_RETRY_INTERVAL = timedelta(minutes=5)
OPEN_AUCTION_RESERVE_TIME = time(8, 55)
_PM_EXIT_CUTOFF_TIME = time(8, 50)


class AnchorOvernightExitV4(IExitComponent):
    """Next-day exit: NXT profit-only LIMIT at premarket_exit_time, else KRX 08:55 auction."""

    name: str = "anchor_overnight_exit"
    hard_timeout: time | None = None

    def __init__(
        self,
        hold_minutes: int = 0,
        execution_mode: ExecutionMode = "pessimistic",
        *,
        deep_gap_exit_pct: float | None = None,
        premarket_exit_time: time | None = time(8, 30),
        premarket_profit_only: bool = True,
        premarket_collar_pct: float = 0.002,
    ) -> None:
        self.hold_minutes = int(hold_minutes)
        self.deep_gap_exit_pct = None if deep_gap_exit_pct is None else float(deep_gap_exit_pct)
        self.premarket_exit_time = premarket_exit_time
        self.premarket_profit_only = bool(premarket_profit_only)
        self.premarket_collar_pct = max(0.0, float(premarket_collar_pct))
        self.execution_mode: ExecutionMode = execution_mode
        self.hard_timeout: time | None = None
        self._market_open_time: time = time(9, 0)
        self._eff_hold_exit_time: time = self._hold_exit_time(time(9, 0))
        self._open_prices: dict[str, float] = {}
        self._pm_prices: dict[str, float] = {}
        self._pm_submitted: set[str] = set()
        self._pm_attempts: dict[str, int] = {}
        self._submitted: set[str] = set()
        self._attempts: dict[str, int] = {}
        self._last_failed_at: dict[str, datetime] = {}
        self._exhaustion_logged: set[str] = set()

    def _hold_exit_time(self, market_open_time: time) -> time:
        return shift_from_0900((datetime.combine(date(2026, 1, 1), time(9, 0)) + timedelta(minutes=self.hold_minutes)).time(), market_open_time)

    def on_day_open(
        self,
        current_date: date,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        if execution_mode is not None:
            self.execution_mode = execution_mode
        self._market_open_time = market_open_time
        self._eff_hold_exit_time = self._hold_exit_time(market_open_time)
        for store in (
            self._open_prices, self._pm_prices, self._pm_submitted, self._pm_attempts,
            self._submitted, self._attempts, self._last_failed_at, self._exhaustion_logged,
        ):
            store.clear()

    def note_regular_open_price(self, symbol: str, dt: datetime, price: float) -> float | None:
        if price <= 0.0 or dt.time() < self._market_open_time:
            return None
        if symbol not in self._open_prices:
            self._open_prices[symbol] = float(price)
        return self._open_prices[symbol]

    def recorded_open_price(self, symbol: str) -> float | None:
        return self._open_prices.get(symbol)

    def gap_pct_for(self, position: Position, open_px: float) -> float:
        return (
            (open_px - position.avg_price) / position.avg_price * 100.0
            if (position.avg_price > 0.0 and open_px > 0.0)
            else 0.0
        )

    def _is_immediate_exit_gap(self, gap_pct: float) -> bool:
        return gap_pct >= 0.0 or (self.deep_gap_exit_pct is not None and gap_pct <= self.deep_gap_exit_pct)

    def rollback_live_exit(
        self, symbol: str, *, is_krx_open: bool = False, at: datetime | None = None
    ) -> None:
        self._submitted.discard(symbol)
        if not is_krx_open:
            pm_cnt = self._pm_attempts.get(symbol, 0)
            if pm_cnt < _MAX_RAPID_ATTEMPTS:
                self._pm_submitted.discard(symbol)
            elif f"pm:{symbol}" not in self._exhaustion_logged:
                self._exhaustion_logged.add(f"pm:{symbol}")
                logger.warning("[NXT_PM_EXIT_EXHAUSTED] %s failed %d times; deferring to 08:55 KRX", symbol, pm_cnt)
        if at is not None:
            self._last_failed_at[symbol] = at
        cnt = self._attempts.get(symbol, 0)
        if cnt >= _MAX_RAPID_ATTEMPTS and symbol not in self._exhaustion_logged:
            self._exhaustion_logged.add(symbol)
            logger.error("[EXIT_SUBMIT_EXHAUSTED] %s failed %d times; 5m backoff", symbol, cnt)

    def _planned_action_due(self, sym: str, dt: datetime) -> bool:
        if sym in self._submitted:
            return False
        if self._attempts.get(sym, 0) < _MAX_RAPID_ATTEMPTS:
            return True
        last = self._last_failed_at.get(sym)
        if last is None:
            self._last_failed_at[sym] = dt
            return False
        return dt - last >= _RETRY_INTERVAL

    def on_position_opened(self, position: Position) -> None:
        position.phase, position.stop_loss_price, position.take_profit_price = 1, 0.0, 0.0
        if position.avg_price > 0.0:
            position.high_water_mark = max(position.high_water_mark, position.avg_price)

    def _is_carried_overnight(self, position: Position, eval_date: date) -> bool:
        return position.entry_dt is not None and eval_date > position.entry_dt.date()

    def _make_exit(
        self,
        pos: Position,
        dt: datetime,
        px: float,
        reason: str,
        *,
        order_type: OrderType = OrderType.MARKET,
        exchange: str = "KRX",
        is_auction: bool = False,
    ) -> ExitSignal:
        return ExitSignal(
            symbol=pos.symbol, dt=dt, order_type=order_type, target_price=px,
            exchange=exchange, is_auction=is_auction, reason=reason, strategy_id=pos.strategy_id,
        )

    def _build_nxt_pm_exit(self, pos: Position, dt: datetime, price: float) -> ExitSignal | None:
        if (
            self.premarket_exit_time is None
            or self._market_open_time != time(9, 0)
            or not bool(pos.metadata.get("is_nxt_eligible"))
            or pos.symbol in self._pm_submitted
            or self._pm_attempts.get(pos.symbol, 0) >= _MAX_RAPID_ATTEMPTS
            or not (self.premarket_exit_time <= dt.time() < _PM_EXIT_CUTOFF_TIME)
            or price <= 0.0
            or (self.premarket_profit_only and pos.avg_price > 0.0 and price < pos.avg_price)
        ):
            return None
        lim = float(round_to_krx_tick(price * (1.0 - self.premarket_collar_pct), side="SELL", round_mode="floor"))
        if lim <= 0.0:
            return None
        self._pm_submitted.add(pos.symbol)
        self._pm_attempts[pos.symbol] = self._pm_attempts.get(pos.symbol, 0) + 1
        reason = "NXT_PREMARKET_PROFIT_EXIT" if self.premarket_profit_only else "NXT_PREMARKET_EXIT"
        return self._make_exit(pos, dt, lim, reason, order_type=OrderType.LIMIT, exchange="NXT")

    def _planned_reserve_actions(
        self, positions: dict[str, Position], dt: datetime
    ) -> list[tuple[ExitSignal, bool]]:
        reserve_t = shift_from_0900(OPEN_AUCTION_RESERVE_TIME, self._market_open_time)
        if self.hold_minutes != 0 or dt.time() < reserve_t:
            return []
        actions: list[tuple[ExitSignal, bool]] = []
        for sym, pos in positions.items():
            if not (pos and pos.quantity > 0 and self._is_carried_overnight(pos, dt.date())):
                continue
            if not self._planned_action_due(sym, dt):
                continue
            self._submitted.add(sym)
            self._attempts[sym] = self._attempts.get(sym, 0) + 1
            px = pos.current_price if pos.current_price > 0.0 else pos.avg_price
            actions.append((self._make_exit(pos, dt, px, "KRX_OPEN_AUCTION_RESERVE_EXIT", is_auction=True), True))
        return actions

    def planned_live_exit_actions(
        self, positions: dict[str, Position], dt: datetime
    ) -> list[tuple[ExitSignal, bool]]:
        t = dt.time()
        if t < self._market_open_time:
            if self.premarket_exit_time is not None and self.premarket_exit_time <= t < _PM_EXIT_CUTOFF_TIME:
                out: list[tuple[ExitSignal, bool]] = []
                for sym, pos in positions.items():
                    if not (pos and pos.quantity > 0 and self._is_carried_overnight(pos, dt.date())):
                        continue
                    pm_px = self._pm_prices.get(sym, 0.0)
                    sig = self._build_nxt_pm_exit(pos, dt, pm_px) if pm_px > 0.0 else None
                    if sig is not None:
                        out.append((sig, False))
                return out
            return self._planned_reserve_actions(positions, dt)
        actions: list[tuple[ExitSignal, bool]] = []
        for sym, pos in positions.items():
            if not (pos and pos.quantity > 0 and self._is_carried_overnight(pos, dt.date())):
                continue
            if not self._planned_action_due(sym, dt):
                continue
            open_px = self._open_prices.get(sym)
            if open_px is not None:
                if self._is_immediate_exit_gap(self.gap_pct_for(pos, open_px)):
                    reason, target = "KRX_OPEN_GAP_EXIT", open_px
                elif t >= self._eff_hold_exit_time:
                    reason = "KRX_OPEN_GAP_NEG_HOLD_EXIT"
                    target = pos.current_price if pos.current_price > 0.0 else pos.avg_price
                else:
                    continue
            elif t >= self._eff_hold_exit_time and not (
                self.hold_minutes == 0 and t <= self._market_open_time
            ):
                reason = "KRX_OPEN_UNCONFIRMED_EXIT"
                target = pos.current_price if pos.current_price > 0.0 else pos.avg_price
            else:
                continue
            self._submitted.add(sym)
            self._attempts[sym] = self._attempts.get(sym, 0) + 1
            actions.append((self._make_exit(pos, dt, target, reason), True))
        return actions

    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        if bar is None and tick is None:
            return None
        eval_dt = bar.dt if bar is not None else tick.dt
        if not self._is_carried_overnight(position, eval_dt.date()):
            return None
        eval_time = eval_dt.time()
        if eval_time < self._market_open_time:
            px = (
                (bar.close if bar.volume > 0 else 0.0)
                if bar is not None
                else (tick.price if tick.volume > 0 else 0.0)
            )
            if px > 0.0:
                self._pm_prices[position.symbol] = float(px)
                return self._build_nxt_pm_exit(position, eval_dt, float(px))
            return None
        if bar is not None:
            if bar.volume <= 0 or bar.source in _OPEN_BLOCKED_BAR_SOURCES:
                return None
            open_px = self.note_regular_open_price(bar.symbol, bar.dt, bar.open)
            if open_px is None:
                return None
            if self.hold_minutes == 0:
                return self._make_exit(position, eval_dt, open_px, "KRX_OPEN_AUCTION_RESERVE_EXIT", is_auction=True)
            if self._is_immediate_exit_gap(self.gap_pct_for(position, open_px)):
                return self._make_exit(position, eval_dt, bar.close, "KRX_OPEN_GAP_EXIT")
            if eval_time < self._eff_hold_exit_time:
                return None
            return self._make_exit(position, eval_dt, bar.close, "KRX_OPEN_GAP_NEG_HOLD_EXIT")
        rec_open = self._open_prices.get(tick.symbol)
        if tick.krx_day_open <= 0.0 and tick.day_open <= 0.0 and rec_open is None:
            return None
        open_px = self.note_regular_open_price(
            tick.symbol, tick.dt, tick.krx_day_open or tick.day_open or rec_open or 0.0
        )
        if open_px is None or not self._planned_action_due(position.symbol, eval_dt):
            return None
        if self.hold_minutes == 0:
            sig = self._make_exit(position, eval_dt, open_px, "KRX_OPEN_AUCTION_RESERVE_EXIT", is_auction=True)
        elif self._is_immediate_exit_gap(self.gap_pct_for(position, open_px)):
            sig = self._make_exit(position, eval_dt, open_px, "KRX_OPEN_GAP_EXIT")
        elif eval_time >= self._eff_hold_exit_time:
            sig = self._make_exit(position, eval_dt, tick.price, "KRX_OPEN_GAP_NEG_HOLD_EXIT")
        else:
            return None
        self._submitted.add(position.symbol)
        self._attempts[position.symbol] = self._attempts.get(position.symbol, 0) + 1
        return sig
