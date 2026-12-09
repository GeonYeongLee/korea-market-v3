"""
Anchor Overnight Exit Policy (NXT 08:00~08:50 Early TP + KRX 09:00 Open Exit) for Korea Market v4.
Pure synchronous, zero I/O, KRX tick compliant, with Dual-Bounds NXT simulation support.
"""

from __future__ import annotations

from datetime import date, datetime, time

from core.krx_ticks import round_to_krx_tick
from v4.interfaces import IExitComponent
from v4.models import (
    ExecutionMode,
    ExitSignal,
    MinuteBar,
    OrderType,
    Position,
    TickEvent,
    shift_from_0900,
)


class AnchorOvernightExitV4(IExitComponent):
    """
    Overnight close-to-open exit policy:
    1. Day 0: holds overnight across 15:30 (`hard_timeout=None`).
    2. Next day 08:00~08:50 NXT premarket: LIMIT TP at >= +`nxt_tp_pct` (default +7.0%) if NXT eligible.
    3. Next day 09:00 (or 10:00 late-open) KRX opening call auction: mandatory MARKET exit.
    """

    name: str = "anchor_overnight_exit"
    hard_timeout: time | None = None

    def __init__(
        self,
        nxt_tp_pct: float = 0.070,
        nxt_start_time: time = time(8, 0),
        nxt_end_time: time = time(8, 50),
        krx_auction_submit_time: time = time(8, 49, 30),
        open_exit_time: time = time(9, 0),
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.nxt_tp_pct = float(nxt_tp_pct)
        self.nxt_start_time = nxt_start_time
        self.nxt_end_time = nxt_end_time
        self.base_krx_auction_submit_time = krx_auction_submit_time
        self.base_open_exit_time = open_exit_time
        self.execution_mode: ExecutionMode = execution_mode
        self.hard_timeout: time | None = None

        self._market_open_time: time = time(9, 0)
        self._eff_krx_auction_submit_time: time = krx_auction_submit_time
        self._eff_open_exit_time: time = open_exit_time
        self._nxt_tp_submitted: set[str] = set()
        self._krx_open_submitted: set[str] = set()
        self._nxt_attempts: dict[str, int] = {}
        self._krx_attempts: dict[str, int] = {}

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
        self._eff_krx_auction_submit_time = shift_from_0900(
            self.base_krx_auction_submit_time, market_open_time
        )
        self._eff_open_exit_time = shift_from_0900(self.base_open_exit_time, market_open_time)
        self._nxt_tp_submitted.clear()
        self._krx_open_submitted.clear()
        self._nxt_attempts.clear()
        self._krx_attempts.clear()

    def rollback_live_exit(self, symbol: str, *, is_krx_open: bool = False) -> None:
        """Allows bounded retry (up to 3x) when a live NXT/KRX exit submission fails."""
        if is_krx_open:
            if self._krx_attempts.get(symbol, 0) < 3:
                self._krx_open_submitted.discard(symbol)
        elif self._nxt_attempts.get(symbol, 0) < 3:
            self._nxt_tp_submitted.discard(symbol)

    def compute_nxt_tp_price(self, position: Position) -> float:
        if position.avg_price <= 0.0:
            return 0.0
        return float(
            round_to_krx_tick(
                position.avg_price * (1.0 + self.nxt_tp_pct), side="SELL", round_mode="ceil"
            )
        )

    def on_position_opened(self, position: Position) -> None:
        position.phase = 1
        position.stop_loss_price = 0.0
        if position.avg_price > 0.0:
            position.high_water_mark = max(position.high_water_mark, position.avg_price)
            position.take_profit_price = self.compute_nxt_tp_price(position)

    def _is_carried_overnight(self, position: Position, eval_date: date) -> bool:
        return position.entry_dt is not None and eval_date > position.entry_dt.date()

    def _can_use_nxt_premarket(self, position: Position) -> bool:
        return self._market_open_time == time(9, 0) and bool(
            position.metadata.get("is_nxt_eligible", False)
        )

    def planned_live_exit_actions(
        self, positions: dict[str, Position], dt: datetime
    ) -> list[tuple[ExitSignal, bool]]:
        """Schedules 08:00~08:49:30 NXT resting LIMIT TP and >=08:50 KRX open auction MARKET exits."""
        actions: list[tuple[ExitSignal, bool]] = []
        t = dt.time()
        for sym, pos in positions.items():
            if not pos or pos.quantity <= 0 or not self._is_carried_overnight(pos, dt.date()):
                continue
            if self._can_use_nxt_premarket(pos) and self.nxt_start_time <= t < time(8, 49, 30):
                if sym not in self._nxt_tp_submitted:
                    tp_price = self.compute_nxt_tp_price(pos)
                    if tp_price > 0.0:
                        self._nxt_tp_submitted.add(sym)
                        self._nxt_attempts[sym] = self._nxt_attempts.get(sym, 0) + 1
                        actions.append(
                            (
                                ExitSignal(
                                    symbol=sym,
                                    dt=dt,
                                    order_type=OrderType.LIMIT,
                                    target_price=tp_price,
                                    exchange="NXT",
                                    is_auction=False,
                                    reason="NXT_0800_EARLY_TAKE_PROFIT",
                                    strategy_id=pos.strategy_id,
                                ),
                                False,
                            )
                        )
            elif t >= self._eff_krx_auction_submit_time and sym not in self._krx_open_submitted:
                self._krx_open_submitted.add(sym)
                self._krx_attempts[sym] = self._krx_attempts.get(sym, 0) + 1
                actions.append(
                    (
                        ExitSignal(
                            symbol=sym,
                            dt=dt,
                            order_type=OrderType.MARKET,
                            target_price=None,
                            exchange="KRX",
                            is_auction=True,
                            reason="KRX_0900_OPEN_EXIT",
                            strategy_id=pos.strategy_id,
                        ),
                        True,
                    )
                )
        return actions

    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        if bar is not None:
            eval_dt, b_open, b_high, b_vol = bar.dt, bar.open, bar.high, bar.volume
        elif tick is not None:
            eval_dt, b_open, b_high, b_vol = tick.dt, tick.price, tick.price, max(1, tick.volume)
        else:
            return None

        if not self._is_carried_overnight(position, eval_dt.date()):
            return None

        eval_time = eval_dt.time()
        if (
            self._can_use_nxt_premarket(position)
            and self.nxt_start_time <= eval_time < self.nxt_end_time
        ):
            tp_price = self.compute_nxt_tp_price(position)
            if tp_price > 0.0 and b_vol > 0 and b_high >= tp_price:
                exec_p = (
                    max(tp_price, float(round_to_krx_tick(b_open, side="SELL", round_mode="floor")))
                    if self.execution_mode == "optimistic" and b_open > tp_price
                    else tp_price
                )
                return ExitSignal(
                    symbol=position.symbol,
                    dt=eval_dt,
                    order_type=OrderType.LIMIT,
                    target_price=exec_p,
                    exchange="NXT",
                    is_auction=False,
                    reason="NXT_0800_EARLY_TAKE_PROFIT",
                    strategy_id=position.strategy_id,
                )
            return None

        if eval_time >= self._eff_open_exit_time:
            if bar is not None and bar.volume <= 0:
                return None
            exec_p = (
                b_open
                if bar is not None
                else (tick.price if tick is not None else position.current_price)
            )
            return ExitSignal(
                symbol=position.symbol,
                dt=eval_dt,
                order_type=OrderType.MARKET,
                target_price=exec_p,
                exchange="KRX",
                is_auction=True,
                reason="KRX_0900_OPEN_EXIT",
                strategy_id=position.strategy_id,
            )
        return None
