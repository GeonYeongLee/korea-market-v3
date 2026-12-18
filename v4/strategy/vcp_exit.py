"""
VCP Intraday Exit Policy for Korea Market v4.
Pure synchronous, zero I/O, monotonic -4.5% SL, strict pessimistic SL-first ambiguity,
and hard intraday liquidation at 15:18 (16:18 on CSAT) before anchor_overnight auction.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta

from core.krx_ticks import round_to_krx_tick
from v4.interfaces import IExitComponent
from v4.models import ExecutionMode, ExitSignal, MinuteBar, OrderType, Position, TickEvent


class VcpIntradayExitV4(IExitComponent):
    """Fixed -4.5% SL + 15:18 EOD exit releasing 100% cash before 15:20 anchor auction."""

    name: str = "VcpIntradayExitV4"

    def __init__(
        self,
        *,
        sl_pct: float = 0.045,
        eod_minutes_before_close: int = 12,
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.sl_pct = float(sl_pct)
        self.eod_minutes_before_close = int(eod_minutes_before_close)
        self.execution_mode: ExecutionMode = execution_mode
        self._bar_timeout: time = time(15, 18)
        self.hard_timeout: time = time(15, 19)

    def on_day_open(
        self,
        current_date: date,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        _ = market_open_time
        if execution_mode is not None:
            self.execution_mode = execution_mode
        close_dt = datetime.combine(current_date, market_close_time)
        self._bar_timeout = (close_dt - timedelta(minutes=self.eod_minutes_before_close)).time()
        self.hard_timeout = (close_dt - timedelta(minutes=max(1, self.eod_minutes_before_close - 1))).time()

    def on_position_opened(self, position: Position) -> None:
        if position.avg_price <= 0.0:
            return
        position.phase = max(position.phase, 1)
        init_sl = float(round_to_krx_tick(position.avg_price * (1.0 - self.sl_pct), "SELL", "floor"))
        position.stop_loss_price = max(position.stop_loss_price, init_sl)
        position.take_profit_price = 0.0
        position.high_water_mark = max(position.high_water_mark, position.avg_price)

    def apply_fill_targets(self, position: Position) -> None:
        if position.avg_price <= 0.0:
            return
        fill_sl = float(round_to_krx_tick(position.avg_price * (1.0 - self.sl_pct), "SELL", "floor"))
        position.stop_loss_price = max(position.stop_loss_price, fill_sl)
        position.high_water_mark = max(position.high_water_mark, position.avg_price)

    def elevate_to_phase2(self, position: Position, ref_bar: MinuteBar | None = None) -> None:
        _ = ref_bar
        position.phase = max(position.phase, 2)
        if position.stop_loss_price <= 0.0 and position.avg_price > 0.0:
            self.on_position_opened(position)

    def evaluate_exit(
        self,
        position: Position,
        bar: MinuteBar | None = None,
        tick: TickEvent | None = None,
    ) -> ExitSignal | None:
        if position.quantity <= 0 or position.avg_price <= 0.0:
            return None
        if position.stop_loss_price <= 0.0:
            self.on_position_opened(position)
        sl = position.stop_loss_price

        if bar is not None:
            if bar.is_premarket:
                return None
            # Hard EOD liquidation always runs on bar close even if low volume
            if bar.volume > 0 and sl > 0.0 and bar.low <= sl:
                return ExitSignal(
                    symbol=position.symbol,
                    dt=bar.dt,
                    order_type=OrderType.MARKET,
                    target_price=sl,
                    reason="VCP_STOP_LOSS",
                )
            if bar.time >= self._bar_timeout:
                px = bar.close if bar.close > 0.0 else (position.current_price or position.avg_price)
                return ExitSignal(
                    symbol=position.symbol,
                    dt=bar.dt,
                    order_type=OrderType.MARKET,
                    target_price=px,
                    reason="HARD_TIMEOUT_1518",
                )
            if bar.volume > 0 and bar.high > position.high_water_mark:
                position.high_water_mark = float(bar.high)
            return None

        if tick is not None:
            if tick.price <= 0.0:
                return None
            if sl > 0.0 and tick.price <= sl:
                return ExitSignal(
                    symbol=position.symbol,
                    dt=tick.dt,
                    order_type=OrderType.MARKET,
                    target_price=sl,
                    reason="VCP_STOP_LOSS",
                )
            if tick.dt.time() >= self._bar_timeout:
                return ExitSignal(
                    symbol=position.symbol,
                    dt=tick.dt,
                    order_type=OrderType.MARKET,
                    target_price=tick.price,
                    reason="HARD_TIMEOUT_1518",
                )
            if tick.price > position.high_water_mark:
                position.high_water_mark = float(tick.price)
        return None
