"""Anchor Overnight Exit (KRX regular-open gap hold) for Korea Market v4.
No premarket intervention: gap >= 0 exits at the regular open; gap < 0 is held
for hold_minutes from market open, then exits at the then-current price.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, time, timedelta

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

logger = logging.getLogger("korea_market.v4.strategy.anchor_exit")

# Bar sources whose `open` is NOT the KRX regular-session auction open and
# must never be recorded as it:
# - `kis_ws_un`: built from `H0UNCNT0` (UN) ticks; its open is the first
#   integrated/NXT trade price of the minute, not the KRX opening auction.
# - `daily_close_auction_fallback`: synthetic 15:30 close bar in backtests.
_OPEN_BLOCKED_BAR_SOURCES = frozenset({"kis_ws_un", "daily_close_auction_fallback"})

# Live submit retries: 3 rapid attempts, then one retry every 5 minutes
# forever (never a permanent stuck state) with an ERROR log per retry window.
_MAX_RAPID_ATTEMPTS = 3
_RETRY_INTERVAL = timedelta(minutes=5)


class AnchorOvernightExitV4(IExitComponent):
    """Next-day regular-open exit: immediate on gap >= 0, held 30m on gap < 0,
    except deep gaps (<= deep_gap_exit_pct) which exit at the open."""

    name: str = "anchor_overnight_exit"
    hard_timeout: time | None = None

    def __init__(
        self,
        hold_minutes: int = 30,
        execution_mode: ExecutionMode = "pessimistic",
        *,
        deep_gap_exit_pct: float | None = None,
    ) -> None:
        self.hold_minutes = int(hold_minutes)
        self.deep_gap_exit_pct = None if deep_gap_exit_pct is None else float(deep_gap_exit_pct)
        self.execution_mode: ExecutionMode = execution_mode
        self.hard_timeout: time | None = None
        self._market_open_time: time = time(9, 0)
        self._eff_hold_exit_time: time = self._hold_exit_time(time(9, 0))
        self._open_prices: dict[str, float] = {}
        self._submitted: set[str] = set()
        self._attempts: dict[str, int] = {}
        self._last_failed_at: dict[str, datetime] = {}
        self._exhaustion_logged: set[str] = set()

    def _hold_exit_time(self, market_open_time: time) -> time:
        """Hold expiry = regular open + hold_minutes, shifted to the session open.

        Computed dynamically from ``hold_minutes`` (never a literal clock time)
        so a non-default hold length or a shifted session open stays causal.
        """
        base = (
            datetime.combine(date(2026, 1, 1), time(9, 0)) + timedelta(minutes=self.hold_minutes)
        ).time()
        return shift_from_0900(base, market_open_time)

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
        self._open_prices.clear()
        self._submitted.clear()
        self._attempts.clear()
        self._last_failed_at.clear()
        self._exhaustion_logged.clear()

    def note_regular_open_price(self, symbol: str, dt: datetime, price: float) -> float | None:
        """Records only the first valid regular-session price for `symbol` today."""
        if price <= 0.0 or dt.time() < self._market_open_time:
            return None
        if symbol not in self._open_prices:
            self._open_prices[symbol] = float(price)
        return self._open_prices[symbol]

    def recorded_open_price(self, symbol: str) -> float | None:
        """Returns the first recorded regular-session open for `symbol` today."""
        return self._open_prices.get(symbol)

    def gap_pct_for(self, position: Position, open_px: float) -> float:
        if position.avg_price <= 0.0 or open_px <= 0.0:
            return 0.0
        return (open_px - position.avg_price) / position.avg_price * 100.0

    def _is_immediate_exit_gap(self, gap_pct: float) -> bool:
        """Immediate exit when gap >= 0, or a deep gap at/below the tier threshold."""
        if gap_pct >= 0.0:
            return True
        return self.deep_gap_exit_pct is not None and gap_pct <= self.deep_gap_exit_pct

    def rollback_live_exit(
        self, symbol: str, *, is_krx_open: bool = False, at: datetime | None = None
    ) -> None:
        """Re-opens the live exit for retry after a failed/partial submission.

        The first ``_MAX_RAPID_ATTEMPTS`` failures retry on the next pulse.
        After exhaustion the symbol stays submitted until the 5-minute
        backoff elapses (checked in ``planned_live_exit_actions``), so a
        broken broker/account/halted symbol can never strand the position
        for the rest of the day (P1-3).
        """
        self._submitted.discard(symbol)
        if at is not None:
            self._last_failed_at[symbol] = at
        if self._attempts.get(symbol, 0) >= _MAX_RAPID_ATTEMPTS and symbol not in (
            self._exhaustion_logged
        ):
            self._exhaustion_logged.add(symbol)
            logger.error(
                "[EXIT_SUBMIT_EXHAUSTED] %s live exit failed %d times; "
                "switching to 5-minute-interval retries (never fully stuck)",
                symbol,
                self._attempts.get(symbol, 0),
            )

    def _planned_action_due(self, sym: str, dt: datetime) -> bool:
        """True when a planned exit for `sym` may fire at pulse `dt`.

        Rapid retries (attempts < 3) fire on every pulse. Once exhausted,
        the exit re-enters the loop at most once per ``_RETRY_INTERVAL``
        (measured from the last failure timestamp, or from the first
        such pulse when no timestamp was recorded) and logs an ERROR.
        """
        if sym in self._submitted:
            return False
        if self._attempts.get(sym, 0) < _MAX_RAPID_ATTEMPTS:
            return True
        last = self._last_failed_at.get(sym)
        if last is None:
            self._last_failed_at[sym] = dt
            logger.error(
                "[EXIT_SUBMIT_RETRY_WAIT] %s exhausted; next retry after %s",
                sym,
                dt + _RETRY_INTERVAL,
            )
            return False
        if dt - last >= _RETRY_INTERVAL:
            logger.error(
                "[EXIT_SUBMIT_RETRY] %s still unfilled after %d failed attempts; "
                "re-entering exit submission loop",
                sym,
                self._attempts.get(sym, 0),
            )
            return True
        return False

    def on_position_opened(self, position: Position) -> None:
        position.phase = 1
        position.stop_loss_price = 0.0
        position.take_profit_price = 0.0
        if position.avg_price > 0.0:
            position.high_water_mark = max(position.high_water_mark, position.avg_price)

    def _is_carried_overnight(self, position: Position, eval_date: date) -> bool:
        return position.entry_dt is not None and eval_date > position.entry_dt.date()

    def _make_exit(
        self, position: Position, dt: datetime, target_price: float, reason: str
    ) -> ExitSignal:
        return ExitSignal(
            symbol=position.symbol,
            dt=dt,
            order_type=OrderType.MARKET,
            target_price=target_price,
            exchange="KRX",
            is_auction=False,
            reason=reason,
            strategy_id=position.strategy_id,
        )

    def planned_live_exit_actions(
        self, positions: dict[str, Position], dt: datetime
    ) -> list[tuple[ExitSignal, bool]]:
        """Schedules regular-open exits; premarket actions are always empty.

        Unconfirmed-open fail-safe: an open price that never gets recorded
        must NOT force an early market exit at ``open_confirm_grace`` — the
        grace window is only a recording-retry allowance. The fail-safe
        fires only at/after ``_eff_hold_exit_time`` (regular open +
        ``hold_minutes``); before that, unrecorded symbols simply wait, so
        a late-recorded open price can still drive the normal gap decision.
        """
        actions: list[tuple[ExitSignal, bool]] = []
        t = dt.time()
        if t < self._market_open_time:
            return actions
        for sym, pos in positions.items():
            if not pos or pos.quantity <= 0 or not self._is_carried_overnight(pos, dt.date()):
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
            elif t >= self._eff_hold_exit_time:
                # Fail-safe only after the full hold window: before that,
                # wait (a late-recorded open still drives the gap decision).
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
            return None
        if bar is not None:
            # The confirmed KRX open is recorded ONLY from a traded regular
            # bar (volume > 0) whose source can carry the auction open
            # (parquet / J-bar / REST). A zero-volume bar's `open` is a
            # vendor placeholder (usually the previous close) and an UN
            # (`kis_ws_un`) bar's `open` is the first integrated trade —
            # neither may lock the gap sign (P0-2 / P0-1); live instead
            # waits for the J-quote minute pulse.
            if bar.volume <= 0 or bar.source in _OPEN_BLOCKED_BAR_SOURCES:
                return None
            open_px = self.note_regular_open_price(bar.symbol, bar.dt, bar.open)
            if open_px is None:
                return None
            if self._is_immediate_exit_gap(self.gap_pct_for(position, open_px)):
                return self._make_exit(position, eval_dt, open_px, "KRX_OPEN_GAP_EXIT")
            if eval_time < self._eff_hold_exit_time:
                return None
            return self._make_exit(position, eval_dt, bar.close, "KRX_OPEN_GAP_NEG_HOLD_EXIT")
        if tick is None:
            return None
        # NXT ticks carry no KRX open (`krx_day_open`/`day_open` == 0): never
        # record the tick price as the KRX open (it would mis-sign the gap).
        # Wait for the authoritative J quote recorded by the tick handler
        # (or a later bar); the hold-expiry fail-safe still fires meanwhile.
        recorded_open = self._open_prices.get(tick.symbol)
        if tick.krx_day_open <= 0.0 and tick.day_open <= 0.0 and recorded_open is None:
            return None
        open_px = self.note_regular_open_price(
            tick.symbol, tick.dt, tick.krx_day_open or tick.day_open or recorded_open or 0.0
        )
        if open_px is None:
            return None
        if self._is_immediate_exit_gap(self.gap_pct_for(position, open_px)):
            return self._make_exit(position, eval_dt, open_px, "KRX_OPEN_GAP_EXIT")
        if eval_time >= self._eff_hold_exit_time:
            return self._make_exit(position, eval_dt, tick.price, "KRX_OPEN_GAP_NEG_HOLD_EXIT")
        return None
