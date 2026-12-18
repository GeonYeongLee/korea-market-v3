"""
VCP Intraday Leader Breakout Scanner for Korea Market v4.
Pure synchronous, zero I/O, zero lookahead: tracks regular-session OHLCV/VWAP
and detects 15-minute tight VCP consolidations breaking 20d/60d highs on Top-10 leaders.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta

from v4.interfaces import IScannerComponent
from v4.models import (
    ConditionCandidate,
    ExecutionMode,
    IntradaySnapshot,
    MinuteBar,
    SymbolFeatures,
    shift_from_0900,
)


@dataclass(slots=True)
class _SymState:
    day_open: float = 0.0
    day_high: float = 0.0
    prev_day_high: float = 0.0
    day_low: float = 0.0
    cum_reg_to: float = 0.0
    cum_reg_vol: int = 0
    last_dt: datetime | None = None
    last_eval_dt: datetime | None = None
    bars: deque[MinuteBar] = field(default_factory=lambda: deque(maxlen=25))


class VcpIntradayScannerV4(IScannerComponent):
    """Pure sync scanner for causal AM_VCP20 (20d) & VCP60_R15 (60d+RVOL) breakouts."""

    name: str = "VcpIntradayScannerV4"
    seed_history_limit: int = 400

    def __init__(
        self,
        *,
        max_rank: int = 10,
        min_adto20: float = 10_000_000_000.0,
        box_len: int = 15,
        max_box_pct: float = 0.015,
        min_chg_pct: float = 2.0,
        max_chg_pct: float = 10.0,
        max_shadow: float = 0.20,
        min_rvol_60d: float = 1.5,
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.max_rank = int(max_rank)
        self.min_adto20 = float(min_adto20)
        self.box_len = int(box_len)
        self.max_box_pct = float(max_box_pct)
        self.min_chg_pct = float(min_chg_pct)
        self.max_chg_pct = float(max_chg_pct)
        self.max_shadow = float(max_shadow)
        self.min_rvol_60d = float(min_rvol_60d)
        self.execution_mode: ExecutionMode = execution_mode

        self.start_time: time = time(9, 0)
        self.end_time: time = time(14, 21)
        self._current_date: date | None = None
        self._market_open_time: time = time(9, 0)
        self._market_close_time: time = time(15, 30)
        self._prev_closes: dict[str, float] = {}
        self._features: dict[str, SymbolFeatures] = {}
        self._states: dict[str, _SymState] = {}
        self._ranks: dict[str, int] = {}
        self._armed: dict[str, tuple[str, datetime]] = {}
        self._disqualified: set[str] = set()
        self._blocked_slots_fn = None

    def set_slot_check_fn(self, fn: Callable[[], set[str]]) -> None:
        self._blocked_slots_fn = fn

    def on_day_open(
        self,
        current_date: date,
        prev_closes: dict[str, float] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        if execution_mode is not None:
            self.execution_mode = execution_mode
        self._current_date = current_date
        self._market_open_time = market_open_time
        self._market_close_time = market_close_time
        self._prev_closes = dict(prev_closes) if prev_closes else {}
        self._features = dict(features) if features else {}
        self._states.clear()
        self._ranks.clear()
        self._armed.clear()
        self._disqualified.clear()
        self.start_time = market_open_time
        shifted_end = shift_from_0900(time(14, 21), market_open_time)
        close_cap = (
            datetime.combine(current_date, market_close_time) - timedelta(minutes=15)
        ).time()
        self.end_time = min(shifted_end, close_cap)

    def update_turnover_ranks(self, ranks: dict[str, int]) -> None:
        self._ranks.clear()
        self._ranks.update(ranks)

    def register_day_open(
        self, symbol: str, day_open: float, krx_day_low: float = 0.0, prev_close: float = 0.0
    ) -> None:
        st = self._states.setdefault(symbol, _SymState())
        if day_open > 0.0 and st.day_open <= 0.0:
            st.day_open = float(day_open)
        if krx_day_low > 0.0 and (st.day_low <= 0.0 or krx_day_low < st.day_low):
            st.day_low = float(krx_day_low)
        if prev_close > 0.0 and self._prev_closes.get(symbol, 0.0) <= 0.0:
            self._prev_closes[symbol] = float(prev_close)

    def get_day_open(self, symbol: str) -> float | None:
        st = self._states.get(symbol)
        return st.day_open if (st and st.day_open > 0.0) else None

    def get_prev_close(self, symbol: str) -> float | None:
        pc = self._prev_closes.get(symbol, 0.0)
        return pc if pc > 0.0 else None

    def get_entry_context(self, symbol: str) -> dict[str, object]:
        arm = self._armed.get(symbol)
        if arm is None:
            return {}
        return {"vcp_slot": arm[0], "armed_dt": arm[1]}

    def is_disqualified(self, symbol: str) -> bool:
        return symbol in self._disqualified

    def get_reject_reason(self, symbol: str) -> str | None:
        return "LOW_ADTO20" if symbol in self._disqualified else None

    def seed_symbol_history(
        self, symbol: str, recent_bars: list[MinuteBar], snapshot: IntradaySnapshot | None
    ) -> None:
        st = self._states.setdefault(symbol, _SymState())
        for b in recent_bars:
            self._ingest_regular_bar(symbol, b)
        if snapshot is not None:
            if snapshot.day_open > 0.0 and st.day_open <= 0.0:
                st.day_open = float(snapshot.day_open)
            if snapshot.day_high > st.day_high:
                st.day_high = float(snapshot.day_high)
                if st.prev_day_high <= 0.0 or (st.bars and float(st.bars[-1].high) < st.day_high):
                    st.prev_day_high = float(snapshot.day_high)
            if snapshot.day_low > 0.0 and (st.day_low <= 0.0 or snapshot.day_low < st.day_low):
                st.day_low = float(snapshot.day_low)
            if snapshot.prev_close > 0.0 and self._prev_closes.get(symbol, 0.0) <= 0.0:
                self._prev_closes[symbol] = float(snapshot.prev_close)

    def evaluate_candidate(
        self,
        cand: ConditionCandidate,
        snapshot: IntradaySnapshot | None = None,
        recent_bars: list[MinuteBar] | None = None,
    ) -> bool:
        _ = recent_bars
        sym = cand.symbol
        if cand.turnover_rank > 0:
            self._ranks[sym] = int(cand.turnover_rank)
        pc = cand.prev_close or (snapshot.prev_close if snapshot else 0.0)
        d_op = cand.day_open or (snapshot.day_open if snapshot else 0.0)
        d_lo = cand.krx_day_low or (snapshot.day_low if snapshot else 0.0)
        self.register_day_open(sym, d_op, krx_day_low=d_lo, prev_close=pc)
        feat = self._features.get(sym)
        if feat is not None and feat.prior_adto20 > 0.0 and feat.prior_adto20 < self.min_adto20:
            self._disqualified.add(sym)
            return False
        return d_op > 0.0

    def _ingest_regular_bar(self, sym: str, bar: MinuteBar) -> _SymState | None:
        if bar.is_premarket or bar.time < self._market_open_time or bar.time > self._market_close_time:
            return None
        if bar.volume <= 0 or bar.open <= 0.0 or bar.high <= 0.0 or bar.low <= 0.0 or bar.close <= 0.0:
            return None
        bar_min = bar.dt.replace(second=0, microsecond=0)
        st = self._states.setdefault(sym, _SymState())
        if st.last_dt is not None and bar_min <= st.last_dt:
            return st
        st.last_dt = bar_min
        if st.day_open <= 0.0:
            st.day_open = float(bar.open)
        st.prev_day_high = st.day_high
        st.day_high = max(st.day_high, float(bar.high))
        st.day_low = float(bar.low) if st.day_low <= 0.0 else min(st.day_low, float(bar.low))
        bar_to = bar.turnover if bar.turnover > 0.0 else float(bar.close) * int(bar.volume)
        st.cum_reg_to += bar_to
        st.cum_reg_vol += int(bar.volume)
        st.bars.append(bar)
        return st

    def on_bar(self, current_date: date, bar: MinuteBar) -> list[str] | None:
        if self._current_date != current_date:
            self.on_day_open(current_date)
        st = self._ingest_regular_bar(bar.symbol, bar)
        if st is None:
            return None
        bar_min = bar.dt.replace(second=0, microsecond=0)
        if st.last_eval_dt is not None and bar_min <= st.last_eval_dt:
            return None
        st.last_eval_dt = bar_min

        sym = bar.symbol
        prev_arm = self._armed.get(sym)
        if prev_arm is not None:
            if bar_min <= prev_arm[1] + timedelta(minutes=1):
                return None
            self._armed.pop(sym, None)
        rank = self._ranks.get(sym, 0)
        if rank <= 0 or rank > self.max_rank:
            return None
        feat = self._features.get(sym)
        if feat is None or feat.prior_adto20 < self.min_adto20:
            return None
        pc = self._prev_closes.get(sym, 0.0) or feat.prev_close
        if pc <= 0.0 or st.day_open <= 0.0 or st.cum_reg_vol <= 0:
            return None
        vwap = st.cum_reg_to / st.cum_reg_vol
        ck = float(bar.close)
        if ck <= float(bar.open) or ck <= st.day_open or ck <= vwap:
            return None
        chg = (ck / pc - 1.0) * 100.0
        if not (self.min_chg_pct <= chg <= self.max_chg_pct):
            return None

        prev_hod = st.prev_day_high
        if prev_hod <= 0.0 or ck <= prev_hod:
            return None

        box_start = bar_min - timedelta(minutes=self.box_len)
        win = [b for b in st.bars if box_start <= b.dt.replace(second=0, microsecond=0) < bar_min]
        if len(win) < int(self.box_len * 0.7):
            return None
        bh = max(float(b.high) for b in win)
        bl = min(float(b.low) for b in win)
        if bl <= 0.0 or (bh / bl - 1.0) > self.max_box_pct or bl < prev_hod * 0.985:
            return None

        shd = (max(ck, float(bar.high)) - ck) / (ck - st.day_low) if ck > st.day_low else 1.0
        if shd > self.max_shadow:
            return None

        open_dt = datetime.combine(current_date, self._market_open_time)
        k_min = int((bar_min - open_dt).total_seconds() // 60)
        blocked = self._blocked_slots_fn() if callable(self._blocked_slots_fn) else set()
        slot_tag: str | None = None
        if (
            30 <= k_min <= 149
            and "AM_VCP20" not in blocked
            and feat.prev_20d_high > 0.0
            and ck >= feat.prev_20d_high
        ):
            slot_tag = "AM_VCP20"
        elif (
            30 <= k_min <= 320
            and "VCP60_R15" not in blocked
            and feat.prev_60d_high > 0.0
            and ck >= feat.prev_60d_high
            and (bar.cum_turnover / feat.prior_adto20) >= self.min_rvol_60d
        ):
            slot_tag = "VCP60_R15"
        if slot_tag is None:
            return None

        self._armed[sym] = (slot_tag, bar_min)
        return [sym]
