"""
Opening Panic Mean-Reversion Scanner (v4 Lego Block).
Selects deeply oversold stocks (`prev_4d_ret <= -12.0%`, `prior_adto20 >= 5B KRW`)
that gap down at the `09:00` KRX opening auction (`opening_gap <= -6.0%`).
Strictly causal, pure sync, Zero-I/O DIP compliant (<= 300 lines).
"""

from __future__ import annotations

from datetime import date, time

from core.krx_ticks import krx_upper_limit_price
from v4.interfaces import IScannerComponent
from v4.models import (
    ConditionCandidate,
    ExecutionMode,
    IntradaySnapshot,
    MinuteBar,
    ScreenerCandidate,
    SymbolFeatures,
)


class OpenPanicScannerV4(IScannerComponent):
    """
    CORE pre-open (`08:59`) scanner for `open_panic_mr`:
      1. `prev_4d_ret <= -12.0%` (`close[t-1] / close[t-5] - 1`)
      2. `prior_adto20 >= 5,000,000,000` (5B KRW)
      3. `opening_gap <= -6.0%` (`expected_open / prev_close - 1`)
    Ranked by `opening_gap` ascending (deepest gap first, symbol tie-break).
    """

    name: str = "open_panic_scanner"
    uses_screener: bool = True

    def __init__(
        self,
        scan_time: time = time(8, 59),
        max_prev_4d_ret: float = -12.0,
        min_prior_adto20: float = 5_000_000_000.0,
        max_opening_gap_pct: float = -6.0,
        min_price: float = 2_000.0,
        max_universe_size: int = 2,
        skip_late_open: bool = True,
        execution_mode: ExecutionMode = "pessimistic",
    ) -> None:
        self.scan_time = scan_time
        self.start_time = scan_time
        self.end_time = scan_time
        self.max_prev_4d_ret = float(max_prev_4d_ret)
        self.min_prior_adto20 = float(min_prior_adto20)
        self.max_opening_gap_pct = float(max_opening_gap_pct)
        self.min_price = float(min_price)
        self.max_universe_size = max(1, int(max_universe_size))
        self.skip_late_open = bool(skip_late_open)
        self.execution_mode: ExecutionMode = execution_mode

        self._disabled_today: bool = False
        self._watchlist: dict[str, tuple[float, float]] = {}

    def on_day_open(
        self,
        current_date: date,
        prev_closes: dict[str, float] | None = None,
        features: dict[str, SymbolFeatures] | None = None,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        execution_mode: ExecutionMode | None = None,
    ) -> None:
        _ = (current_date, prev_closes, market_close_time)
        if execution_mode is not None:
            self.execution_mode = execution_mode
        self._watchlist.clear()
        self._disabled_today = bool(self.skip_late_open and market_open_time > time(9, 0))
        if self._disabled_today or not features:
            return
        for sym, feat in features.items():
            p4d = float(feat.prev_4d_ret)
            adto = float(feat.prior_adto20)
            if p4d != 0.0 and p4d <= self.max_prev_4d_ret and adto >= self.min_prior_adto20:
                self._watchlist[sym] = (p4d, adto)

    def requested_extra_symbols(self) -> set[str]:
        """Returns pre-filtered oversold watchlist symbols for `08:59` expected-open quotes."""
        if self._disabled_today:
            return set()
        return set(self._watchlist)

    def on_bar(self, current_date: date, bar: MinuteBar) -> list[str] | None:
        _ = (current_date, bar)
        return None

    def evaluate_candidate(
        self,
        cand: ConditionCandidate,
        snapshot: IntradaySnapshot | None = None,
        recent_bars: list[MinuteBar] | None = None,
    ) -> bool:
        _ = (cand, snapshot, recent_bars)
        return False

    def select_from_screener(
        self, candidates: list[ScreenerCandidate]
    ) -> list[ScreenerCandidate]:
        """Permutation-invariant deterministic ranking (deepest opening gap first)."""
        if self._disabled_today or not candidates:
            return []

        eligible: list[tuple[float, str, ScreenerCandidate]] = []
        for cand in candidates:
            if cand.day_open <= 0.0 or cand.prev_close <= 0.0 or cand.current_price < self.min_price:
                continue
            if cand.current_price >= krx_upper_limit_price(cand.prev_close):
                continue
            opening_gap = (cand.day_open / cand.prev_close - 1.0) * 100.0
            if opening_gap > self.max_opening_gap_pct:
                continue

            p4d = cand.metadata.get("prev_4d_ret")
            adto = cand.metadata.get("prior_adto20")
            if p4d is None or adto is None or float(adto) <= 0.0 or float(p4d) == 0.0:
                wl = self._watchlist.get(cand.symbol)
                if wl is None:
                    continue
                p4d, adto = wl
            p4d_f, adto_f = float(p4d), float(adto)
            if p4d_f == 0.0 or p4d_f > self.max_prev_4d_ret or adto_f < self.min_prior_adto20:
                continue

            cand.metadata["prev_4d_ret"] = p4d_f
            cand.metadata["prior_adto20"] = adto_f
            cand.metadata["opening_gap"] = opening_gap
            eligible.append((opening_gap, cand.symbol, cand))

        eligible.sort(key=lambda item: (item[0], item[1]))
        return [item[2] for item in eligible[: self.max_universe_size]]
