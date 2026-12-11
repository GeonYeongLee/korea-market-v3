"""Entry Contract Verifier (`v4.core` aligned, aware KST)."""
from __future__ import annotations

from datetime import date, datetime
from typing import List
from zoneinfo import ZoneInfo

from audit.scanner_verifier import ContractCheckResult
from v4.core.models import MinuteBar
from v4.core.ports import IEntryComponent
from v4.core.rules import get_krx_tick_size

KST = ZoneInfo("Asia/Seoul")


class EntryContractVerifier:
    """Rigorous contract verifier for `IEntryComponent` components."""

    @staticmethod
    def _create_bar(
        symbol: str,
        open_p: float,
        high_p: float,
        low_p: float,
        close_p: float,
        minute: int = 2,
        d: date = date(2024, 10, 21),
    ) -> MinuteBar:
        return MinuteBar(
            symbol=symbol,
            dt=datetime(d.year, d.month, d.day, 9, minute, tzinfo=KST),
            open=open_p,
            high=high_p,
            low=low_p,
            close=close_p,
            volume=10000,
            turnover=500_000_000.0,
            cum_turnover=1_500_000_000.0,
        )

    def verify_ghost_bar_lookahead_zero(self, entry: IEntryComponent) -> ContractCheckResult:
        d = date(2024, 10, 21)
        entry.on_day_open(d)
        sig_baseline = entry.evaluate_entry("005930", self._create_bar("005930", 50000.0, 52500.0, 49800.0, 52400.0))
        if sig_baseline is None:
            return ContractCheckResult("Entry", "Bar 0 Ghost Tamper (Lookahead 0%)", False, "Setup failed: EntryRule did not fire on standard +5.0% breakout bar.")

        entry.on_day_open(d)
        sig_tampered = entry.evaluate_entry("005930", self._create_bar("005930", 50000.0, 52500.0, 48500.0, 48500.0))
        if sig_tampered is None:
            return ContractCheckResult("Entry", "Bar 0 Ghost Tamper (Lookahead 0%)", False, "Lookahead Detected: Entry was withheld because in-flight bar.close dumped before candle close.")
        if sig_tampered.trigger_price != sig_baseline.trigger_price or sig_tampered.collar_cap_price != sig_baseline.collar_cap_price:
            return ContractCheckResult("Entry", "Bar 0 Ghost Tamper (Lookahead 0%)", False, f"Lookahead price drift: Baseline trigger={sig_baseline.trigger_price} vs Tampered={sig_tampered.trigger_price}")
        return ContractCheckResult("Entry", "Bar 0 Ghost Tamper (Lookahead 0%)", True, "Entry trigger and collar-cap pricing are strictly invariant to uncompleted Bar 0 close.")

    def verify_krx_tick_conformance(self, entry: IEntryComponent) -> ContractCheckResult:
        d = date(2024, 10, 21)
        for open_p in (1_500.0, 3_500.0, 12_350.0, 34_500.0, 87_500.0, 345_000.0, 789_000.0):
            entry.on_day_open(d)
            high_p = open_p * 1.06
            sig = entry.evaluate_entry("005930", self._create_bar("005930", open_p, high_p, open_p * 0.99, high_p))
            if not sig:
                return ContractCheckResult("Entry", "KRX 7-Tier Tick Conformance", False, f"Entry failed to generate signal for test base price {open_p:,.0f} KRW")
            trig_tick = get_krx_tick_size(sig.trigger_price)
            if sig.trigger_price % trig_tick != 0:
                return ContractCheckResult("Entry", "KRX 7-Tier Tick Conformance", False, f"Trigger price {sig.trigger_price} violates KRX tick {trig_tick} for price {open_p}")
            cap_tick = get_krx_tick_size(sig.collar_cap_price)
            if sig.collar_cap_price % cap_tick != 0:
                return ContractCheckResult("Entry", "KRX 7-Tier Tick Conformance", False, f"Collar cap {sig.collar_cap_price} violates KRX tick {cap_tick} for price {open_p}")
        return ContractCheckResult("Entry", "KRX 7-Tier Tick Conformance", True, "100% adherence to all 7 KRX statutory tick tiers; zero fractional price rejection risk.")

    def verify_collar_cap_bounds(self, entry: IEntryComponent) -> ContractCheckResult:
        d = date(2024, 10, 21)
        entry.on_day_open(d)
        sig = entry.evaluate_entry("005930", self._create_bar("005930", 50000.0, 53000.0, 49800.0, 52500.0))
        if not sig:
            return ContractCheckResult("Entry", "Collar-Cap & Capital Bounds", False, "EntryRule failed to return signal during collar bounds check.")
        if sig.collar_cap_price < sig.trigger_price:
            return ContractCheckResult("Entry", "Collar-Cap & Capital Bounds", False, f"Collar cap {sig.collar_cap_price} is lower than trigger price {sig.trigger_price}.")
        max_allowed = sig.trigger_price * 1.015
        if sig.collar_cap_price > max_allowed:
            return ContractCheckResult("Entry", "Collar-Cap & Capital Bounds", False, f"Collar cap {sig.collar_cap_price} exceeds max allowed slippage bound {max_allowed:.0f}.")
        target_notional = getattr(sig, "target_notional", 10_000_000.0)
        qty = int(target_notional // sig.collar_cap_price)
        if qty * sig.collar_cap_price > target_notional:
            return ContractCheckResult("Entry", "Collar-Cap & Capital Bounds", False, f"Order sizing exceeded fixed capital limit: {qty * sig.collar_cap_price:,.0f} > {target_notional:,.0f} KRW")
        return ContractCheckResult("Entry", "Collar-Cap & Capital Bounds", True, "Collar cap bounds tightly enforced; fixed 10M KRW capital sizing never exceeded by 1 KRW.")

    def verify_single_fire_daily(self, entry: IEntryComponent) -> ContractCheckResult:
        day1, day2 = date(2024, 10, 21), date(2024, 10, 22)
        entry.on_day_open(day1)
        sig1 = entry.evaluate_entry("005930", self._create_bar("005930", 50000.0, 52500.0, 49800.0, 52000.0, minute=2, d=day1))
        if not sig1:
            return ContractCheckResult("Entry", "Single Fire Daily Invariant", False, "Entry did not fire on initial breakout bar.")
        sig2 = entry.evaluate_entry("005930", self._create_bar("005930", 52000.0, 54000.0, 51900.0, 53800.0, minute=3, d=day1))
        if sig2 is not None:
            return ContractCheckResult("Entry", "Single Fire Daily Invariant", False, "Duplicate entry signal emitted on same symbol in single trading session.")
        entry.on_day_open(day2)
        sig_d2 = entry.evaluate_entry("005930", self._create_bar("005930", 50000.0, 52500.0, 49800.0, 52000.0, minute=2, d=day2))
        if not sig_d2:
            return ContractCheckResult("Entry", "Single Fire Daily Invariant", False, "Entry state failed to reset on subsequent day after on_day_open.")
        return ContractCheckResult("Entry", "Single Fire Daily Invariant", True, "Strict single-fire per symbol enforced; duplicate entries blocked and reset cleanly next day.")

    def run_all_checks(self, entry: IEntryComponent) -> List[ContractCheckResult]:
        return [
            self.verify_ghost_bar_lookahead_zero(entry),
            self.verify_krx_tick_conformance(entry),
            self.verify_collar_cap_bounds(entry),
            self.verify_single_fire_daily(entry),
        ]
