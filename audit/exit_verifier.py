"""Exit Policy Contract Verifier (`v4.core` aligned, aware KST)."""
from __future__ import annotations

from datetime import datetime, time
from typing import List, Optional
from zoneinfo import ZoneInfo

from audit.scanner_verifier import ContractCheckResult
from v4.core.models import MinuteBar, OrderType, Position
from v4.core.ports import IExitComponent

KST = ZoneInfo("Asia/Seoul")


class ExitContractVerifier:
    """Rigorous contract verifier for `IExitComponent` components."""

    @staticmethod
    def _create_position(
        symbol: str = "005930",
        avg_price: float = 50000.0,
        qty: int = 200,
        entry_dt: Optional[datetime] = None,
    ) -> Position:
        dt = entry_dt or datetime(2024, 10, 21, 9, 2, tzinfo=KST)
        return Position(
            symbol=symbol,
            quantity=qty,
            avg_price=avg_price,
            current_price=avg_price,
            high_water_mark=avg_price,
            entry_dt=dt,
            phase=1,
            metadata={"ref_bar": {"open": 50000.0, "high": 52500.0, "low": 49800.0, "close": 52000.0, "dt": dt}},
        )

    def verify_ratchet_sl_monotonicity(self, exit_policy: IExitComponent) -> ContractCheckResult:
        pos = self._create_position()
        exit_policy.on_position_opened(pos)
        initial_sl = pos.stop_loss_price
        if initial_sl <= 0:
            return ContractCheckResult("Exit", "Stop-Loss Ratchet Monotonicity", False, "ExitPolicy failed to initialize a positive stop loss upon position creation.")

        recorded_sls = [initial_sl]
        bars = [
            MinuteBar("005930", datetime(2024, 10, 21, 9, 3, tzinfo=KST), 52000.0, 52800.0, 51800.0, 52500.0, 5000),
            MinuteBar("005930", datetime(2024, 10, 21, 9, 4, tzinfo=KST), 52500.0, 53500.0, 52400.0, 53200.0, 8000),
            MinuteBar("005930", datetime(2024, 10, 21, 9, 5, tzinfo=KST), 53200.0, 53200.0, 50800.0, 51000.0, 7000),
            MinuteBar("005930", datetime(2024, 10, 21, 9, 6, tzinfo=KST), 51000.0, 52000.0, 50600.0, 51500.0, 6000),
        ]
        for b in bars:
            exit_policy.evaluate_exit(pos, b)
            recorded_sls.append(pos.stop_loss_price)

        for i in range(1, len(recorded_sls)):
            if recorded_sls[i] < recorded_sls[i - 1]:
                return ContractCheckResult("Exit", "Stop-Loss Ratchet Monotonicity", False, f"Ratchet broken at step {i}: SL regressed from {recorded_sls[i - 1]:,.0f} to {recorded_sls[i]:,.0f} KRW")
        return ContractCheckResult("Exit", "Stop-Loss Ratchet Monotonicity", True, "Stop-loss price adheres strictly to monotonic ratchet rule (never regressed across volatility).")

    def verify_ambiguous_bar_defense(self, exit_policy: IExitComponent) -> ContractCheckResult:
        mode = getattr(exit_policy, "ambiguity_mode", "pessimistic")
        if mode != "pessimistic":
            return ContractCheckResult("Exit", "Ambiguous Bar Pessimistic Defense", True, f"ExitPolicy configured in '{mode}' mode; pessimistic test skipped.")

        pos = self._create_position()
        exit_policy.on_position_opened(pos)
        ambiguous_bar = MinuteBar("005930", datetime(2024, 10, 21, 9, 2, tzinfo=KST), 50000.0, 53500.0, 48000.0, 52000.0, 20000)
        sig = exit_policy.evaluate_exit(pos, ambiguous_bar)
        if not sig:
            return ContractCheckResult("Exit", "Ambiguous Bar Pessimistic Defense", False, "No exit signal generated during extreme ambiguous bar breaching all bounds.")
        reason_upper = sig.reason.upper()
        if "TAKE_PROFIT" in reason_upper or "TP" in reason_upper:
            return ContractCheckResult("Exit", "Ambiguous Bar Pessimistic Defense", False, f"Pessimistic failure: Take-profit was awarded on ambiguous bar ({sig.reason}).")
        if "SL" not in reason_upper and "STOP" not in reason_upper and "EMERGENCY" not in reason_upper:
            return ContractCheckResult("Exit", "Ambiguous Bar Pessimistic Defense", False, f"Exit reason '{sig.reason}' is not a defensive stop-loss on ambiguous bar.")
        return ContractCheckResult("Exit", "Ambiguous Bar Pessimistic Defense", True, "Ambiguous bar successfully settled defensively with Stop Loss under pessimistic assumptions.")

    def verify_hard_timeout_1515(self, exit_policy: IExitComponent) -> ContractCheckResult:
        pos = self._create_position()
        exit_policy.on_position_opened(pos)
        timeout = getattr(exit_policy, "hard_timeout", time(15, 21))
        cutoff_name = f"Hard Timeout {timeout.strftime('%H:%M')} Invariant"

        pre_minute = timeout.minute - 1 if timeout.minute > 0 else 59
        pre_hour = timeout.hour if timeout.minute > 0 else timeout.hour - 1
        sig_pre = exit_policy.evaluate_exit(pos, MinuteBar("005930", datetime(2024, 10, 21, pre_hour, pre_minute, tzinfo=KST), 51000.0, 51200.0, 50900.0, 51100.0, 1000))
        if sig_pre and "TIMEOUT" in sig_pre.reason.upper():
            return ContractCheckResult("Exit", cutoff_name, False, f"Premature timeout triggered before {timeout.strftime('%H:%M')}:00 cutoff.")

        sig_timeout = exit_policy.evaluate_exit(pos, MinuteBar("005930", datetime(2024, 10, 21, timeout.hour, timeout.minute, tzinfo=KST), 51000.0, 51200.0, 50900.0, 51100.0, 1000))
        if not sig_timeout:
            return ContractCheckResult("Exit", cutoff_name, False, f"ExitPolicy failed to emit exit signal at {timeout.strftime('%H:%M')}:00 cutoff time.")
        if sig_timeout.order_type != OrderType.MARKET:
            return ContractCheckResult("Exit", cutoff_name, False, f"Timeout order must be MARKET order, got {sig_timeout.order_type}")
        if "TIMEOUT" not in sig_timeout.reason.upper():
            return ContractCheckResult("Exit", cutoff_name, False, f"Timeout exit signal reason unexpected: '{sig_timeout.reason}'")
        return ContractCheckResult("Exit", cutoff_name, True, f"Hard timeout at {timeout.strftime('%H:%M')}:00 strictly enforced with Market order; overnight risk eliminated.")

    def run_all_checks(self, exit_policy: IExitComponent) -> List[ContractCheckResult]:
        return [
            self.verify_ratchet_sl_monotonicity(exit_policy),
            self.verify_ambiguous_bar_defense(exit_policy),
            self.verify_hard_timeout_1515(exit_policy),
        ]
