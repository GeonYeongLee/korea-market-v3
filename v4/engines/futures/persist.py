"""Runner persistence helpers (daily-state restore/persist, position sync)."""
from __future__ import annotations

from typing import Any


def restore_daily_state(runner: Any) -> None:
    if runner.daily_state_store is None or runner._cur_session is None:
        return
    state = runner.daily_state_store.load_state()
    if str(state.get("session_date") or "") != runner._cur_session:
        return
    runner._daily_counts = {str(k): int(v) for k, v in (state.get("daily_counts") or {}).items()}
    runner._daily_pnl = float(state.get("daily_pnl") or 0.0)
    if runner._daily_pnl:
        runner.risk_guard.on_trade_completed(runner._daily_pnl)


def persist_daily_state(runner: Any) -> None:
    if runner.daily_state_store is None or runner._cur_session is None:
        return
    runner.daily_state_store.save_state({
        "session_date": runner._cur_session,
        "daily_counts": dict(runner._daily_counts),
        "daily_pnl": float(runner._daily_pnl),
        "circuit_broken": bool(runner.risk_guard.is_circuit_broken),
    })


def sync_store(runner: Any) -> None:
    if runner.position_store is None:
        return
    if runner._group is not None:
        for sym in runner._group.leg_quantities:
            pos = runner.broker.get_position(sym)
            if pos is not None:
                pos.strategy_id = runner._group.strategy_id
                pos.metadata["nq_trade"] = {
                    "engine": runner._group.engine, "direction": runner._group.direction,
                    "entry_price": runner._group.entry_price, "tp_price": runner._group.tp_price,
                    "sl_dist": runner._group.sl_dist, "max_hold": runner._group.max_hold,
                    "eod_time": runner._group.eod_time, "allow_overnight": runner._group.allow_overnight,
                    "bars_held": int(runner._group.bars_held),
                }
    runner.position_store.save(runner.broker.get_positions())
