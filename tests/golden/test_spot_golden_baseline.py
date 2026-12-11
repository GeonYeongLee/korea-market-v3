"""Phase 0 Golden Baseline tests locking exact Korean Spot outputs before refactoring."""
from __future__ import annotations

import json
from argparse import Namespace
from pathlib import Path
from typing import Any

import pytest

from tests.golden._fixture import build_synthetic_spot_dataset
from adapters.sim.spot import CurrentDayStore, SimSpotMarketDataAdapter
from app.cli_spot import run_v4_backtest

GOLDEN_DIR = Path(__file__).resolve().parent
SYNTHETIC_SNAPSHOT_PATH = GOLDEN_DIR / "spot_golden_snapshots.json"
REAL_SNAPSHOT_PATH = GOLDEN_DIR / "spot_real_golden_snapshots.json"

REAL_DATA_ROOT = Path(r"d:\repo\korea-market_v4\data")
REAL_DATA_DIR = REAL_DATA_ROOT / "dataset_2y" / "daily"
REAL_DAILY_FILE = REAL_DATA_ROOT / "dataset_2y" / "daily_bars_2y.parquet"
REAL_NXT_FILE = REAL_DATA_ROOT / "metadata" / "nxt_symbols.json"


def _regen_snapshots() -> None:
    """Regenerate tick-path golden snapshots (requires local real dataset)."""
    import tempfile

    synthetic: dict[str, Any] = {}
    with tempfile.TemporaryDirectory() as tmp:
        paths = build_synthetic_spot_dataset(Path(tmp))
        for strategy in ("all_weather", "anchor_overnight", "combined"):
            for mode in ("pessimistic", "optimistic"):
                store = CurrentDayStore()
                mdata = SimSpotMarketDataAdapter(
                    data_dir=str(paths["data_dir"]),
                    daily_file=str(paths["daily_file"]),
                    nxt_file=str(paths["nxt_file"]),
                    start_date="2026-11-24", end_date="2026-11-26",
                    day_store=store,
                )
                summary = run_v4_backtest(
                    _make_args(strategy, "2026-11-24", "2026-11-26"),
                    mode, str(paths["data_dir"]), day_store=store, market_data=mdata,
                )
                synthetic[f"{strategy}:{mode}"] = serialize_summary(summary)
    SYNTHETIC_SNAPSHOT_PATH.write_text(json.dumps(synthetic, indent=2, ensure_ascii=False), encoding="utf-8")

    if REAL_DATA_DIR.is_dir():
        real: dict[str, Any] = {}
        for strategy in ("all_weather", "anchor_overnight", "combined"):
            for mode in ("pessimistic", "optimistic"):
                store = CurrentDayStore()
                mdata = SimSpotMarketDataAdapter(
                    data_dir=str(REAL_DATA_DIR), daily_file=str(REAL_DAILY_FILE), nxt_file=str(REAL_NXT_FILE),
                    start_date="2026-11-23", end_date="2026-12-04", day_store=store,
                )
                summary = run_v4_backtest(
                    _make_args(strategy, "2026-11-23", "2026-12-04"),
                    mode, str(REAL_DATA_DIR), day_store=store, market_data=mdata,
                )
                real[f"{strategy}:{mode}"] = serialize_summary(summary)
        REAL_SNAPSHOT_PATH.write_text(json.dumps(real, indent=2, ensure_ascii=False), encoding="utf-8")


def serialize_summary(summary: Any) -> dict[str, Any]:
    """Serializes spot PerformanceSummary normalizing tzinfo only at comparison boundary."""
    trades: list[dict[str, Any]] = []
    for t in summary.trades:
        trades.append({
            "strategy_id": t.strategy_id,
            "symbol": t.symbol,
            "entry_dt": t.entry_dt.replace(tzinfo=None).isoformat(),
            "entry_price": round(float(t.entry_price), 4),
            "exit_dt": t.exit_dt.replace(tzinfo=None).isoformat(),
            "exit_price": round(float(t.exit_price), 4),
            "quantity": int(t.quantity),
            "exit_reason": t.exit_reason,
            "net_pnl": round(float(t.net_pnl), 4),
        })
    return {
        "trade_count": int(summary.total_trades),
        "total_net_pnl": round(float(summary.total_net_pnl), 4),
        "trades": trades,
    }


def _make_args(strategy: str, start: str, end: str) -> Namespace:
    return Namespace(
        strategy=strategy,
        start=start,
        end=end,
        capital=10_000_000.0,
        dynamic=True,
        strict_v3_parity=False,
        use_krx_regular_close=True,
        slots=None,
        min_gap=None,
        max_gap=None,
        max_mae=None,
    )


@pytest.mark.parametrize("strategy", ["all_weather", "anchor_overnight", "combined"])
@pytest.mark.parametrize("mode", ["pessimistic", "optimistic"])
def test_spot_synthetic_golden_baseline(tmp_path: Path, strategy: str, mode: str) -> None:
    paths = build_synthetic_spot_dataset(tmp_path)
    store = CurrentDayStore()
    mdata = SimSpotMarketDataAdapter(
        data_dir=str(paths["data_dir"]),
        daily_file=str(paths["daily_file"]),
        nxt_file=str(paths["nxt_file"]),
        start_date="2026-11-24",
        end_date="2026-11-26",
        day_store=store,
    )
    summary = run_v4_backtest(
        _make_args(strategy, "2026-11-24", "2026-11-26"),
        mode,
        str(paths["data_dir"]),
        day_store=store,
        market_data=mdata,
    )
    actual = serialize_summary(summary)
    assert actual["trade_count"] > 0

    expected_all = json.loads(SYNTHETIC_SNAPSHOT_PATH.read_text(encoding="utf-8"))
    expected = expected_all[f"{strategy}:{mode}"]
    assert actual["trade_count"] == expected["trade_count"]
    assert actual["total_net_pnl"] == expected["total_net_pnl"]
    assert actual["trades"] == expected["trades"]


@pytest.mark.skipif(not REAL_DATA_DIR.is_dir(), reason="Local spot dataset unavailable")
@pytest.mark.parametrize("strategy", ["all_weather", "anchor_overnight", "combined"])
@pytest.mark.parametrize("mode", ["pessimistic", "optimistic"])
def test_spot_real_golden_baseline(strategy: str, mode: str) -> None:
    store = CurrentDayStore()
    mdata = SimSpotMarketDataAdapter(
        data_dir=str(REAL_DATA_DIR),
        daily_file=str(REAL_DAILY_FILE),
        nxt_file=str(REAL_NXT_FILE),
        start_date="2026-11-23",
        end_date="2026-12-04",
        day_store=store,
    )
    summary = run_v4_backtest(
        _make_args(strategy, "2026-11-23", "2026-12-04"),
        mode,
        str(REAL_DATA_DIR),
        day_store=store,
        market_data=mdata,
    )
    actual = serialize_summary(summary)
    assert actual["trade_count"] > 0

    expected_all = json.loads(REAL_SNAPSHOT_PATH.read_text(encoding="utf-8"))
    expected = expected_all[f"{strategy}:{mode}"]
    assert actual["trade_count"] == expected["trade_count"]
    assert actual["total_net_pnl"] == expected["total_net_pnl"]
    assert actual["trades"] == expected["trades"]
