"""Deterministic synthetic multi-day KRX spot dataset builder for Phase 0 Golden Baseline."""
from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Dict, List

import pyarrow as pa
import pyarrow.parquet as pq


def _write_minute_parquet(path: Path, rows: List[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "symbol": pa.array([r["symbol"] for r in rows], type=pa.string()),
            "timestamp": pa.array([r["dt"] for r in rows], type=pa.timestamp("us")),
            "open": pa.array([float(r["open"]) for r in rows], type=pa.float64()),
            "high": pa.array([float(r["high"]) for r in rows], type=pa.float64()),
            "low": pa.array([float(r["low"]) for r in rows], type=pa.float64()),
            "close": pa.array([float(r["close"]) for r in rows], type=pa.float64()),
            "volume": pa.array([int(r["volume"]) for r in rows], type=pa.int64()),
            "turnover": pa.array([float(r["turnover"]) for r in rows], type=pa.float64()),
            "vwap": pa.array([float(r.get("vwap", r["close"])) for r in rows], type=pa.float64()),
            "is_premarket": pa.array([bool(r.get("is_pm", False)) for r in rows], type=pa.bool_()),
        }
    )
    pq.write_table(table, path)


def build_synthetic_spot_dataset(root: Path) -> Dict[str, Path]:
    """Builds a 3-day deterministic synthetic dataset triggering all_weather, anchor_overnight, and combined."""
    data_dir = root / "daily"
    daily_file = root / "daily_bars_2y.parquet"
    nxt_file = root / "nxt_symbols.json"

    # 6 history days before 2026-11-24 for dynamic ATR20/ADTO20 + 60d high
    hist_dates = [
        date(2026, 11, 16), date(2026, 11, 17), date(2026, 11, 18),
        date(2026, 11, 19), date(2026, 11, 20), date(2026, 11, 23),
        date(2026, 11, 24), date(2026, 11, 25), date(2026, 11, 26),
    ]
    symbols = ["005930", "000660", "035420"]
    d_rows: Dict[str, list] = {
        "date": [], "symbol": [], "open": [], "high": [], "low": [],
        "close": [], "prev_close": [], "turnover": [], "adto20": [],
    }
    base_px = {"005930": 50_000.0, "000660": 100_000.0, "035420": 80_000.0}
    for sym in symbols:
        p = base_px[sym]
        for d in hist_dates:
            d_rows["date"].append(d)
            d_rows["symbol"].append(sym)
            d_rows["open"].append(p)
            d_rows["high"].append(p * 1.08)
            d_rows["low"].append(p * 0.98)
            d_rows["close"].append(p)
            d_rows["prev_close"].append(p)
            d_rows["turnover"].append(80_000_000_000.0)
            d_rows["adto20"].append(15_000_000_000.0)
    pq.write_table(
        pa.table({
            "date": pa.array(d_rows["date"], type=pa.date32()),
            "symbol": pa.array(d_rows["symbol"], type=pa.string()),
            "open": pa.array(d_rows["open"], type=pa.float64()),
            "high": pa.array(d_rows["high"], type=pa.float64()),
            "low": pa.array(d_rows["low"], type=pa.float64()),
            "close": pa.array(d_rows["close"], type=pa.float64()),
            "prev_close": pa.array(d_rows["prev_close"], type=pa.float64()),
            "turnover": pa.array(d_rows["turnover"], type=pa.float64()),
            "adto20": pa.array(d_rows["adto20"], type=pa.float64()),
        }),
        daily_file,
    )
    nxt_file.write_text(json.dumps({"symbols": ["005930", "000660"]}), encoding="utf-8")

    # Day 1 (2026-11-24):
    # - 005930: all_weather breakout at 09:02 -> hits both emergency/locked SL and TP inside 09:03 (ambiguous bar!)
    # - 000660: flat morning, then strong rally -> 15:20 anchor_overnight entry (carried overnight)
    # - 035420: mild background market stock so BULL regime passes
    _write_minute_parquet(
        data_dir / "20261124" / "005930.parquet",
        [
            {"symbol": "005930", "dt": datetime(2026, 11, 24, 9, 0), "open": 50_500, "high": 51_000, "low": 50_400, "close": 50_800, "volume": 10000, "turnover": 500_000_000},
            {"symbol": "005930", "dt": datetime(2026, 11, 24, 9, 1), "open": 50_800, "high": 51_200, "low": 50_700, "close": 50_900, "volume": 12000, "turnover": 600_000_000},
            {"symbol": "005930", "dt": datetime(2026, 11, 24, 9, 2), "open": 50_900, "high": 53_500, "low": 50_800, "close": 53_200, "volume": 30000, "turnover": 1_500_000_000},
            # Bar 1 (09:03): hits BOTH low=50_000 (below SL) and high=57_000 (above TP) -> pessimistic SL vs optimistic TP!
            {"symbol": "005930", "dt": datetime(2026, 11, 24, 9, 3), "open": 53_200, "high": 57_000, "low": 50_000, "close": 56_500, "volume": 25000, "turnover": 1_200_000_000},
            {"symbol": "005930", "dt": datetime(2026, 11, 24, 15, 20), "open": 51_000, "high": 51_200, "low": 50_900, "close": 51_100, "volume": 5000, "turnover": 250_000_000},
            {"symbol": "005930", "dt": datetime(2026, 11, 24, 15, 30), "open": 51_100, "high": 51_100, "low": 51_100, "close": 51_100, "volume": 5000, "turnover": 250_000_000},
        ],
    )
    _write_minute_parquet(
        data_dir / "20261124" / "000660.parquet",
        [
            {"symbol": "000660", "dt": datetime(2026, 11, 24, 9, 0), "open": 100_000, "high": 100_500, "low": 99_900, "close": 100_200, "volume": 10000, "turnover": 1_000_000_000},
            {"symbol": "000660", "dt": datetime(2026, 11, 24, 15, 0), "open": 105_000, "high": 111_000, "low": 105_000, "close": 110_500, "volume": 600000, "turnover": 66_000_000_000},
            {"symbol": "000660", "dt": datetime(2026, 11, 24, 15, 19), "open": 110_500, "high": 111_000, "low": 110_200, "close": 110_500, "volume": 50000, "turnover": 5_500_000_000},
            {"symbol": "000660", "dt": datetime(2026, 11, 24, 15, 20), "open": 110_500, "high": 111_000, "low": 110_500, "close": 110_800, "volume": 10000, "turnover": 1_100_000_000},
            {"symbol": "000660", "dt": datetime(2026, 11, 24, 15, 30), "open": 110_800, "high": 110_800, "low": 110_800, "close": 110_800, "volume": 50000, "turnover": 5_540_000_000},
        ],
    )
    _write_minute_parquet(
        data_dir / "20261124" / "035420.parquet",
        [
            {"symbol": "035420", "dt": datetime(2026, 11, 24, 9, 0), "open": 81_000, "high": 81_500, "low": 80_900, "close": 81_200, "volume": 5000, "turnover": 400_000_000},
            {"symbol": "035420", "dt": datetime(2026, 11, 24, 15, 19), "open": 82_000, "high": 82_200, "low": 81_900, "close": 82_100, "volume": 5000, "turnover": 400_000_000},
            {"symbol": "035420", "dt": datetime(2026, 11, 24, 15, 30), "open": 82_100, "high": 82_100, "low": 82_100, "close": 82_100, "volume": 5000, "turnover": 410_000_000},
        ],
    )

    # Day 2 (2026-11-25):
    # - 000660: exits via KRX 09:00 OPEN EXIT (non-NXT premarket doesn't trigger +7%)
    # - 035420: triggers all_weather breakout at 09:03 -> hard timeout exit at 15:15 (combined) or 15:21 (all_weather)
    _write_minute_parquet(
        data_dir / "20261125" / "000660.parquet",
        [
            {"symbol": "000660", "dt": datetime(2026, 11, 25, 8, 10), "open": 112_000, "high": 113_000, "low": 111_500, "close": 112_500, "volume": 2000, "turnover": 225_000_000, "is_pm": True},
            {"symbol": "000660", "dt": datetime(2026, 11, 25, 9, 0), "open": 114_000, "high": 114_500, "low": 113_800, "close": 114_200, "volume": 20000, "turnover": 2_280_000_000},
            {"symbol": "000660", "dt": datetime(2026, 11, 25, 15, 30), "open": 114_200, "high": 114_200, "low": 114_200, "close": 114_200, "volume": 5000, "turnover": 570_000_000},
        ],
    )
    _write_minute_parquet(
        data_dir / "20261125" / "035420.parquet",
        [
            {"symbol": "035420", "dt": datetime(2026, 11, 25, 9, 0), "open": 80_500, "high": 80_800, "low": 80_400, "close": 80_700, "volume": 10000, "turnover": 800_000_000},
            {"symbol": "035420", "dt": datetime(2026, 11, 25, 9, 2), "open": 80_700, "high": 84_500, "low": 80_600, "close": 84_200, "volume": 30000, "turnover": 2_500_000_000},
            {"symbol": "035420", "dt": datetime(2026, 11, 25, 9, 3), "open": 84_200, "high": 85_500, "low": 83_900, "close": 85_000, "volume": 10000, "turnover": 850_000_000},
            {"symbol": "035420", "dt": datetime(2026, 11, 25, 15, 15), "open": 85_200, "high": 85_300, "low": 85_100, "close": 85_200, "volume": 5000, "turnover": 426_000_000},
            {"symbol": "035420", "dt": datetime(2026, 11, 25, 15, 21), "open": 85_300, "high": 85_400, "low": 85_200, "close": 85_300, "volume": 5000, "turnover": 426_500_000},
            {"symbol": "035420", "dt": datetime(2026, 11, 25, 15, 30), "open": 85_300, "high": 85_300, "low": 85_300, "close": 85_300, "volume": 5000, "turnover": 426_500_000},
        ],
    )

    # Day 3 (2026-11-26): background day closing cleanly
    _write_minute_parquet(
        data_dir / "20261126" / "005930.parquet",
        [
            {"symbol": "005930", "dt": datetime(2026, 11, 26, 9, 0), "open": 50_000, "high": 50_200, "low": 49_900, "close": 50_100, "volume": 5000, "turnover": 250_000_000},
            {"symbol": "005930", "dt": datetime(2026, 11, 26, 15, 30), "open": 50_100, "high": 50_100, "low": 50_100, "close": 50_100, "volume": 5000, "turnover": 250_000_000},
        ],
    )
    return {"data_dir": data_dir, "daily_file": daily_file, "nxt_file": nxt_file}
