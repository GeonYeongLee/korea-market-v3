"""
Durable JSON Position Ledger for Korea Market v4 Overnight & Multi-Strategy Continuity.
Preserves `strategy_id`, Day T-1 `entry_dt`, `venue`, and `metadata` across restarts.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, fields
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import Any

from engine.order_models import Position
from engine.ports_ext import IPositionStore

logger = logging.getLogger(__name__)
_POS_FIELDS = {f.name for f in fields(Position)}


def _ledger_key(symbol: str, strategy_id: str = "") -> str:
    return f"{strategy_id}:{symbol}" if strategy_id else f":{symbol}"


def _deserialize_position(raw: dict[str, Any]) -> Position:
    data = {k: raw[k] for k in _POS_FIELDS if k in raw}
    entry_raw = data.get("entry_dt")
    if isinstance(entry_raw, str) and entry_raw:
        try:
            data["entry_dt"] = datetime.fromisoformat(entry_raw)
        except ValueError:
            data["entry_dt"] = None
    elif not isinstance(entry_raw, datetime):
        data["entry_dt"] = None
    if isinstance(data.get("metadata"), dict):
        data["metadata"] = dict(data["metadata"])
    return Position(**data)


class JsonPositionStore(IPositionStore):
    """Thread-safe atomic JSON ledger for overnight positions."""

    def __init__(self, path: str | Path = "logs/positions_ledger.json") -> None:
        self.path = Path(path)
        self._lock = RLock()

    def load(self) -> dict[str, Position]:
        with self._lock:
            if not self.path.exists():
                return {}
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
            except Exception as exc:
                logger.warning("Failed to read position ledger %s: %s", self.path, exc)
                return {}
            entries = raw.get("positions", {}) if isinstance(raw, dict) else {}
            out: dict[str, Position] = {}
            for key, item in entries.items():
                if (
                    isinstance(item, dict)
                    and item.get("symbol")
                    and int(item.get("quantity", 0)) > 0
                ):
                    out[str(key)] = _deserialize_position(item)
            return out

    def save(self, positions: dict[str, Position]) -> None:
        with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "positions": {
                    (_ledger_key(p.symbol, p.strategy_id) if ":" not in k else k): asdict(p)
                    for k, p in positions.items()
                    if p.quantity > 0 and p.symbol
                }
            }
            tmp_path = self.path.with_suffix(".json.tmp")
            tmp_path.write_text(
                json.dumps(
                    payload,
                    ensure_ascii=False,
                    indent=2,
                    default=lambda o: o.isoformat() if hasattr(o, "isoformat") else str(o),
                ),
                encoding="utf-8",
            )
            tmp_path.replace(self.path)

    def upsert(self, position: Position) -> None:
        with self._lock:
            data = self.load()
            key = _ledger_key(position.symbol, position.strategy_id)
            data.pop(key, None) if position.quantity <= 0 else data.__setitem__(key, position)
            self.save(data)

    def remove(self, symbol: str, strategy_id: str = "") -> None:
        with self._lock:
            data = self.load()
            for k in (
                [_ledger_key(symbol, strategy_id)]
                if strategy_id
                else [k for k, p in data.items() if p.symbol == symbol]
            ):
                data.pop(k, None)
            self.save(data)

    def reconcile_with_broker_positions(
        self, broker_positions: dict[str, Position]
    ) -> dict[str, Position]:
        """Restores `entry_dt`, `strategy_id`, and `metadata` onto authoritative broker holdings."""
        with self._lock:
            by_sym = {p.symbol: p for p in self.load().values()}
            updated: dict[str, Position] = {}
            for sym, bpos in broker_positions.items():
                if bpos.quantity <= 0:
                    continue
                saved = by_sym.get(sym)
                if saved is not None:
                    bpos.strategy_id = saved.strategy_id or bpos.strategy_id
                    bpos.asset_class = saved.asset_class or bpos.asset_class
                    bpos.venue = saved.venue or bpos.venue
                    bpos.contract_multiplier = saved.contract_multiplier or bpos.contract_multiplier
                    if saved.entry_dt is not None:
                        bpos.entry_dt = saved.entry_dt
                        # The ledger's avg_price is the actual auction fill;
                        # the KIS balance average can differ (partial buys,
                        # fee-inclusive values) and would silently flip the
                        # overnight gap sign. Restore it only when the
                        # quantities agree; otherwise keep the broker value
                        # and warn loudly (P1-4).
                        if bpos.quantity == saved.quantity and saved.avg_price > 0.0:
                            bpos.avg_price = saved.avg_price
                        elif saved.avg_price > 0.0 and bpos.quantity != saved.quantity:
                            logger.warning(
                                "Ledger qty mismatch for %s (ledger=%d broker=%d): "
                                "keeping broker avg_price %.2f over ledger %.2f",
                                sym,
                                saved.quantity,
                                bpos.quantity,
                                bpos.avg_price,
                                saved.avg_price,
                            )
                    else:
                        logger.error(
                            "Ledger entry for %s has no entry_dt: overnight "
                            "carried classification will fail-safe, not gap-classify",
                            sym,
                        )
                    bpos.phase = saved.phase
                    if saved.stop_loss_price > 0.0:
                        bpos.stop_loss_price = saved.stop_loss_price
                    if saved.take_profit_price > 0.0:
                        bpos.take_profit_price = saved.take_profit_price
                    bpos.metadata = {**saved.metadata, **bpos.metadata}
                elif not bpos.strategy_id:
                    bpos.strategy_id = "external"
                    logger.warning(
                        "Broker holds %s (qty=%d) absent from ledger -> tagged 'external'",
                        sym,
                        bpos.quantity,
                    )
                updated[_ledger_key(sym, bpos.strategy_id)] = bpos
            self.save(updated)
            return broker_positions
