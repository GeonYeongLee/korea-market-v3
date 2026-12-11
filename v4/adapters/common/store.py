"""Durable JSON Stores for Positions, Daily Account State, and Order Intents."""
from __future__ import annotations

import json
import logging
from dataclasses import asdict, fields
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

from v4.adapters.common.atomic_io import atomic_write_json
from v4.core.models.portfolio import Position
from v4.core.ports.store import IDailyStateStore, IPositionStore

logger = logging.getLogger(__name__)
_POS_FIELDS = {f.name for f in fields(Position)}


def _ledger_key(symbol: str, strategy_id: str = "") -> str:
    return f"{strategy_id}:{symbol}" if strategy_id else f":{symbol}"


def _parse_entry_dt(raw_val: Any, default_tz: Optional[ZoneInfo]) -> Optional[datetime]:
    if isinstance(raw_val, str) and raw_val:
        try:
            dt = datetime.fromisoformat(raw_val)
        except ValueError:
            return None
    elif isinstance(raw_val, datetime):
        dt = raw_val
    else:
        return None
    if default_tz is not None and dt.tzinfo is None:
        return dt.replace(tzinfo=default_tz)
    return dt


def _deserialize_position(raw: Dict[str, Any], default_tz: Optional[ZoneInfo]) -> Position:
    data = {k: raw[k] for k in _POS_FIELDS if k in raw}
    data["entry_dt"] = _parse_entry_dt(data.get("entry_dt"), default_tz)
    if isinstance(data.get("metadata"), dict):
        data["metadata"] = dict(data["metadata"])
    return Position(**data)


class JsonPositionStore(IPositionStore):
    """Thread-safe atomic JSON ledger for multi-strategy position persistence."""

    def __init__(
        self,
        path: str | Path = "runtime/default/positions_ledger.json",
        *,
        default_tz: Optional[ZoneInfo] = None,
    ) -> None:
        self.path = Path(path)
        self.default_tz = default_tz
        self._lock = RLock()

    def load(self) -> Dict[str, Position]:
        with self._lock:
            if not self.path.exists():
                return {}
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
            except Exception as exc:
                logger.warning("Failed to read position ledger %s: %s", self.path, exc)
                return {}
            entries = raw.get("positions", {}) if isinstance(raw, dict) else {}
            out: Dict[str, Position] = {}
            for key, item in entries.items():
                if isinstance(item, dict) and item.get("symbol") and int(item.get("quantity", 0)) > 0:
                    out[str(key)] = _deserialize_position(item, self.default_tz)
            return out

    def save(self, positions: Dict[str, Position]) -> None:
        with self._lock:
            payload = {
                "positions": {
                    (_ledger_key(p.symbol, p.strategy_id) if ":" not in k else k): asdict(p)
                    for k, p in positions.items()
                    if p.quantity > 0 and p.symbol
                }
            }
            atomic_write_json(self.path, payload)

    def upsert(self, position: Position) -> None:
        with self._lock:
            data = self.load()
            key = _ledger_key(position.symbol, position.strategy_id)
            if position.quantity <= 0:
                data.pop(key, None)
            else:
                data[key] = position
            self.save(data)

    def remove(self, symbol: str, strategy_id: str = "") -> None:
        with self._lock:
            data = self.load()
            keys = [_ledger_key(symbol, strategy_id)] if strategy_id else [k for k, p in data.items() if p.symbol == symbol]
            for k in keys:
                data.pop(k, None)
            self.save(data)

    def reconcile_with_broker_positions(self, broker_positions: Dict[str, Position]) -> Dict[str, Position]:
        """Restores `entry_dt`, `strategy_id`, and `metadata` onto authoritative broker holdings."""
        with self._lock:
            by_sym = {p.symbol: p for p in self.load().values()}
            updated: Dict[str, Position] = {}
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
                    bpos.phase = saved.phase
                    if saved.stop_loss_price > 0.0:
                        bpos.stop_loss_price = saved.stop_loss_price
                    if saved.take_profit_price > 0.0:
                        bpos.take_profit_price = saved.take_profit_price
                    bpos.metadata = {**saved.metadata, **bpos.metadata}
                elif not bpos.strategy_id:
                    bpos.strategy_id = "external"
                    logger.warning("Broker holds %s (qty=%d) absent from ledger -> tagged 'external'", sym, bpos.quantity)
                updated[_ledger_key(sym, bpos.strategy_id)] = bpos
            self.save(updated)
            return broker_positions


class JsonDailyStateStore(IDailyStateStore):
    """Atomic JSON store for per-account daily PnL, streak, and circuit-breaker state."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._lock = RLock()

    def load_state(self) -> Dict[str, Any]:
        with self._lock:
            if not self.path.exists():
                return {}
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
                return raw if isinstance(raw, dict) else {}
            except Exception as exc:
                logger.warning("Failed to read daily state %s: %s", self.path, exc)
                return {}

    def save_state(self, state: Dict[str, Any]) -> None:
        with self._lock:
            atomic_write_json(self.path, dict(state))
