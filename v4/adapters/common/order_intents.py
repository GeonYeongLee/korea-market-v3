"""Durable Per-Account Order Intent Store (`order_intents.json`) for Crash-Safe Fill Recovery."""
from __future__ import annotations

import json
import logging
from pathlib import Path
from threading import RLock
from typing import Any, Dict, Optional

from v4.adapters.common.atomic_io import atomic_write_json

logger = logging.getLogger(__name__)


class JsonOrderIntentStore:
    """Persists `(order_id -> is_entry, reduce_only, strategy_id, tag, side, asset_class)` atomically."""

    def __init__(self, path: Optional[Path | str] = None) -> None:
        self.path: Optional[Path] = Path(path) if path is not None else None
        self._lock = RLock()
        self._intents: Dict[str, Dict[str, Any]] = {}
        if self.path is not None:
            self.load()

    def load(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            if self.path is None or not self.path.exists():
                return dict(self._intents)
            try:
                raw = json.loads(self.path.read_text(encoding="utf-8"))
                entries = raw.get("intents", {}) if isinstance(raw, dict) else {}
                self._intents = {
                    str(k): dict(v) for k, v in entries.items() if isinstance(v, dict)
                }
            except Exception as exc:
                logger.warning("Failed to load order intents %s: %s", self.path, exc)
            return dict(self._intents)

    def _flush(self) -> None:
        if self.path is not None:
            atomic_write_json(self.path, {"intents": self._intents})

    def record(
        self,
        order_id: str,
        *,
        symbol: str,
        side: str,
        is_entry: bool,
        reduce_only: bool,
        strategy_id: str = "",
        tag: str = "",
        asset_class: str = "KR_EQUITY",
    ) -> None:
        if not order_id:
            return
        with self._lock:
            self._intents[str(order_id)] = {
                "symbol": symbol,
                "side": side,
                "is_entry": bool(is_entry),
                "reduce_only": bool(reduce_only),
                "strategy_id": strategy_id,
                "tag": tag,
                "asset_class": asset_class,
            }
            self._flush()

    def get(self, order_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            item = self._intents.get(str(order_id))
            return dict(item) if item is not None else None

    def remove(self, order_id: str) -> None:
        with self._lock:
            if str(order_id) in self._intents:
                self._intents.pop(str(order_id), None)
                self._flush()
