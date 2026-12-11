"""Account-Isolated Lazy KIS Audit Telemetry (`v4/adapters/kis/telemetry.py`)."""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

from v4.adapters.common.audit import JsonlAuditSink

logger = logging.getLogger("korea_market.v4.adapters.kis.telemetry")

_SENSITIVE_KEYS = frozenset({
    "appkey", "appsecret", "authorization", "token", "approval_key",
    "cano", "acnt_prdt_cd", "account_no", "hashkey", "hts_id", "secret",
})


def mask_sensitive_dict(data: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Masks credential/account keys recursively before writing API telemetry."""
    if not data:
        return {}
    sanitized: Dict[str, Any] = {}
    for k, v in data.items():
        if str(k).lower() in _SENSITIVE_KEYS:
            if isinstance(v, str) and len(v) > 6:
                sanitized[k] = f"{v[:3]}***{v[-2:]}"
            else:
                sanitized[k] = "***MASKED***"
        elif isinstance(v, dict):
            sanitized[k] = mask_sensitive_dict(v)
        else:
            sanitized[k] = v
    return sanitized


class KisTelemetry:
    """Lazy, per-account JSONL API & WS telemetry sink with zero import-time side effects."""

    def __init__(self, logs_dir: Optional[Path | str] = None, *, enabled: Optional[bool] = None) -> None:
        self.logs_dir: Optional[Path] = Path(logs_dir) if logs_dir is not None else None
        is_pytest = bool(os.environ.get("PYTEST_CURRENT_TEST")) or os.environ.get("ENV") == "test"
        self.enabled: bool = (not is_pytest and self.logs_dir is not None) if enabled is None else bool(enabled)
        self._sinks: Dict[str, JsonlAuditSink] = {}

    def _get_sink(self, prefix: str) -> Optional[JsonlAuditSink]:
        if not self.enabled or self.logs_dir is None:
            return None
        day_str = datetime.now().strftime("%Y%m%d")
        key = f"{prefix}_{day_str}"
        sink = self._sinks.get(key)
        if sink is None:
            sink = JsonlAuditSink(self.logs_dir / f"{key}.jsonl")
            self._sinks[key] = sink
        return sink

    def record_api_call(
        self,
        endpoint: str,
        method: str,
        params: Optional[Dict[str, Any]] = None,
        body: Optional[Dict[str, Any]] = None,
        status_code: int = 200,
        rt_cd: str = "0",
        msg1: str = "",
        latency_ms: float = 0.0,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        sink = self._get_sink("live_api")
        if sink is None:
            return
        sink.emit("REST", {
            "timestamp": datetime.now().isoformat(),
            "endpoint": endpoint,
            "method": method.upper(),
            "params": mask_sensitive_dict(params),
            "body": mask_sensitive_dict(body),
            "status_code": status_code,
            "rt_cd": rt_cd,
            "msg1": msg1,
            "latency_ms": round(latency_ms, 2),
            **({"extra": extra} if extra else {}),
        })

    def record_ws_frame(
        self,
        *,
        frame_type: str,
        tr_id: str,
        symbol: str = "",
        data: Optional[Dict[str, Any]] = None,
    ) -> None:
        sink = self._get_sink("live_api")
        if sink is None:
            return
        sink.emit("WS", {
            "timestamp": datetime.now().isoformat(),
            "frame_type": frame_type,
            "tr_id": tr_id,
            "symbol": symbol,
            "data": mask_sensitive_dict(data),
        })

    def close(self) -> None:
        for sink in self._sinks.values():
            try:
                sink.close()
            except Exception as exc:
                logger.debug("Telemetry sink close warning: %s", exc)
        self._sinks.clear()


def append_raw_jsonl(path: Path, record: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")
