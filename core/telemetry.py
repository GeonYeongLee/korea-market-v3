"""
Real-Time Trading Audit & Diagnostic Telemetry Recorder
========================================================
Persists zero-gap audit trails for post-market backtest reconciliation:
  - logs/live_api_YYYYMMDD.jsonl           : Granular REST API and WebSocket message frames
  - logs/live_strategy_eval_YYYYMMDD.jsonl : Scanner, Entry, and Exit condition evaluations
  - logs/live_executions_YYYYMMDD.jsonl    : Order lifecycle, fill events, and tick slippage
  - logs/trades_audit_YYYYMMDD.jsonl       : Lifecycle trading events (backward compatible)
  - logs/scanner_audit_YYYYMMDD.jsonl      : Scanner funnel records (backward compatible)
  - logs/scanner_1min_YYYYMMDD.jsonl       : Minutely candidate snapshots (backward compatible)
  - logs/trading_YYYYMMDD.log              : Human-readable application stream log
"""

from __future__ import annotations

import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Any

from config.settings import settings
from core.telemetry_writer import (
    async_writer,
    compact_params,
    mask_sensitive_dict,
    shorten_endpoint,
)
from core.utils import KST

logger = logging.getLogger("kis.telemetry")

_KST = KST


class TelemetryManager:
    """Manages structured JSONL telemetry streams using non-blocking async disk writes."""

    _instance: TelemetryManager | None = None

    def __init__(self, logs_dir: Path | None = None) -> None:
        self.logs_dir = logs_dir or settings.logs_dir
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.today_str = datetime.now(_KST).strftime("%Y%m%d")
        self._recompute_file_paths()
        self._logging_configured = False

        is_testing = bool(os.environ.get("PYTEST_CURRENT_TEST")) or os.environ.get("ENV") == "test"
        self.audit_enabled = not is_testing

    def _recompute_file_paths(self) -> None:
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.app_log_file = self.logs_dir / f"trading_{self.today_str}.log"
        self.live_api_file = self.logs_dir / f"live_api_{self.today_str}.jsonl"

    def set_logs_dir(self, new_logs_dir: Path) -> None:
        self.logs_dir = Path(new_logs_dir)
        self._recompute_file_paths()

    def set_audit_enabled(self, enabled: bool) -> None:
        self.audit_enabled = enabled

    @classmethod
    def get_instance(cls) -> TelemetryManager:
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def setup_file_logging(self, level: int = logging.INFO) -> Path:
        if self._logging_configured:
            return self.app_log_file
        root_logger = logging.getLogger()
        root_logger.setLevel(level)
        if not any(isinstance(h, logging.FileHandler) for h in root_logger.handlers):
            fh = logging.FileHandler(self.app_log_file, encoding="utf-8")
            fh.setLevel(level)
            fh.setFormatter(
                logging.Formatter(
                    "%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S",
                )
            )
            root_logger.addHandler(fh)
        self._logging_configured = True
        return self.app_log_file

    def record_api_call(
        self,
        endpoint: str,
        method: str,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        status_code: int = 200,
        rt_cd: str = "0",
        msg1: str = "",
        latency_ms: float = 0.0,
        extra: dict[str, Any] | None = None,
    ) -> None:
        """Records REST API request/response with masked secrets and latency."""
        if not self.audit_enabled:
            return
        msg_cd = str((extra or {}).get("msg_cd", ""))
        is_ok = status_code == 200 and (str(rt_cd) == "0" or msg_cd in ("", "MCA00000"))
        rec = {
            "ts": datetime.now(_KST).isoformat(timespec="seconds"),
            "endpoint": shorten_endpoint(endpoint),
            "params": compact_params(params),
            "body": mask_sensitive_dict(body),
            "status": status_code,
            "rt": str(rt_cd),
            "latency": round(latency_ms, 2),
        }
        if method.upper() != "GET":
            rec["method"] = method.upper()
        if not is_ok and msg_cd and msg_cd != "MCA00000":
            rec["msg_cd"] = msg_cd
        if not is_ok and msg1:
            rec["msg1"] = msg1
        if extra:
            for k, v in extra.items():
                if k != "msg_cd":
                    rec[k] = v
        async_writer.write(self.live_api_file, rec)

    def record_ws_frame(
        self,
        frame_type: str,
        tr_id: str = "",
        symbol: str = "",
        data: dict[str, Any] | None = None,
    ) -> None:
        """Records WebSocket quote tick, execution notice, or control frame."""
        if not self.audit_enabled:
            return
        rec = {
            "ts": datetime.now(_KST).isoformat(timespec="seconds"),
            "frame_type": frame_type,
            "tr_id": tr_id,
            "symbol": symbol,
            "data": data or {},
        }
        async_writer.write(self.live_api_file, rec)

    def flush(self, timeout: float = 2.0) -> None:
        """Flushes the background async write buffer."""
        async_writer.flush(timeout=timeout)


# Global singleton instance
telemetry = TelemetryManager.get_instance()
