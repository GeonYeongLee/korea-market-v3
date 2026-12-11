"""Shared Adapter Infrastructure Package."""
from __future__ import annotations

from v4.adapters.common.atomic_io import OsFileLock, ProcessLockError, atomic_write_json
from v4.adapters.common.audit import JsonlAuditSink, NullAuditSink
from v4.adapters.common.store import JsonDailyStateStore, JsonPositionStore
from v4.adapters.common.transport import (
    HttpResponse,
    IHttpTransport,
    IWsTransport,
    RequestsHttpTransport,
)

__all__ = [
    "HttpResponse",
    "IHttpTransport",
    "IWsTransport",
    "JsonDailyStateStore",
    "JsonPositionStore",
    "JsonlAuditSink",
    "NullAuditSink",
    "OsFileLock",
    "ProcessLockError",
    "RequestsHttpTransport",
    "atomic_write_json",
]
