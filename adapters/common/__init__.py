"""Shared Adapter Infrastructure Package."""
from __future__ import annotations

from adapters.common.atomic_io import OsFileLock, ProcessLockError, atomic_write_json
from adapters.common.audit import JsonlAuditSink, NullAuditSink
from adapters.common.store import JsonDailyStateStore, JsonPositionStore
from adapters.common.transport import (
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
