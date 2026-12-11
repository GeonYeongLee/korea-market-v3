"""Reference-counted shared IBKR session (account/client_id isolated)."""
from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import Any

logger = logging.getLogger("korea_market.v4.adapters.ibkr.session")


def _default_factory() -> Any:
    from v4.adapters.ibkr._client import import_ibkr_module

    return import_ibkr_module().IB()


class IbkrSession:
    """One TWS connection per (host, port, client_id), reference-counted."""

    _registry: dict[tuple[str, int, int], IbkrSession] = {}
    _registry_lock = threading.Lock()

    def __init__(self, host: str, port: int, client_id: int, *, ib_factory: Callable[[], Any] | None = None) -> None:
        self.host = str(host)
        self.port = int(port)
        self.client_id = int(client_id)
        self._ib_factory = ib_factory or _default_factory
        self._ib: Any = None
        self._refcount = 0
        self._lock = threading.RLock()

    @classmethod
    def acquire(cls, host: str, port: int, client_id: int, *, ib_factory: Callable[[], Any] | None = None) -> IbkrSession:
        key = (str(host), int(port), int(client_id))
        with cls._registry_lock:
            sess = cls._registry.get(key)
            if sess is None:
                sess = cls(host, port, client_id, ib_factory=ib_factory)
                cls._registry[key] = sess
        sess._refcount += 1
        return sess

    def release(self) -> None:
        with self._lock:
            self._refcount = max(0, self._refcount - 1)
            if self._refcount == 0 and self._ib is not None:
                try:
                    if not hasattr(self._ib, "isConnected") or self._ib.isConnected():
                        self._ib.disconnect()
                except Exception as exc:  # pragma: no cover - defensive disconnect
                    logger.warning("IBKR disconnect warning: %s", exc)
                self._ib = None

    @property
    def refcount(self) -> int:
        return int(self._refcount)

    @property
    def ib(self) -> Any:
        return self._ib

    async def ensure_connected(self) -> Any:
        if self._ib is None:
            self._ib = self._ib_factory()
        if hasattr(self._ib, "isConnected") and not self._ib.isConnected():
            await self._ib.connectAsync(self.host, self.port, clientId=self.client_id, timeout=10.0)
        return self._ib

    @classmethod
    def reset_for_tests(cls) -> None:
        with cls._registry_lock:
            cls._registry.clear()
