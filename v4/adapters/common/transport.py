"""Vendor-Neutral Async HTTP / WS Transport Interfaces & Thread-Local Requests Implementation."""
from __future__ import annotations

import asyncio
import json as json_mod
import threading
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, Optional

import requests


@dataclass(frozen=True, slots=True)
class HttpResponse:
    status_code: int
    headers: Dict[str, str] = field(default_factory=dict)
    text: str = ""
    _json_data: Optional[Any] = field(default=None, repr=False, compare=False)

    def json(self) -> Any:
        if self._json_data is not None:
            return self._json_data
        return json_mod.loads(self.text)


class IHttpTransport(ABC):
    """Async HTTP transport contract enabling 100% offline endpoint unit testing."""

    @abstractmethod
    async def request(
        self,
        method: str,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        timeout: float = 10.0,
    ) -> HttpResponse: ...

    async def close(self) -> None:
        return None


class IWsTransport(ABC):
    """Async WebSocket transport contract for offline WS frame testing."""

    @property
    @abstractmethod
    def is_connected(self) -> bool: ...

    @abstractmethod
    async def connect(self, url: str, headers: Optional[Dict[str, str]] = None) -> None: ...

    @abstractmethod
    async def send(self, data: str) -> None: ...

    @abstractmethod
    async def recv(self) -> str: ...

    @abstractmethod
    async def close(self) -> None: ...


class RequestsHttpTransport(IHttpTransport):
    """Thread-safe `requests.Session` (thread-local) wrapped via `asyncio.to_thread`."""

    def __init__(self) -> None:
        self._local = threading.local()
        self._sessions: list[requests.Session] = []
        self._lock = threading.Lock()

    def _get_session(self) -> requests.Session:
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = requests.Session()
            self._local.session = sess
            with self._lock:
                self._sessions.append(sess)
        return sess

    def _sync_request(
        self,
        method: str,
        url: str,
        headers: Optional[Dict[str, str]],
        params: Optional[Dict[str, Any]],
        json_body: Optional[Dict[str, Any]],
        timeout: float,
    ) -> HttpResponse:
        resp = self._get_session().request(
            method=method.upper(),
            url=url,
            headers=headers,
            params=params,
            json=json_body,
            timeout=timeout,
        )
        return HttpResponse(
            status_code=int(resp.status_code),
            headers={str(k): str(v) for k, v in resp.headers.items()},
            text=resp.text,
        )

    async def request(
        self,
        method: str,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        timeout: float = 10.0,
    ) -> HttpResponse:
        return await asyncio.to_thread(
            self._sync_request, method, url, headers, params, json_body, timeout
        )

    async def close(self) -> None:
        with self._lock:
            sessions = list(self._sessions)
            self._sessions.clear()
        for sess in sessions:
            try:
                sess.close()
            except Exception:
                pass
