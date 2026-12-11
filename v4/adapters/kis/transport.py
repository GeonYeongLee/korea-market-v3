"""KIS Shared Transport: Credentials, Endpoints, Rate Limiter, and Token/Approval Manager."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Mapping, Optional

from v4.adapters.common.atomic_io import OsFileLock, atomic_write_json
from v4.adapters.common.transport import IHttpTransport, RequestsHttpTransport
from v4.core.accounts import AccountProfile, kis_token_cache_paths

logger = logging.getLogger("korea_market.v4.adapters.kis.transport")

KIS_PSEARCH_MAX_TPS = 1.0
ORDER_TPS_RESERVE_RATIO = 0.30
POLL_SAFETY_FACTOR = 1.05


def compute_condition_poll_min_cycle_sec(
    limiter_rate: float,
    calls_in_cycle: int = 1,
    psearch_max_tps: float = KIS_PSEARCH_MAX_TPS,
    order_reserve_ratio: float = ORDER_TPS_RESERVE_RATIO,
    safety_factor: float = POLL_SAFETY_FACTOR,
) -> float:
    usable_tps = max(0.5, float(limiter_rate) * max(0.1, 1.0 - float(order_reserve_ratio)))
    psearch_floor = float(safety_factor) / max(0.1, float(psearch_max_tps))
    budget_floor = (max(1, int(calls_in_cycle)) / usable_tps) * float(safety_factor)
    return max(psearch_floor, budget_floor)


@dataclass(frozen=True, slots=True)
class KisEndpoints:
    env: str
    rest_url: str
    ws_url: str
    tr_buy: str
    tr_sell: str
    tr_cancel: str
    tr_balance: str
    tr_ccld: str

    @classmethod
    def for_env(cls, env: str) -> "KisEndpoints":
        if env == "live":
            return cls(
                env="live",
                rest_url="https://openapi.koreainvestment.com:9443",
                ws_url="ws://ops.koreainvestment.com:21000",
                tr_buy="TTTC0012U",
                tr_sell="TTTC0011U",
                tr_cancel="TTTC0013U",
                tr_balance="TTTC8434R",
                tr_ccld="TTTC0081R",
            )
        return cls(
            env="paper",
            rest_url="https://openapivts.koreainvestment.com:29443",
            ws_url="ws://ops.koreainvestment.com:31000",
            tr_buy="VTTC0012U",
            tr_sell="VTTC0011U",
            tr_cancel="VTTC0013U",
            tr_balance="VTTC8434R",
            tr_ccld="VTTC0081R",
        )


@dataclass(frozen=True, slots=True)
class KisCredentials:
    app_key: str
    app_secret: str
    hts_id: str
    account_no: str
    account_prdt_cd: str

    @classmethod
    def from_profile(
        cls,
        profile: AccountProfile,
        env_map: Optional[Mapping[str, str]] = None,
        *,
        app_key: Optional[str] = None,
        app_secret: Optional[str] = None,
        hts_id: Optional[str] = None,
    ) -> "KisCredentials":
        src = env_map if env_map is not None else os.environ
        ak = app_key if app_key is not None else str(src.get(profile.credentials_ref.get("app_key_env", ""), "")).strip()
        sk = app_secret if app_secret is not None else str(src.get(profile.credentials_ref.get("app_secret_env", ""), "")).strip()
        hid = hts_id if hts_id is not None else str(src.get(profile.credentials_ref.get("hts_id_env", ""), "")).strip()
        return cls(
            app_key=ak,
            app_secret=sk,
            hts_id=hid,
            account_no=profile.account_no,
            account_prdt_cd=profile.account_prdt_cd or "01",
        )


class KisRateLimiter:
    """Thread-safe and Async-safe token-bucket limiter keyed cleanly by app_key."""

    def __init__(self, rate: float = 14.0, capacity: Optional[float] = None, min_interval_sec: float = 0.0) -> None:
        self.rate = max(1e-6, float(rate))
        self.capacity = max(1e-6, float(capacity if capacity is not None else self.rate))
        self.min_interval_sec = max(0.0, float(min_interval_sec))
        self.tokens = self.capacity
        self.last_update = time.monotonic()
        self._last_acquire: float = 0.0
        self.acquire_count: int = 0
        self._lock = threading.Lock()

    def _try_acquire(self, tokens: float) -> float:
        eff = max(0.0, min(float(tokens), self.capacity))
        with self._lock:
            now = time.monotonic()
            elapsed = max(0.0, now - self.last_update)
            self.last_update = now
            self.tokens = min(self.capacity, self.tokens + elapsed * self.rate)
            spacing_wait = (self._last_acquire + self.min_interval_sec - now) if (self.min_interval_sec > 0.0 and self._last_acquire > 0.0) else 0.0
            token_wait = ((eff - self.tokens) / self.rate) if self.tokens < eff else 0.0
            wait = max(spacing_wait, token_wait)
            if wait <= 0.0:
                self.tokens -= eff
                self._last_acquire = now
                self.acquire_count += 1
                return 0.0
            return wait

    async def acquire_async(self, tokens: float = 1.0) -> None:
        while (wait := self._try_acquire(tokens)) > 0.0:
            await asyncio.sleep(max(0.005, wait))


_LIMITERS_LOCK = threading.Lock()
_LIMITERS_BY_KEY: Dict[str, KisRateLimiter] = {}


def get_kis_rate_limiter(app_key: str, rate_tps: float) -> KisRateLimiter:
    key = f"{app_key}:{rate_tps:.4f}"
    with _LIMITERS_LOCK:
        lim = _LIMITERS_BY_KEY.get(key)
        if lim is None:
            lim = KisRateLimiter(rate=rate_tps)
            _LIMITERS_BY_KEY[key] = lim
        return lim


def reset_kis_rate_limiters() -> None:
    with _LIMITERS_LOCK:
        _LIMITERS_BY_KEY.clear()


def _ensure_aware_local(dt: datetime) -> datetime:
    """Normalizes naive datetimes to local-aware; converts aware ones to local time."""
    if dt.tzinfo is None:
        return dt.astimezone()
    return dt.astimezone()


class KisTokenManager:
    """Async OAuth2 token & in-memory WS approval manager with `sha256` sidecar `.lock` caching."""

    def __init__(
        self,
        profile: AccountProfile,
        credentials: Optional[KisCredentials] = None,
        http: Optional[IHttpTransport] = None,
        *,
        rest_url: Optional[str] = None,
    ) -> None:
        self.profile = profile
        self.creds = credentials or KisCredentials.from_profile(profile)
        self.http: IHttpTransport = http or RequestsHttpTransport()
        self.endpoints = KisEndpoints.for_env(profile.env)
        self.rest_url = (rest_url or self.endpoints.rest_url).rstrip("/")
        self.token_json_path, self.token_lock_path = kis_token_cache_paths(profile, self.creds.app_key)
        self._cached_token: Optional[str] = None
        self._cached_expires_at: Optional[datetime] = None
        self._cached_approval_key: Optional[str] = None
        self._async_lock = asyncio.Lock()

    def _read_disk_token(self) -> Optional[str]:
        if not self.token_json_path.exists():
            return None
        try:
            data = json.loads(self.token_json_path.read_text(encoding="utf-8"))
            exp_raw = data.get("expires_at")
            if not exp_raw:
                return None
            exp = _ensure_aware_local(datetime.fromisoformat(str(exp_raw)))
            if datetime.now().astimezone() + timedelta(minutes=60) >= exp:
                return None
            tok = data.get("access_token")
            if tok:
                self._cached_token = str(tok)
                self._cached_expires_at = exp
                return self._cached_token
        except Exception as exc:
            logger.warning("Failed reading KIS token cache %s: %s", self.token_json_path, exc)
        return None

    def _write_disk_token(self, token: str, expires_at: datetime) -> None:
        expires_at = _ensure_aware_local(expires_at)
        self._cached_token = token
        self._cached_expires_at = expires_at
        atomic_write_json(
            self.token_json_path,
            {
                "access_token": token,
                "expires_at": expires_at.isoformat(),
                "env": self.profile.env,
                "account_id": self.profile.account_id,
                "saved_at": datetime.now().isoformat(),
            },
        )

    def _fetch_valid_cached_locked(self) -> Optional[str]:
        if self._cached_token and self._cached_expires_at and datetime.now().astimezone() + timedelta(minutes=60) < _ensure_aware_local(self._cached_expires_at):
            return self._cached_token
        return self._read_disk_token()

    async def get_access_token(self, force_refresh: bool = False) -> str:
        async with self._async_lock:
            if not force_refresh:
                if cached := self._fetch_valid_cached_locked():
                    return cached
            with OsFileLock(self.token_lock_path, wait_timeout=5.0):
                if not force_refresh:
                    if cached := self._read_disk_token():
                        return cached
                if not self.creds.app_key or not self.creds.app_secret:
                    raise ValueError(f"[{self.profile.account_id}] KIS app_key/app_secret missing")
                resp = await self.http.request(
                    "POST",
                    f"{self.rest_url}/oauth2/tokenP",
                    headers={"content-type": "application/json"},
                    json_body={
                        "grant_type": "client_credentials",
                        "appkey": self.creds.app_key,
                        "appsecret": self.creds.app_secret,
                    },
                    timeout=10.0,
                )
                if resp.status_code != 200:
                    raise RuntimeError(f"KIS Token acquisition failed: HTTP {resp.status_code} ({resp.text[:200]})")
                data = resp.json()
                tok = str(data.get("access_token") or "")
                if not tok:
                    raise RuntimeError(f"KIS Token response missing access_token: {data}")
                exp_str = data.get("access_token_token_expired")
                try:
                    exp_at = _ensure_aware_local(datetime.strptime(str(exp_str), "%Y-%m-%d %H:%M:%S")) if exp_str else (
                        datetime.now().astimezone() + timedelta(seconds=int(data.get("expires_in", 86400)))
                    )
                except ValueError:
                    exp_at = datetime.now().astimezone() + timedelta(seconds=int(data.get("expires_in", 86400)))
                self._write_disk_token(tok, exp_at)
                return tok

    async def invalidate_access_token(self) -> None:
        async with self._async_lock:
            self._cached_token = None
            self._cached_expires_at = None
            if self.token_json_path.exists():
                try:
                    self.token_json_path.unlink()
                except OSError:
                    pass

    async def get_approval_key(self, force_refresh: bool = False) -> str:
        async with self._async_lock:
            if not force_refresh and self._cached_approval_key:
                return self._cached_approval_key
            if not self.creds.app_key or not self.creds.app_secret:
                raise ValueError(f"[{self.profile.account_id}] KIS app_key/app_secret missing for WS Approval")
            resp = await self.http.request(
                "POST",
                f"{self.rest_url}/oauth2/Approval",
                headers={"content-type": "application/json"},
                json_body={
                    "grant_type": "client_credentials",
                    "appkey": self.creds.app_key,
                    "secretkey": self.creds.app_secret,
                },
                timeout=10.0,
            )
            if resp.status_code != 200:
                raise RuntimeError(f"KIS WS Approval failed: HTTP {resp.status_code}")
            data = resp.json()
            key = str(data.get("approval_key") or "")
            if not key:
                raise RuntimeError(f"KIS WS Approval missing approval_key: {data}")
            self._cached_approval_key = key
            return key

    def invalidate_approval_key(self) -> None:
        self._cached_approval_key = None
