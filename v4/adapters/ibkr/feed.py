"""IBKR TWS CME futures 1-minute feed (core IContractRollableFeed)."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Mapping
from datetime import date, datetime, time
from typing import Any

import pandas as pd

from v4.adapters.ibkr._client import import_ibkr_module
from v4.adapters.ibkr.session import IbkrSession
from v4.core.models import BarCloseEvent, MarketEvent, MinuteBar
from v4.core.ports.feed import IContractRollableFeed
from v4.core.registry import FeedRegistry
from v4.core.rules.cme_futures import CmeFuturesPolicy

logger = logging.getLogger("korea_market.v4.adapters.ibkr.feed")
_POLICY = CmeFuturesPolicy()
_ET = None


def _et_zone():
    global _ET
    if _ET is None:
        from zoneinfo import ZoneInfo

        _ET = ZoneInfo("US/Eastern")
    return _ET


def compute_reconnect_delay(attempt: int, base_sec: float = 2.0, cap_sec: float = 60.0) -> float:
    return float(min(cap_sec, base_sec * (2 ** max(0, attempt))))


def _is_epoch_string(val: str) -> bool:
    s = val.strip()
    if not s:
        return False
    try:
        float(s)
        return s.replace(".", "", 1).lstrip("-").isdigit()
    except ValueError:
        return False


def _bar_to_minute_bar(symbol: str, bar: Any, source: str = "IBKR_TWS") -> MinuteBar:
    raw_date = bar.date
    if isinstance(raw_date, (int, float)):
        dt_utc = pd.Timestamp(float(raw_date), unit="s", tz="UTC")
    elif isinstance(raw_date, str):
        stripped = raw_date.strip()
        if _is_epoch_string(stripped):
            dt_utc = pd.Timestamp(float(stripped), unit="s", tz="UTC")
        else:
            parts = stripped.rsplit(" ", 1)
            if len(parts) == 2 and ("/" in parts[1] or parts[1] in ("UTC", "EST", "EDT", "KST", "GMT")):
                dt_naive = pd.Timestamp(parts[0].strip())
                tz_map = {"EST": "US/Eastern", "EDT": "US/Eastern", "KST": "Asia/Seoul"}
                tz_name = tz_map.get(parts[1], parts[1])
                dt_utc = dt_naive.tz_localize(tz_name).tz_convert("UTC")
            else:
                dt_raw = pd.Timestamp(stripped)
                dt_utc = dt_raw.tz_localize("UTC") if dt_raw.tzinfo is None else dt_raw.tz_convert("UTC")
    else:
        dt_raw = pd.Timestamp(raw_date)
        dt_utc = dt_raw.tz_localize("UTC") if dt_raw.tzinfo is None else dt_raw.tz_convert("UTC")
    dt_et = dt_utc.tz_convert(_et_zone())
    return MinuteBar(
        symbol=symbol, dt=dt_et.to_pydatetime(),
        open=float(bar.open), high=float(bar.high), low=float(bar.low), close=float(bar.close),
        volume=int(max(0, float(getattr(bar, "volume", 0) or 0))), source=source,
    )


class IbkrFuturesFeed(IContractRollableFeed):
    """Async IBKR TWS 1-minute completed-bar streamer with warm-up & heartbeat watchdog."""

    def __init__(
        self,
        profile: Any = None,
        *,
        symbol_root: str = "NQ",
        symbol_roots: list[str] | None = None,
        host: str = "127.0.0.1",
        port: int = 7496,
        client_id: int = 11,
        contract_month: str | None = None,
        heartbeat_timeout_sec: float = 90.0,
        on_watchdog_alert: Callable[[str], None] | None = None,
        ib_factory: Callable[[], Any] | None = None,
        session: IbkrSession | None = None,
    ) -> None:
        self.symbol_root = str((getattr(profile, "feed_type", None) and symbol_root) or symbol_root)
        self.symbol_roots: list[str] = list(symbol_roots or [symbol_root])
        self.host = str(getattr(profile, "feed_host", None) or getattr(profile, "host", None) or host)
        self.port = int(getattr(profile, "feed_port", None) or getattr(profile, "port", None) or port)
        _cid = getattr(profile, "feed_client_id", None)
        if _cid is None:
            _cid = getattr(profile, "client_id", None)
        self.client_id = int(_cid if _cid is not None else client_id)
        self.contract_month = contract_month
        self.heartbeat_timeout_sec = float(heartbeat_timeout_sec)
        self.on_watchdog_alert = on_watchdog_alert
        self._ib_factory = ib_factory
        self._session = session or IbkrSession.acquire(self.host, self.port, self.client_id, ib_factory=ib_factory)
        self._contract: Any = None
        self._contracts: dict[str, Any] = {}
        self._pinned: dict[str, str] = {}
        self._running: bool = False
        self._subscribed: list[str] = list(self.symbol_roots)
        self._queue: asyncio.Queue[MarketEvent] = asyncio.Queue()
        self._last_emitted_bar_dt: pd.Timestamp | None = None
        self._last_bar_wall_ts: float = 0.0
        self._rollover_requested: bool = False
        self._warmup_bars: list[MinuteBar] = []
        self._started = False

    @property
    def _ib(self) -> Any:
        return self._session.ib

    def _create_ib(self) -> Any:
        if self._ib_factory is not None:
            return self._ib_factory()
        return import_ibkr_module().IB()

    def _build_contract(self, symbol_root: str, month_yyyymm: str) -> Any:
        return import_ibkr_module().Future(
            symbol=symbol_root, lastTradeDateOrContractMonth=month_yyyymm, exchange="CME", currency="USD"
        )

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        await self._session.ensure_connected()
        ib = self._ib
        ib.reqMarketDataType(1)
        for root in self.symbol_roots:
            _, month_yyyymm = _POLICY.resolve_front_month(root, as_of=date.today(), year_digits=1)
            target_month = self._pinned.get(root) or self.contract_month or month_yyyymm
            contract = self._build_contract(root, target_month)
            await ib.qualifyContractsAsync(contract)
            self._contracts[root] = contract
            if root == self.symbol_root:
                self._contract = contract
        self._running = True
        self._last_bar_wall_ts = asyncio.get_running_loop().time()
        logger.info("Connected to IBKR TWS %s:%s | roots=%s", self.host, self.port, self.symbol_roots)

    def pin_contract(self, symbol_root: str, contract_month: str) -> None:
        self._pinned[symbol_root] = contract_month
        if symbol_root == self.symbol_root:
            self.contract_month = contract_month

    def unpin_contract(self, symbol_root: str) -> None:
        self._pinned.pop(symbol_root, None)
        if symbol_root == self.symbol_root:
            self.contract_month = None

    async def refresh_contract_if_rolled(self, as_of: date | None = None) -> list[str]:
        if self._ib is None:
            return []
        rolled: list[str] = []
        for root in list(self.symbol_roots):
            if root in self._pinned or self.contract_month is not None:
                continue
            _, month_yyyymm = _POLICY.resolve_front_month(root, as_of=as_of or date.today(), year_digits=1)
            contract = self._contracts.get(root)
            cur_ym = str(getattr(contract, "lastTradeDateOrContractMonth", "") or "") if contract is not None else ""
            if cur_ym[:6] == month_yyyymm:
                continue
            new_contract = self._build_contract(root, month_yyyymm)
            await self._ib.qualifyContractsAsync(new_contract)
            self._contracts[root] = new_contract
            if root == self.symbol_root:
                self._contract = new_contract
            rolled.append(root)
        if rolled:
            self._rollover_requested = True
        return rolled

    def request_stop(self) -> None:
        self._running = False

    def supports_rollover_rewarm(self) -> bool:
        return bool(self._ib is not None and hasattr(self._ib, "reqHistoricalDataAsync"))

    async def stop(self) -> None:
        self._running = False
        if self._started:
            self._started = False
            self._session.release()

    async def subscribe(self, symbol: str, venue_hint: Mapping[str, Any] | None = None) -> bool:
        if symbol not in self._subscribed:
            self._subscribed.append(symbol)
        return True

    async def unsubscribe(self, symbol: str) -> None:
        if symbol in self._subscribed:
            self._subscribed.remove(symbol)

    def active_symbols(self) -> list[str]:
        return list(self._subscribed)

    async def fetch_history(
        self, symbol: str, lookback_bars: int, bar_interval: str = "1m",
        as_of: date | None = None,
    ) -> list[MinuteBar]:
        from v4.adapters.ibkr.history import fetch_history_for_feed

        return await fetch_history_for_feed(self, symbol, lookback_bars, as_of=as_of)

    async def fetch_warmup_bars(self, duration_str: str = "35 D", max_chunk_days: int = 2) -> list[MinuteBar]:
        days = 35
        ds = str(duration_str).strip().upper()
        if ds.endswith(" D"):
            try:
                days = int(ds[:-2].strip())
            except ValueError:
                days = 35
        return await self.fetch_history(self.symbol_root, days * 1400)

    def check_heartbeat(self, now_wall_ts: float, now_et: datetime) -> bool:
        et = _et_zone()
        et_dt = now_et.astimezone(et) if now_et.tzinfo is not None else now_et.replace(tzinfo=et)
        et_t = et_dt.time()
        in_rth = et_dt.weekday() < 5 and time(9, 30) <= et_t <= time(16, 0)
        if not in_rth or self._last_bar_wall_ts <= 0.0:
            return True
        gap = now_wall_ts - self._last_bar_wall_ts
        if gap > self.heartbeat_timeout_sec:
            msg = f"IBKR Heartbeat Watchdog: No bar received for {gap:.1f}s during active RTH!"
            logger.error(msg)
            if self.on_watchdog_alert is not None:
                self.on_watchdog_alert(msg)
            return False
        return True

    def _emit_closed_bar(self, raw_bar: Any, source: str = "IBKR_TWS") -> bool:
        mbar = _bar_to_minute_bar(self.symbol_root, raw_bar, source=source)
        ts = pd.Timestamp(mbar.dt)
        if self._last_emitted_bar_dt is not None and ts <= self._last_emitted_bar_dt:
            return False
        self._last_emitted_bar_dt = ts
        self._queue.put_nowait(BarCloseEvent(symbol=mbar.symbol, dt=mbar.dt, bar=mbar, is_backfill=(source == "IBKR_BACKFILL")))
        return True

    def _on_ib_bar_update(self, bars: Any, has_new_bar: bool) -> None:
        if not bars:
            return
        self._last_bar_wall_ts = asyncio.get_running_loop().time()
        if not has_new_bar or len(bars) < 2:
            return
        self._emit_closed_bar(bars[-2], source="IBKR_TWS")

    def _backfill_stream_bars(self, stream_bars: Any) -> int:
        if not stream_bars or len(stream_bars) < 2:
            return 0
        emitted = 0
        for raw_bar in list(stream_bars)[:-1]:
            if self._emit_closed_bar(raw_bar, source="IBKR_BACKFILL"):
                emitted += 1
        return emitted

    async def stream_events(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> AsyncIterator[MarketEvent]:
        from v4.adapters.ibkr.stream import stream_events_for_feed

        async for ev in stream_events_for_feed(self, start_date=start_date, end_date=end_date):
            yield ev


FeedRegistry.register("ibkr_us_futures", IbkrFuturesFeed)

