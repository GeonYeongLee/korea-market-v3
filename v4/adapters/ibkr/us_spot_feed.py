"""IBKR US equity 1-minute feed (core IRealtimeFeedPort)."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Mapping
from datetime import UTC, date, datetime, time
from typing import Any

import pandas as pd

from v4.adapters.ibkr._client import import_ibkr_module
from v4.adapters.ibkr.session import IbkrSession
from v4.adapters.ibkr.us_spot import _bar_to_minute_bar, _et_zone, compute_reconnect_delay
from v4.core.models import BarCloseEvent, MarketEvent, MinuteBar
from v4.core.ports.feed import IRealtimeFeedPort
from v4.core.registry import FeedRegistry

logger = logging.getLogger("korea_market.v4.adapters.ibkr.us_spot_feed")


class IbkrUsSpotFeed(IRealtimeFeedPort):
    """IBKR 1m completed-bar streamer for a US equity symbol_root."""

    def __init__(
        self,
        profile: Any = None,
        *,
        symbol_root: str = "AAPL",
        symbol_roots: list[str] | None = None,
        host: str = "127.0.0.1",
        port: int = 7497,
        client_id: int = 14,
        heartbeat_timeout_sec: float = 90.0,
        on_watchdog_alert: Callable[[str], None] | None = None,
        ib_factory: Callable[[], Any] | None = None,
        session: IbkrSession | None = None,
    ) -> None:
        self.symbol_root = str(symbol_root)
        self.symbol_roots: list[str] = list(symbol_roots or [symbol_root])
        self.host = str(getattr(profile, "feed_host", None) or getattr(profile, "host", None) or host)
        self.port = int(getattr(profile, "feed_port", None) or getattr(profile, "port", None) or port)
        _cid = getattr(profile, "feed_client_id", None)
        if _cid is None:
            _cid = getattr(profile, "client_id", None)
        self.client_id = int(_cid if _cid is not None else client_id)
        self.heartbeat_timeout_sec = float(heartbeat_timeout_sec)
        self.on_watchdog_alert = on_watchdog_alert
        self._ib_factory = ib_factory
        self._session = session or IbkrSession.acquire(self.host, self.port, self.client_id, ib_factory=ib_factory)
        self._contracts: dict[str, Any] = {}
        self._running: bool = False
        self._started = False
        self._subscribed: list[str] = list(self.symbol_roots)
        self._queue: asyncio.Queue[MarketEvent] = asyncio.Queue()
        self._last_emitted: pd.Timestamp | None = None
        self._last_bar_wall_ts: float = 0.0

    @property
    def _ib(self) -> Any:
        return self._session.ib

    def _build_stock(self, symbol: str) -> Any:
        mod = import_ibkr_module()
        return mod.Stock(symbol, "SMART", "USD")

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        await self._session.ensure_connected()
        self._ib.reqMarketDataType(1)
        for root in self.symbol_roots:
            contract = self._build_stock(root)
            await self._ib.qualifyContractsAsync(contract)
            self._contracts[root] = contract
        self._running = True
        self._last_bar_wall_ts = asyncio.get_running_loop().time()

    async def stop(self) -> None:
        self._running = False
        if self._started:
            self._started = False
            self._session.release()

    def request_stop(self) -> None:
        self._running = False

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
        contract = self._contracts.get(symbol)
        if contract is None:
            contract = self._build_stock(symbol)
        if self._ib is None:
            raise RuntimeError("IbkrUsSpotFeed must be started before fetch_history()")
        end_str = ""
        if as_of is not None:
            end_str = datetime.combine(as_of, time(23, 59), tzinfo=UTC).strftime("%Y%m%d-%H:%M:%S UTC")
        days = max(1, (int(lookback_bars) + 500) // 450)
        raw = await self._ib.reqHistoricalDataAsync(
            contract, endDateTime=end_str, durationStr=f"{days} D",
            barSizeSetting="1 min", whatToShow="TRADES", useRTH=False, formatDate=2, keepUpToDate=False,
        )
        bars = [_bar_to_minute_bar(symbol, b) for b in (raw or [])]
        return bars[-int(lookback_bars):] if int(lookback_bars) > 0 else []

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

    def _emit(self, raw_bar: Any, source: str = "IBKR_TWS") -> bool:
        mbar = _bar_to_minute_bar(self.symbol_root, raw_bar, source=source)
        ts = pd.Timestamp(mbar.dt)
        if self._last_emitted is not None and ts <= self._last_emitted:
            return False
        self._last_emitted = ts
        self._queue.put_nowait(BarCloseEvent(symbol=mbar.symbol, dt=mbar.dt, bar=mbar, is_backfill=(source == "IBKR_BACKFILL")))
        return True

    def _on_bar_update(self, bars: Any, has_new_bar: bool) -> None:
        if not bars:
            return
        self._last_bar_wall_ts = asyncio.get_running_loop().time()
        if not has_new_bar or len(bars) < 2:
            return
        self._emit(bars[-2], source="IBKR_TWS")

    async def stream_events(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> AsyncIterator[MarketEvent]:
        if self._ib is None or not self._contracts:
            await self.start()
        attempt = 0
        contract = self._contracts.get(self.symbol_root) or next(iter(self._contracts.values()))
        while self._running:
            stream_bars = None
            try:
                stream_bars = await self._ib.reqHistoricalDataAsync(
                    contract, endDateTime="", durationStr="1800 S",
                    barSizeSetting="1 min", whatToShow="TRADES", useRTH=False, formatDate=2, keepUpToDate=True,
                )
                for raw_bar in list(stream_bars)[:-1]:
                    self._emit(raw_bar, source="IBKR_BACKFILL")
                stream_bars.updateEvent += self._on_bar_update
                attempt = 0
                last_hb = asyncio.get_running_loop().time()
                self._last_bar_wall_ts = last_hb
                try:
                    while self._running:
                        try:
                            ev = await asyncio.wait_for(self._queue.get(), timeout=2.0)
                            yield ev
                        except TimeoutError:
                            if not self._running:
                                break
                            now_wall = asyncio.get_running_loop().time()
                            if (now_wall - last_hb) >= 15.0:
                                last_hb = now_wall
                                if not self.check_heartbeat(now_wall, datetime.now(_et_zone())):
                                    raise ConnectionError("IBKR RTH bar stall detected by watchdog; restarting stream")
                                if not self._ib.isConnected():
                                    raise ConnectionError("IBKR TWS socket disconnected")
                finally:
                    try:
                        stream_bars.updateEvent -= self._on_bar_update
                    except Exception:
                        pass
                    try:
                        self._ib.cancelHistoricalData(stream_bars)
                    except Exception:
                        pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._running:
                    break
                delay = compute_reconnect_delay(attempt)
                attempt += 1
                logger.warning("IBKR stream error (%s); reconnecting in %.1fs...", exc, delay)
                await asyncio.sleep(delay)
                try:
                    if not self._ib.isConnected():
                        await self._ib.connectAsync(self.host, self.port, clientId=self.client_id, timeout=10.0)
                        await self._ib.qualifyContractsAsync(contract)
                except Exception as rec_exc:
                    logger.error("IBKR reconnect attempt failed: %s", rec_exc)


FeedRegistry.register("ibkr_us_spot", IbkrUsSpotFeed)
