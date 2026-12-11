"""KIS Live WebSocket Realtime Feed Adapter (`v4/adapters/kis/kr_spot/feed.py`)."""
from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from datetime import date, time
from typing import Any, AsyncIterator, Callable, Dict, List, Mapping, Optional, Set

from v4.adapters.common.transport import IWsTransport
from v4.adapters.kis.kr_spot.bar_accumulator import BarAccumulator
from v4.adapters.kis.kr_spot.clock import KisLiveClock
from v4.adapters.kis.kr_spot.feed_parser import build_ws_sub_payload
from v4.adapters.kis.kr_spot.venue import KisVenueResolver
from v4.adapters.kis.kr_spot.ws_session import run_pulse_and_watchdog_loop, run_ws_loop
from v4.adapters.kis.telemetry import KisTelemetry
from v4.adapters.kis.transport import KisEndpoints, KisTokenManager
from v4.core.accounts import AccountProfile
from v4.core.models import MarketEvent
from v4.core.ports import IBrokerPort, IClock, IConditionSearchPort, IRealtimeFeedPort
from v4.core.registry import FeedRegistry

logger = logging.getLogger("korea_market.v4.adapters.kis.kr_spot.feed")
MAX_WS_SLOTS = 40


class _WebsocketsTransport(IWsTransport):
    """Default lazy `websockets` wrapper implementing `IWsTransport`."""

    def __init__(self) -> None:
        self._conn: Any = None

    @property
    def is_connected(self) -> bool:
        if self._conn is None:
            return False
        if hasattr(self._conn, "open"):
            return bool(self._conn.open)
        return getattr(getattr(self._conn, "state", None), "name", "") == "OPEN" or getattr(self._conn, "state", None) == 1

    async def connect(self, url: str, headers: Optional[Dict[str, str]] = None) -> None:
        import websockets
        self._conn = await websockets.connect(url, ping_interval=30, ping_timeout=10)

    async def send(self, data: str) -> None:
        if self._conn is not None:
            await self._conn.send(data)

    async def recv(self) -> str:
        msg = await self._conn.recv()
        return msg.decode("utf-8") if isinstance(msg, bytes) else str(msg)

    async def close(self) -> None:
        if self._conn is not None:
            try:
                await self._conn.close()
            finally:
                self._conn = None


class KisKrSpotFeed(IRealtimeFeedPort):
    """Async KIS WebSocket + wall-clock pulse feed implementing `IRealtimeFeedPort`."""

    def __init__(
        self,
        profile: AccountProfile,
        *,
        token_mgr: Optional[KisTokenManager] = None,
        ws_factory: Optional[Callable[[], IWsTransport]] = None,
        broker: Optional[IBrokerPort] = None,
        clock: Optional[IClock] = None,
        condition_search: Optional[IConditionSearchPort] = None,
        telemetry: Optional[KisTelemetry] = None,
        nxt_symbols: Optional[Set[str]] = None,
        nxt_file: Optional[str] = "data/metadata/nxt_symbols.json",
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        session_end_time: Optional[time] = None,
        poll_interval_sec: float = 0.0,
        housekeeping_interval_sec: float = 1.0,
        reconnect_delay_sec: float = 3.0,
        venue: Optional[KisVenueResolver] = None,
    ) -> None:
        self.profile = profile
        self.endpoints = KisEndpoints.for_env(profile.env)
        self.token_mgr = token_mgr or KisTokenManager(profile)
        self.ws_factory: Callable[[], IWsTransport] = ws_factory or _WebsocketsTransport
        self.broker = broker
        self.clock = clock or KisLiveClock()
        self.condition_search = condition_search
        self.telemetry = telemetry or KisTelemetry(profile.log_dir)
        self.venue = venue or KisVenueResolver.from_config(None, nxt_symbols, nxt_file)

        self.market_open_time = market_open_time
        self.market_close_time = market_close_time
        self.session_end_time = session_end_time
        self.poll_interval_sec = float(poll_interval_sec)
        self.housekeeping_interval_sec = float(housekeeping_interval_sec)
        self.reconnect_delay_sec = float(reconnect_delay_sec)

        self._subscriptions: OrderedDict[str, str] = OrderedDict()
        self._sub_lock = asyncio.Lock()
        self._accumulator = BarAccumulator(market_open_time=market_open_time)
        self._queue: asyncio.Queue[Optional[MarketEvent]] = asyncio.Queue()
        self._ws: Optional[IWsTransport] = None
        self._running = False
        self._started = False
        self._connected_once = False
        self._tasks: List[asyncio.Task[Any]] = []
        self._aes_key: Optional[str] = None
        self._aes_iv: Optional[str] = None
        self.connection_state: str = "DISCONNECTED"
        self.last_msg_mono: float = 0.0

    @property
    def ws_url(self) -> str:
        return f"{self.endpoints.ws_url}/tryitout/H0UNCNT0"

    @property
    def is_connected(self) -> bool:
        return bool(self._ws is not None and self._ws.is_connected)

    def active_symbols(self) -> List[str]:
        return list(self._subscriptions.keys())

    def _protected_symbols(self) -> Set[str]:
        protected: Set[str] = set()
        if self.broker is None:
            return protected
        for sym, pos in self.broker.get_positions().items():
            if pos and pos.quantity > 0:
                protected.add(sym)
        for pend in self.broker.get_pending_orders():
            if pend and pend.symbol:
                protected.add(pend.symbol)
        return protected

    def _resolve_tr_id(self, symbol: str, venue_hint: Optional[Mapping[str, Any]], is_nxt: Optional[bool]) -> str:
        hint_nxt = is_nxt
        if hint_nxt is None and venue_hint is not None:
            if "is_nxt" in venue_hint:
                hint_nxt = venue_hint["is_nxt"]
            elif "is_nxt_eligible" in venue_hint:
                hint_nxt = venue_hint["is_nxt_eligible"]
            elif str(venue_hint.get("tr_id", "")).strip() in ("H0UNCNT0", "H0STCNT0"):
                return str(venue_hint["tr_id"]).strip()
        if hint_nxt is not None:
            self.venue.update_nxt(symbol, bool(hint_nxt))
            return "H0UNCNT0" if hint_nxt else "H0STCNT0"
        return self.venue.ws_tr_id(symbol)

    async def _send_ws_sub(self, symbol: str, tr_id: str, tr_type: str, approval_key: str) -> None:
        if self.is_connected and self._ws is not None:
            await self._ws.send(build_ws_sub_payload(symbol, tr_id, tr_type, approval_key))
            self.telemetry.record_ws_frame(
                frame_type="SUBSCRIBE" if tr_type == "1" else "UNSUBSCRIBE",
                tr_id=tr_id, symbol=symbol, data={"tr_type": tr_type},
            )

    async def _unsubscribe_unlocked(self, symbol: str) -> None:
        tr_id = self._subscriptions.pop(symbol, None)
        self._accumulator.discard(symbol)
        if tr_id and self.is_connected:
            approval_key = await self.token_mgr.get_approval_key()
            await self._send_ws_sub(symbol, tr_id, "2", approval_key)

    async def subscribe(
        self, symbol: str, venue_hint: Optional[Mapping[str, Any]] = None, *, is_nxt: Optional[bool] = None,
    ) -> bool:
        async with self._sub_lock:
            if symbol in self._subscriptions:
                return True
            if len(self._subscriptions) >= MAX_WS_SLOTS:
                protected = self._protected_symbols()
                evict_sym = next((s for s in self._subscriptions if s not in protected), None)
                if evict_sym is None:
                    return False
                await self._unsubscribe_unlocked(evict_sym)
            tr_id = self._resolve_tr_id(symbol, venue_hint, is_nxt)
            self._subscriptions[symbol] = tr_id
            if self.is_connected:
                approval_key = await self.token_mgr.get_approval_key()
                await self._send_ws_sub(symbol, tr_id, "1", approval_key)
            return True

    async def unsubscribe(self, symbol: str) -> None:
        async with self._sub_lock:
            await self._unsubscribe_unlocked(symbol)

    async def start(self) -> None:
        if self._started:
            return
        self._started = True
        self._running = True
        self._accumulator.market_open_time = self.market_open_time
        self._tasks = [
            asyncio.create_task(run_ws_loop(self), name=f"KisWsLoop_{self.profile.account_id}"),
            asyncio.create_task(run_pulse_and_watchdog_loop(self), name=f"KisPulse_{self.profile.account_id}"),
        ]

    async def stop(self) -> None:
        if not self._started and not self._running:
            return
        self._started = False
        self._running = False
        self.connection_state = "DISCONNECTED"
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None
        tasks = list(self._tasks)
        self._tasks.clear()
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self._queue.put(None)

    def request_stop(self) -> None:
        self._running = False

    async def hard_reconnect(self) -> None:
        self.token_mgr.invalidate_approval_key()
        self.connection_state = "DISCONNECTED"
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None

    async def _handle_raw_message(self, raw: str) -> None:
        from v4.adapters.kis.kr_spot.ws_session import handle_ws_raw_message
        await handle_ws_raw_message(self, raw)

    async def stream_events(self, start_date: Optional[date] = None, end_date: Optional[date] = None) -> AsyncIterator[MarketEvent]:
        if not self._started:
            await self.start()
        try:
            while True:
                ev = await self._queue.get()
                if ev is None:
                    break
                yield ev
        finally:
            await self.stop()


KisRealtimeFeed = KisKrSpotFeed
FeedRegistry.register("kis_kr_spot", KisKrSpotFeed)
