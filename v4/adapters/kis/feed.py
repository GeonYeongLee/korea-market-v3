"""
KIS Live WebSocket Realtime Feed Adapter for Korea Market v4.
Implements `IRealtimeFeedPort` with strict `H0UNCNT0` (NXT) / `H0STCNT0` (non-NXT) routing,
40-slot shared cap with position + pending-order eviction protection, `cnt > 1` frame parsing,
30s silence watchdog, `PINGPONG`/`AUTH_FAILED` handling, and `M+1:00.1` quiet bar rollover.
"""

from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict
from collections.abc import AsyncIterator
from datetime import date, time
from typing import Any

import websockets

from config.settings import Settings, settings
from core.auth import TokenManager
from core.krx_symbols import DEFAULT_NXT_SYMBOLS_PATH
from core.telemetry import telemetry
from v4.adapters.kis.bar_accumulator import BarAccumulator
from v4.adapters.kis.clock import KisLiveClock
from v4.adapters.kis.feed_parser import build_ws_sub_payload
from v4.adapters.kis.venue import KisVenueResolver
from v4.adapters.kis.ws_session import (
    handle_ws_raw_message,
    run_pulse_and_watchdog_loop,
    run_ws_loop,
)
from v4.interfaces import IBrokerPort, IClock, IRealtimeFeedPort
from v4.models import MarketEvent

logger = logging.getLogger("korea_market.v4.adapters.kis.feed")

MAX_WS_SLOTS = 40


class KisRealtimeFeed(IRealtimeFeedPort):
    """Unified async KIS WebSocket + wall-clock pulse feed implementing `IRealtimeFeedPort`."""

    def __init__(
        self,
        cfg: Settings | None = None,
        token_mgr: TokenManager | None = None,
        broker: IBrokerPort | None = None,
        clock: IClock | None = None,
        nxt_symbols: set[str] | None = None,
        nxt_file: str | None = DEFAULT_NXT_SYMBOLS_PATH,
        market_open_time: time = time(9, 0),
        market_close_time: time = time(15, 30),
        session_end_time: time | None = None,
        poll_interval_sec: float = 0.0,
        housekeeping_interval_sec: float = 1.0,
        venue: KisVenueResolver | None = None,
    ) -> None:
        self.cfg = cfg or settings
        self.token_mgr = token_mgr or TokenManager(self.cfg)
        self.broker = broker
        self.clock = clock or KisLiveClock()
        self.venue = KisVenueResolver.from_config(venue, nxt_symbols, nxt_file)
        self.market_open_time = market_open_time
        self.market_close_time = market_close_time
        self.session_end_time = session_end_time
        self.poll_interval_sec = float(poll_interval_sec)
        self.housekeeping_interval_sec = float(housekeeping_interval_sec)

        self._subscriptions: OrderedDict[str, str] = OrderedDict()  # symbol -> H0UNCNT0 | H0STCNT0
        self._sub_lock = asyncio.Lock()
        self._accumulator = BarAccumulator(market_open_time=market_open_time)
        self._queue: asyncio.Queue[MarketEvent | None] = asyncio.Queue()
        self._ws: Any = None
        self._running = False
        self._tasks: list[asyncio.Task[Any]] = []
        self._aes_key: str | None = None
        self._aes_iv: str | None = None
        self.connection_state: str = "DISCONNECTED"
        self.last_msg_mono: float = 0.0

    @property
    def ws_url(self) -> str:
        return f"{self.cfg.endpoints.ws_url}/tryitout/H0UNCNT0"

    @property
    def is_connected(self) -> bool:
        if self._ws is None:
            return False
        if hasattr(self._ws, "open"):
            return bool(self._ws.open)
        if hasattr(self._ws, "state"):
            return self._ws.state == 1 or getattr(self._ws.state, "name", "") == "OPEN"
        return True

    def active_symbols(self) -> list[str]:
        return list(self._subscriptions.keys())

    def _protected_symbols(self) -> set[str]:
        protected: set[str] = set()
        if self.broker is None:
            return protected
        for sym, pos in self.broker.get_positions().items():
            if pos and pos.quantity > 0:
                protected.add(sym)
        for pend in self.broker.get_pending_orders():
            if pend and pend.symbol:
                protected.add(pend.symbol)
        return protected

    def _resolve_tr_id(self, symbol: str, is_nxt: bool | None) -> str:
        if is_nxt is not None:
            return "H0UNCNT0" if is_nxt else "H0STCNT0"
        return self.venue.ws_tr_id(symbol)

    async def _send_ws_sub(self, symbol: str, tr_id: str, tr_type: str, approval_key: str) -> None:
        if self.is_connected and self._ws is not None:
            await self._ws.send(build_ws_sub_payload(symbol, tr_id, tr_type, approval_key))
            telemetry.record_ws_frame(
                frame_type="SUBSCRIBE" if tr_type == "1" else "UNSUBSCRIBE",
                tr_id=tr_id,
                symbol=symbol,
                data={"tr_type": tr_type},
            )

    async def _unsubscribe_unlocked(self, symbol: str) -> None:
        tr_id = self._subscriptions.pop(symbol, None)
        self._accumulator.discard(symbol)
        if tr_id and self.is_connected:
            approval_key = await asyncio.to_thread(self.token_mgr.get_approval_key)
            await self._send_ws_sub(symbol, tr_id, "2", approval_key)

    async def subscribe(self, symbol: str, is_nxt: bool | None = None) -> bool:
        """Idempotently subscribes `symbol` (`H0UNCNT0` for NXT, `H0STCNT0` for non-NXT) within 40-slot cap."""
        async with self._sub_lock:
            if symbol in self._subscriptions:
                return True

            if len(self._subscriptions) >= MAX_WS_SLOTS:
                protected = self._protected_symbols()
                evict_sym = next((s for s in self._subscriptions if s not in protected), None)
                if evict_sym is None:
                    logger.warning(
                        "WS 40-slot cap reached and all symbols are protected; rejecting %s", symbol
                    )
                    return False
                await self._unsubscribe_unlocked(evict_sym)
                logger.info(
                    "Evicted unprotected WS symbol %s to make room for %s", evict_sym, symbol
                )

            tr_id = self._resolve_tr_id(symbol, is_nxt)
            self._subscriptions[symbol] = tr_id
            if self.is_connected:
                approval_key = await asyncio.to_thread(self.token_mgr.get_approval_key)
                await self._send_ws_sub(symbol, tr_id, "1", approval_key)
            return True

    async def unsubscribe(self, symbol: str) -> None:
        async with self._sub_lock:
            await self._unsubscribe_unlocked(symbol)

    async def start(self) -> None:
        if self._running:
            return
        self._accumulator.market_open_time = self.market_open_time
        self._running = True
        self._tasks = [
            asyncio.create_task(self._ws_loop(), name="KisWsLoop"),
            asyncio.create_task(self._pulse_and_watchdog_loop(), name="KisPulseWatchdog"),
        ]

    async def _close_ws(self) -> None:
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                logger.debug("Failed to close KIS WebSocket during shutdown", exc_info=True)
            self._ws = None

    async def stop(self) -> None:
        was_connected = self.is_connected or self.connection_state == "CONNECTED"
        self._running = False
        self.connection_state = "DISCONNECTED"
        await self._close_ws()
        if was_connected:
            telemetry.record_ws_frame(frame_type="DISCONNECT", tr_id="WS", data={"reason": "stop"})
        tasks = list(self._tasks)
        self._tasks.clear()
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self._queue.put(None)

    async def hard_reconnect(self) -> None:
        logger.warning("Initiating hard WS reconnect (silence watchdog / auth reset)...")
        telemetry.record_ws_frame(
            frame_type="DISCONNECT", tr_id="WS", data={"reason": "hard_reconnect"}
        )
        await asyncio.to_thread(self.token_mgr.invalidate_approval_key)
        self.connection_state = "DISCONNECTED"
        await self._close_ws()

    async def _ws_loop(self) -> None:
        await run_ws_loop(self, websockets)

    async def _handle_raw_message(self, raw: str) -> None:
        await handle_ws_raw_message(self, raw)

    async def _pulse_and_watchdog_loop(self) -> None:
        await run_pulse_and_watchdog_loop(self)

    async def stream_events(
        self, start_date: date | None = None, end_date: date | None = None
    ) -> AsyncIterator[MarketEvent]:
        await self.start()
        while self._running or not self._queue.empty():
            ev = await self._queue.get()
            if ev is None:
                break
            yield ev
