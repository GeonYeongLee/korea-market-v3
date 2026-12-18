"""
WebSocket Session, Message Dispatch & Pulse/Watchdog Loop Helpers for `KisRealtimeFeed`.
"""

from __future__ import annotations

import asyncio
import logging
import time as pytime
from datetime import datetime, time
from typing import Any

from core.telemetry import telemetry
from v4.adapters.kis.feed_parser import (
    parse_execution_notice,
    parse_tick_records,
    parse_ws_control_frame,
)
from v4.models import MinutePulseEvent

logger = logging.getLogger("korea_market.v4.adapters.kis.ws_session")

SILENCE_WATCHDOG_SEC = 30.0
AUTH_BACKOFF_INITIAL_SEC = 3.0
AUTH_BACKOFF_MAX_SEC = 30.0


async def handle_ws_raw_message(feed: Any, raw: str) -> None:
    """Dispatches a single raw KIS WebSocket frame (PINGPONG, JSON control, tick, or exec notice)."""
    if "PINGPONG" in raw:
        if feed._ws is not None:
            await feed._ws.send(raw)
        return

    if raw.startswith("{"):
        ctrl = parse_ws_control_frame(raw)
        if ctrl.get("pingpong") and feed._ws is not None:
            await feed._ws.send(raw)
        elif ctrl.get("auth_failed"):
            feed.connection_state = "AUTH_FAILED"
            await asyncio.to_thread(feed.token_mgr.invalidate_approval_key)
            logger.error(
                "WS AUTH_FAILED frame: msg_cd=%s msg1=%s", ctrl.get("msg_cd"), ctrl.get("msg1")
            )
            telemetry.record_ws_frame(
                frame_type="AUTH_FAILED",
                tr_id=str(ctrl.get("tr_id") or "AUTH_FAILED"),
                data={"msg_cd": ctrl.get("msg_cd"), "msg1": ctrl.get("msg1")},
            )
            if feed._ws is not None:
                await feed._ws.close()
        elif ctrl.get("aes_key"):
            feed._aes_iv = ctrl.get("aes_iv")
            feed._aes_key = ctrl.get("aes_key")
        return

    parts = raw.split("|")
    if len(parts) < 4:
        return
    enc_flag, tr_id, cnt_str, data_str = parts[0], parts[1], parts[2], parts[3]

    if tr_id in ("H0STCNT0", "H0UNCNT0"):
        cnt = int(cnt_str) if cnt_str.isdigit() else 1
        wall_now = feed.clock.now()
        for tick in parse_tick_records(tr_id, cnt, data_str, wall_now):
            closed = feed._accumulator.on_tick(tick, wall_dt=wall_now)
            if closed is not None:
                await feed._queue.put(closed)
            await feed._queue.put(tick)
    elif tr_id in ("H0STCNI0", "H0STCNI9"):
        notice = parse_execution_notice(enc_flag, data_str, feed._aes_key, feed._aes_iv)
        if notice:
            telemetry.record_ws_frame(
                frame_type="EXEC_NOTICE",
                tr_id=tr_id,
                symbol=str(notice.get("symbol") or ""),
                data=dict(notice),
            )
            if feed.broker is not None and hasattr(feed.broker, "handle_execution_notice"):
                feed.broker.handle_execution_notice(notice)
                await feed._queue.put(
                    MinutePulseEvent(
                        dt=feed.clock.now(),
                        is_minute_boundary=False,
                        is_session_end=False,
                    )
                )


async def run_ws_loop(feed: Any, websockets_mod: Any) -> None:
    """Maintains the KIS WebSocket connection, subscriptions, and reconnect backoff."""
    auth_backoff = AUTH_BACKOFF_INITIAL_SEC
    while feed._running:
        if feed.connection_state == "AUTH_FAILED":
            logger.warning(
                "WS AUTH_FAILED; backing off %.1fs before reconnecting with refreshed approval key",
                auth_backoff,
            )
            await asyncio.sleep(auth_backoff)
            if not feed._running:
                break
            auth_backoff = min(auth_backoff * 2.0, AUTH_BACKOFF_MAX_SEC)
            feed.connection_state = "DISCONNECTED"
        feed.connection_state = "CONNECTING"
        try:
            approval_key = await asyncio.to_thread(feed.token_mgr.get_approval_key)
            async with websockets_mod.connect(feed.ws_url, ping_interval=30, ping_timeout=10) as ws:
                feed._ws = ws
                feed.connection_state = "CONNECTED"
                feed.last_msg_mono = pytime.monotonic()
                telemetry.record_ws_frame(
                    frame_type="CONNECT",
                    tr_id="WS",
                    data={"ws_url": feed.ws_url, "subscriptions": len(feed._subscriptions)},
                )
                for sym, tr_id in list(feed._subscriptions.items()):
                    await feed._send_ws_sub(sym, tr_id, "1", approval_key)
                if feed.cfg.hts_id:
                    exec_tr = "H0STCNI0" if feed.cfg.env == "real" else "H0STCNI9"
                    await feed._send_ws_sub(feed.cfg.hts_id, exec_tr, "1", approval_key)

                async for raw in ws:
                    if not feed._running:
                        break
                    feed.last_msg_mono = pytime.monotonic()
                    await feed._handle_raw_message(raw)
                    if feed.connection_state == "AUTH_FAILED":
                        break
                    auth_backoff = AUTH_BACKOFF_INITIAL_SEC

                if feed._running and feed.connection_state == "CONNECTED":
                    auth_backoff = AUTH_BACKOFF_INITIAL_SEC
                    feed.connection_state = "DISCONNECTED"
                    telemetry.record_ws_frame(
                        frame_type="DISCONNECT",
                        tr_id="WS",
                        data={"reason": "stream_closed"},
                    )
        except asyncio.CancelledError:
            break
        except Exception as exc:
            err = str(exc).lower()
            if any(k in err for k in ("401", "403", "approval", "auth")):
                feed.connection_state = "AUTH_FAILED"
                await asyncio.to_thread(feed.token_mgr.invalidate_approval_key)
                logger.error("WS auth failed: %s", exc, exc_info=True)
                telemetry.record_ws_frame(
                    frame_type="AUTH_FAILED",
                    tr_id="WS",
                    data={"error": str(exc)},
                )
            else:
                feed.connection_state = "DISCONNECTED"
                logger.warning("WS disconnected (%s); reconnecting in 3s", exc, exc_info=True)
                telemetry.record_ws_frame(
                    frame_type="DISCONNECT",
                    tr_id="WS",
                    data={"reason": str(exc)},
                )
                await asyncio.sleep(3.0)


async def run_pulse_and_watchdog_loop(feed: Any) -> None:
    """Emits minute-boundary/poll/housekeeping pulses, flushes quiet bars, and triggers 30s silence reconnect."""
    last_min_key: datetime | None = None
    last_poll_mono = 0.0
    last_housekeep_mono = 0.0
    while feed._running:
        try:
            now_dt = feed.clock.now()
            cur_min = now_dt.replace(second=0, microsecond=0)

            for closed in feed._accumulator.flush_expired(now_dt):
                await feed._queue.put(closed)

            if last_min_key is None or cur_min > last_min_key:
                last_min_key = cur_min
                end_cutoff = getattr(feed, "session_end_time", None) or feed.market_close_time
                is_end = now_dt.time() >= end_cutoff
                await feed._queue.put(
                    MinutePulseEvent(dt=cur_min, is_minute_boundary=True, is_session_end=is_end)
                )
                if is_end:
                    await feed._queue.put(None)
                    break
            elif feed.poll_interval_sec > 0.0:
                now_mono = pytime.monotonic()
                if (now_mono - last_poll_mono) >= feed.poll_interval_sec:
                    last_poll_mono = now_mono
                    await feed._queue.put(
                        MinutePulseEvent(dt=now_dt, is_minute_boundary=False, is_session_end=False)
                    )
            else:
                housekeep_sec = float(getattr(feed, "housekeeping_interval_sec", 0.0) or 0.0)
                if housekeep_sec > 0.0 and feed.broker is not None:
                    now_mono = pytime.monotonic()
                    if (now_mono - last_housekeep_mono) >= housekeep_sec:
                        try:
                            pending = feed.broker.get_pending_orders()
                        except Exception:
                            logger.debug(
                                "broker.get_pending_orders() failed; treating as no pending orders",
                                exc_info=True,
                            )
                            pending = []
                        if pending:
                            last_housekeep_mono = now_mono
                            await feed._queue.put(
                                MinutePulseEvent(
                                    dt=now_dt, is_minute_boundary=False, is_session_end=False
                                )
                            )

            market_open = getattr(feed, "market_open_time", time(9, 0))
            if (
                feed.is_connected
                and feed.last_msg_mono > 0.0
                and (pytime.monotonic() - feed.last_msg_mono) >= SILENCE_WATCHDOG_SEC
                and market_open <= now_dt.time() <= feed.market_close_time
            ):
                feed.last_msg_mono = pytime.monotonic()
                await feed.hard_reconnect()

            await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.error("Pulse/watchdog error: %s", exc, exc_info=True)
            await asyncio.sleep(0.5)
