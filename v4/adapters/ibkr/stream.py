"""IBKR historical streaming loop (extracted from IbkrFuturesFeed)."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from datetime import date, datetime
from typing import Any

from v4.adapters.ibkr.feed import compute_reconnect_delay
from v4.core.models import MarketEvent

logger = logging.getLogger("korea_market.v4.adapters.ibkr.stream")


async def stream_events_for_feed(
    feed: Any,
    start_date: date | None = None,
    end_date: date | None = None,
) -> AsyncIterator[MarketEvent]:
    if feed._ib is None or feed._contract is None:
        await feed.start()
    attempt = 0
    while feed._running:
        stream_bars = None
        try:
            stream_bars = await feed._ib.reqHistoricalDataAsync(
                feed._contract, endDateTime="", durationStr="1800 S",
                barSizeSetting="1 min", whatToShow="TRADES", useRTH=False, formatDate=2, keepUpToDate=True,
            )
            backfilled = feed._backfill_stream_bars(stream_bars)
            if backfilled > 0:
                logger.info("IBKR reconnect backfilled %d missed 1m closed bar(s)", backfilled)
            stream_bars.updateEvent += feed._on_ib_bar_update
            attempt = 0
            last_hb_ts = asyncio.get_running_loop().time()
            feed._last_bar_wall_ts = last_hb_ts
            try:
                while feed._running:
                    if feed._rollover_requested:
                        feed._rollover_requested = False
                        logger.info("Restarting IBKR 1m stream for newly rolled contract...")
                        break
                    try:
                        ev = await asyncio.wait_for(feed._queue.get(), timeout=2.0)
                        yield ev
                    except TimeoutError:
                        if not feed._running:
                            break
                        if feed._rollover_requested:
                            feed._rollover_requested = False
                            break
                        loop = asyncio.get_running_loop()
                        now_wall = loop.time()
                        if (now_wall - last_hb_ts) >= 15.0:
                            last_hb_ts = now_wall
                            from v4.adapters.ibkr.feed import _et_zone

                            if not feed.check_heartbeat(now_wall, datetime.now(_et_zone())):
                                raise ConnectionError("IBKR RTH bar stall detected by watchdog; restarting stream")
                            if not feed._ib.isConnected():
                                raise ConnectionError("IBKR TWS socket disconnected")
            finally:
                try:
                    stream_bars.updateEvent -= feed._on_ib_bar_update
                except Exception:
                    pass
                if feed._ib is not None:
                    try:
                        feed._ib.cancelHistoricalData(stream_bars)
                    except Exception:
                        pass
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not feed._running:
                break
            delay = compute_reconnect_delay(attempt)
            attempt += 1
            logger.warning("IBKR stream error (%s); reconnecting in %.1fs...", exc, delay)
            await asyncio.sleep(delay)
            try:
                if not feed._ib.isConnected():
                    await feed._ib.connectAsync(feed.host, feed.port, clientId=feed.client_id, timeout=10.0)
                    await feed._ib.qualifyContractsAsync(feed._contract)
            except Exception as rec_exc:
                logger.error("IBKR reconnect attempt failed: %s", rec_exc)
