"""
IBKR TWS Real-Time CME Futures 1-Minute Feed (`IRealtimeFeedPort`).
Features:
- Automatic CME quarterly front-month resolver (H/M/U/Z, rolls 8 calendar days before 3rd Friday).
- Historical warm-up loader for causal SMA20/ATR5/ATR14/VWAP initialization.
- Completed-bar emission via `reqHistoricalDataAsync(keepUpToDate=True)` aligned to bar-start ET.
- Exponential backoff auto-reconnect and RTH Heartbeat Watchdog (> 90s gap alert).
"""
from __future__ import annotations

import asyncio
import logging
import os
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, AsyncIterator, Callable, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pandas as pd

from v4.models import BarCloseEvent, MarketEvent, MinuteBar
from v4.nq.ports import IFuturesFeedPort

logger = logging.getLogger("korea_market.v4.adapters.ibkr.feed")

_QUARTERLY_CODES = {3: "H", 6: "M", 9: "U", 12: "Z"}
_ET = ZoneInfo("US/Eastern")


def third_friday_of_month(year: int, month: int) -> date:
    first_day = date(year, month, 1)
    # weekday(): Monday=0 .. Friday=4
    offset = (4 - first_day.weekday()) % 7
    first_friday = first_day + timedelta(days=offset)
    return first_friday + timedelta(days=14)


def resolve_cme_front_month(symbol_root: str = "MNQ", as_of: Optional[date] = None, year_digits: int = 1) -> Tuple[str, str]:
    """
    Resolves active CME front-month contract `(local_symbol, YYYYMM)` for `NQ` or `MNQ`.
    Rolls 8 calendar days before the 3rd Friday of March/June/September/December.
    Uses active CME trade date (rolls at 18:00 ET) when `as_of` is omitted.
    `year_digits=1` -> `NQZ6` (CME/IBKR localSymbol), `year_digits=2` -> `NQZ26` (KIS format).
    """
    if as_of is not None:
        ref = as_of
    else:
        now_et = datetime.now(_ET)
        ref = (now_et + timedelta(days=1)).date() if now_et.hour >= 18 else now_et.date()
    year = ref.year
    for y in (year, year + 1):
        for m in (3, 6, 9, 12):
            expiry = third_friday_of_month(y, m)
            roll_date = expiry - timedelta(days=8)
            if ref < roll_date:
                code = _QUARTERLY_CODES[m]
                yr_s = f"{y % 100:02d}" if year_digits == 2 else str(y)[-1]
                return f"{symbol_root}{code}{yr_s}", f"{y}{m:02d}"
    yr_s = f"{(year + 1) % 100:02d}" if year_digits == 2 else str(year + 1)[-1]
    return f"{symbol_root}H{yr_s}", f"{year + 1}03"


def resolve_kis_cme_symbol(symbol_root: str = "MNQ", as_of: Optional[date] = None) -> Tuple[str, str]:
    """Resolves KIS Overseas Futures `OVRS_FUTR_FX_PDNO` symbol (2-digit year e.g. `NQZ26`, env override supported)."""
    sym, ym = resolve_cme_front_month(symbol_root, as_of=as_of, year_digits=2)
    env_override = os.getenv(f"KIS_FUTURES_{symbol_root.upper()}_SYMBOL", "").strip()
    return (env_override or sym), ym


def compute_reconnect_delay(attempt: int, base_sec: float = 2.0, cap_sec: float = 60.0) -> float:
    """Exponential backoff capped at `cap_sec`."""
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
    """Normalizes an IBKR bar (`formatDate=2` UTC/epoch or legacy strings) into ET `MinuteBar`."""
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
                # Under formatDate=2 IBKR emits UTC; treat naive timestamps as UTC.
                dt_utc = dt_raw.tz_localize("UTC") if dt_raw.tzinfo is None else dt_raw.tz_convert("UTC")
    else:
        dt_raw = pd.Timestamp(raw_date)
        dt_utc = dt_raw.tz_localize("UTC") if dt_raw.tzinfo is None else dt_raw.tz_convert("UTC")
    dt_et = dt_utc.tz_convert(_ET)
    return MinuteBar(
        symbol=symbol,
        dt=dt_et.to_pydatetime(),
        open=float(bar.open),
        high=float(bar.high),
        low=float(bar.low),
        close=float(bar.close),
        volume=int(max(0, float(getattr(bar, "volume", 0) or 0))),
        source=source,
    )


class IbkrFuturesFeed(IFuturesFeedPort):
    """Async IBKR TWS 1-minute completed-bar streamer with warm-up & heartbeat watchdog."""

    def __init__(
        self,
        symbol_root: str = "NQ",
        host: str = "127.0.0.1",
        port: int = 7496,
        client_id: int = 11,
        contract_month: Optional[str] = None,
        heartbeat_timeout_sec: float = 90.0,
        on_watchdog_alert: Optional[Callable[[str], None]] = None,
        ib_factory: Optional[Callable[[], Any]] = None,
    ) -> None:
        self.symbol_root = symbol_root
        self.host = host
        self.port = int(port)
        self.client_id = int(client_id)
        self.contract_month = contract_month
        self.heartbeat_timeout_sec = float(heartbeat_timeout_sec)
        self.on_watchdog_alert = on_watchdog_alert
        self._ib_factory = ib_factory

        self._ib: Any = None
        self._contract: Any = None
        self._running: bool = False
        self._subscribed: List[str] = [symbol_root]
        self._queue: asyncio.Queue[MarketEvent] = asyncio.Queue()
        self._last_emitted_bar_dt: Optional[pd.Timestamp] = None
        self._last_bar_wall_ts: float = 0.0
        self._rollover_requested: bool = False
        self._warmup_bars: List[MinuteBar] = []

    def _create_ib(self) -> Any:
        if self._ib_factory is not None:
            return self._ib_factory()
        from ib_async import IB  # lazy import so unit tests run without TWS/ib_async installed
        return IB()

    def _build_contract(self, month_yyyymm: str) -> Any:
        from ib_async import Future
        return Future(symbol=self.symbol_root, lastTradeDateOrContractMonth=month_yyyymm, exchange="CME", currency="USD")

    async def start(self) -> None:
        self._ib = self._create_ib()
        _, month_yyyymm = resolve_cme_front_month(self.symbol_root)
        target_month = self.contract_month or month_yyyymm
        await self._ib.connectAsync(self.host, self.port, clientId=self.client_id, timeout=10.0)
        self._ib.reqMarketDataType(1)
        self._contract = self._build_contract(target_month)
        await self._ib.qualifyContractsAsync(self._contract)
        self._running = True
        self._last_bar_wall_ts = asyncio.get_running_loop().time()
        logger.info("Connected to IBKR TWS %s:%s | Contract=%s", self.host, self.port, getattr(self._contract, "localSymbol", target_month))

    async def fetch_warmup_bars(self, duration_str: str = "35 D", max_chunk_days: int = 2) -> List[MinuteBar]:
        """
        Fetches closed historical 1m bars to warm up SMA20_d, ATR5/14, VWAP, and 5m RSI2/EMA50.
        Automatically paginates backward in `max_chunk_days` chunks when requesting > `max_chunk_days`
        to stay within IBKR TWS single-request Step Size limits for `1 min` (`useRTH=False`) bars.
        """
        if self._ib is None or self._contract is None:
            raise RuntimeError("IbkrFuturesFeed must be started before fetch_warmup_bars()")

        total_days: Optional[int] = None
        ds = duration_str.strip().upper()
        if ds.endswith(" D"):
            try:
                total_days = int(ds[:-2].strip())
            except ValueError:
                total_days = None

        if total_days is None or total_days <= max_chunk_days:
            raw_bars = await self._ib.reqHistoricalDataAsync(
                self._contract,
                endDateTime="",
                durationStr=duration_str,
                barSizeSetting="1 min",
                whatToShow="TRADES",
                useRTH=False,
                formatDate=2,
                keepUpToDate=False,
            )
            bars = [_bar_to_minute_bar(self.symbol_root, b) for b in (raw_bars or [])]
        else:
            collected: dict[pd.Timestamp, MinuteBar] = {}
            end_dt_str = ""
            remaining = total_days
            while remaining > 0:
                chunk_d = min(max_chunk_days, remaining)
                raw_chunk = await self._ib.reqHistoricalDataAsync(
                    self._contract,
                    endDateTime=end_dt_str,
                    durationStr=f"{chunk_d} D",
                    barSizeSetting="1 min",
                    whatToShow="TRADES",
                    useRTH=False,
                    formatDate=2,
                    keepUpToDate=False,
                )
                chunk_bars = [_bar_to_minute_bar(self.symbol_root, b) for b in (raw_chunk or [])]
                if not chunk_bars:
                    break
                for mb in chunk_bars:
                    collected[pd.Timestamp(mb.dt)] = mb
                oldest_utc = min(pd.Timestamp(mb.dt).tz_convert("UTC") for mb in chunk_bars).to_pydatetime()
                new_end_str = (oldest_utc - timedelta(seconds=1)).strftime("%Y%m%d-%H:%M:%S")
                if new_end_str == end_dt_str:
                    break
                end_dt_str = new_end_str
                remaining -= chunk_d
                if remaining > 0:
                    await asyncio.sleep(0.2)
            bars = [collected[k] for k in sorted(collected.keys())]

        if bars:
            last_utc = pd.Timestamp(bars[-1].dt).tz_convert("UTC").to_pydatetime()
            age_sec = (datetime.now(timezone.utc) - last_utc).total_seconds()
            if 0.0 <= age_sec < 60.0:
                bars.pop()
        if bars:
            self._last_emitted_bar_dt = pd.Timestamp(bars[-1].dt)
        self._warmup_bars = bars
        return bars

    async def refresh_contract_if_rolled(self, as_of: Optional[date] = None) -> bool:
        """Rotates IBKR front-month CME contract if the quarterly roll date has crossed and triggers stream restart."""
        if self.contract_month is not None or self._ib is None:
            return False
        _, month_yyyymm = resolve_cme_front_month(self.symbol_root, as_of=as_of)
        cur_ym = str(getattr(self._contract, "lastTradeDateOrContractMonth", "") or "") if self._contract is not None else ""
        if cur_ym[:6] == month_yyyymm:
            return False
        new_contract = self._build_contract(month_yyyymm)
        await self._ib.qualifyContractsAsync(new_contract)
        self._contract = new_contract
        self._rollover_requested = True
        logger.info("IBKR CME contract rolled to %s (%s); stream restart requested", getattr(new_contract, "localSymbol", month_yyyymm), month_yyyymm)
        return True

    def request_stop(self) -> None:
        self._running = False

    def supports_rollover_rewarm(self) -> bool:
        return bool(self._ib is not None and hasattr(self._ib, "reqHistoricalDataAsync"))

    async def stop(self) -> None:
        self._running = False
        if self._ib is not None:
            try:
                self._ib.disconnect()
            except Exception as exc:
                logger.warning("IBKR disconnect warning: %s", exc)

    async def subscribe(self, symbol: str, is_nxt: Optional[bool] = None) -> bool:
        if symbol not in self._subscribed:
            self._subscribed.append(symbol)
        return True

    async def unsubscribe(self, symbol: str) -> None:
        if symbol in self._subscribed:
            self._subscribed.remove(symbol)

    def active_symbols(self) -> List[str]:
        return list(self._subscribed)

    def check_heartbeat(self, now_wall_ts: float, now_et: datetime) -> bool:
        """
        Returns True if feed is healthy. Alerts if > `heartbeat_timeout_sec` elapsed during active RTH.
        Normalizes tz-aware inputs (e.g. KST or UTC) to US/Eastern automatically.
        """
        et_dt = now_et.astimezone(_ET) if now_et.tzinfo is not None else now_et.replace(tzinfo=_ET)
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
        self._queue.put_nowait(BarCloseEvent(symbol=mbar.symbol, dt=mbar.dt, bar=mbar))
        return True

    def _on_ib_bar_update(self, bars: Any, has_new_bar: bool) -> None:
        """Emits the newly CLOSED 1m bar (`bars[-2]`) when `has_new_bar=True`."""
        if not bars:
            return
        self._last_bar_wall_ts = asyncio.get_running_loop().time()
        if not has_new_bar or len(bars) < 2:
            return
        self._emit_closed_bar(bars[-2], source="IBKR_TWS")

    def _backfill_stream_bars(self, stream_bars: Any) -> int:
        """Enqueues closed 1m bars missed during reconnect gaps tagged `source='IBKR_BACKFILL'`."""
        if not stream_bars or len(stream_bars) < 2:
            return 0
        emitted = 0
        for raw_bar in list(stream_bars)[:-1]:
            if self._emit_closed_bar(raw_bar, source="IBKR_BACKFILL"):
                emitted += 1
        return emitted

    async def stream_events(
        self, start_date: Optional[date] = None, end_date: Optional[date] = None
    ) -> AsyncIterator[MarketEvent]:
        if self._ib is None or self._contract is None:
            await self.start()

        attempt = 0
        while self._running:
            stream_bars = None
            try:
                stream_bars = await self._ib.reqHistoricalDataAsync(
                    self._contract,
                    endDateTime="",
                    durationStr="1800 S",
                    barSizeSetting="1 min",
                    whatToShow="TRADES",
                    useRTH=False,
                    formatDate=2,
                    keepUpToDate=True,
                )
                backfilled = self._backfill_stream_bars(stream_bars)
                if backfilled > 0:
                    logger.info("IBKR reconnect backfilled %d missed 1m closed bar(s)", backfilled)
                stream_bars.updateEvent += self._on_ib_bar_update
                attempt = 0
                last_hb_ts = asyncio.get_running_loop().time()
                self._last_bar_wall_ts = last_hb_ts
                try:
                    while self._running:
                        if self._rollover_requested:
                            self._rollover_requested = False
                            logger.info("Restarting IBKR 1m stream for newly rolled contract...")
                            break
                        try:
                            ev = await asyncio.wait_for(self._queue.get(), timeout=2.0)
                            yield ev
                        except asyncio.TimeoutError:
                            if not self._running:
                                break
                            if self._rollover_requested:
                                self._rollover_requested = False
                                break
                            loop = asyncio.get_running_loop()
                            now_wall = loop.time()
                            if (now_wall - last_hb_ts) >= 15.0:
                                last_hb_ts = now_wall
                                hb_ok = self.check_heartbeat(now_wall, datetime.now(_ET))
                                if not hb_ok:
                                    raise ConnectionError("IBKR RTH bar stall detected by watchdog; restarting stream")
                                if not self._ib.isConnected():
                                    raise ConnectionError("IBKR TWS socket disconnected")
                finally:
                    try:
                        stream_bars.updateEvent -= self._on_ib_bar_update
                    except Exception:
                        pass
                    if self._ib is not None:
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
                        await self._ib.qualifyContractsAsync(self._contract)
                except Exception as rec_exc:
                    logger.error("IBKR reconnect attempt failed: %s", rec_exc)
