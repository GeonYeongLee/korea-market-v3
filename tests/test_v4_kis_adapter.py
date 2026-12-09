"""
Unit & Resilience Tests for Korea Market v4 KIS Non-Broker Adapters & Live CLI (Zero Network Calls).
Covers:
  - `KisRealtimeFeed`: H0UNCNT0/H0STCNT0 routing, 40-slot eviction protection, multi-record & premarket isolation,
    H0STCNI0 immediate wake-up pulse, and P0-1 `AUTH_FAILED` WS reconnect recovery.
  - `KisVenueResolver` & `KisConditionSearchAdapter`: UN/J isolation, poll exception safety, J-first no-double-fallback.
  - `KisMarketDataAdapter`: 10:00 late-open schedules, weekday staleness fail-safe, and P2-11 missing-feature fallback.
  - `KISRestClient`: EGW00201 / Korean rate-limit retry vs business-500 no-retry, and psearch HTTP 500 tolerance.
  - `v4/live_cli.py`: `--yes` safety gate.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
from collections.abc import AsyncIterator
from datetime import date, datetime, time
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
import requests

from config.settings import Settings
from core.rate_limiter import RateLimiter
from core.rest_client import KISRestClient
from tests.fakes_v4 import FakeClock
from v4.adapters.kis.condition_search import KisConditionSearchAdapter
from v4.adapters.kis.feed import MAX_WS_SLOTS, KisRealtimeFeed
from v4.adapters.kis.market_data import KisMarketDataAdapter
from v4.adapters.kis.venue import KisVenueResolver
from v4.adapters.kis.ws_session import AUTH_BACKOFF_INITIAL_SEC, handle_ws_raw_message, run_ws_loop
from v4.models import MinutePulseEvent, Position, SessionSchedule, TickEvent


def _make_tick_record(
    sym: str, hhmmss: str, price: str, open_p: str = "10000", low_p: str = "9900"
) -> str:
    fields = ["0"] * 46
    fields[0], fields[1], fields[2], fields[6], fields[7], fields[9] = (
        sym,
        hhmmss,
        price,
        price,
        open_p,
        low_p,
    )
    fields[10], fields[11], fields[12], fields[13], fields[14] = (
        price,
        price,
        "100",
        "5000",
        "50000000",
    )
    return "^".join(fields)


def _mock_http_resp(status_code: int, payload: Any = None, text: str = "") -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code, resp.text = status_code, text
    if isinstance(payload, Exception):
        resp.json.side_effect = payload
    else:
        resp.json.return_value = payload
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.exceptions.HTTPError(
            f"HTTP {status_code}", response=resp
        )
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_feed_routing_and_40_slot_protection() -> None:
    cfg = Settings(env="real")
    broker = MagicMock()
    broker.get_positions.return_value = {
        "000001": Position(symbol="000001", quantity=10, avg_price=10000.0, current_price=10000.0)
    }
    pend = MagicMock()
    pend.symbol = "000002"
    broker.get_pending_orders.return_value = [pend]

    feed = KisRealtimeFeed(cfg=cfg, broker=broker, nxt_symbols={"005930"})
    assert feed.poll_interval_sec == 0.0
    assert feed.housekeeping_interval_sec == 1.0

    async def _run() -> None:
        assert await feed.subscribe("005930") is True
        assert feed._subscriptions["005930"] == "H0UNCNT0"
        assert await feed.subscribe("999990") is True
        assert feed._subscriptions["999990"] == "H0STCNT0"

        await feed.subscribe("000001")
        await feed.subscribe("000002")
        for i in range(10, 46):
            await feed.subscribe(f"1000{i:02d}")
        assert len(feed._subscriptions) == MAX_WS_SLOTS

        assert await feed.subscribe("200001") is True
        assert "000001" in feed._subscriptions and "000002" in feed._subscriptions
        assert len(feed._subscriptions) == MAX_WS_SLOTS

        broker.get_positions.return_value = {
            s: Position(symbol=s, quantity=1, avg_price=1000.0, current_price=1000.0)
            for s in feed._subscriptions
        }
        assert await feed.subscribe("300001") is False

    asyncio.run(_run())


def test_feed_multi_record_premarket_isolation_and_h0stcni0_wakeup() -> None:
    broker = MagicMock()
    clock = FakeClock(datetime(2026, 11, 30, 9, 5, 12))
    feed = KisRealtimeFeed(
        cfg=Settings(env="real"), broker=broker, clock=clock, nxt_symbols={"005930"}
    )
    r1 = _make_tick_record("005930", "090105", "50100", open_p="49000", low_p="48500")
    r2 = _make_tick_record("005930", "090106", "50200", open_p="49000", low_p="48500")
    raw_un = f"0|H0UNCNT0|2|{r1}^{r2}"
    raw_krx = f"0|H0STCNT0|1|{_make_tick_record('999990', '090107', '20500', open_p='20000', low_p='19900')}"

    fields = ["0"] * 15
    fields[1], fields[2], fields[4], fields[7], fields[9], fields[10], fields[13] = (
        "12345678",
        "ORD_WS1",
        "02",
        "005930",
        "5",
        "50000",
        "2",
    )
    raw_exec = f"0|H0STCNI0|1|{'^'.join(fields)}"

    async def _run() -> list:
        await feed._handle_raw_message(raw_un)
        await feed._handle_raw_message(raw_krx)
        await feed._handle_raw_message(raw_exec)
        events = []
        while not feed._queue.empty():
            events.append(feed._queue.get_nowait())
        return events

    events = asyncio.run(_run())
    ticks = [e for e in events if isinstance(e, TickEvent)]
    assert len(ticks) == 3
    assert ticks[0].price == 50100.0 and ticks[1].price == 50200.0
    assert ticks[0].day_open == 0.0 and ticks[0].krx_day_open == 0.0 and ticks[0].krx_day_low == 0.0
    assert ticks[0].raw_day_open == 49000.0 and ticks[0].raw_day_low == 48500.0
    assert ticks[2].day_open == 20000.0 and ticks[2].krx_day_low == 19900.0

    broker.handle_execution_notice.assert_called_once()
    notice_arg = broker.handle_execution_notice.call_args[0][0]
    assert (
        notice_arg["order_no"] == "ORD_WS1"
        and notice_arg["symbol"] == "005930"
        and notice_arg["qty"] == 5
    )
    pulses = [e for e in events if isinstance(e, MinutePulseEvent)]
    assert len(pulses) == 1
    assert pulses[0].is_minute_boundary is False and pulses[0].is_session_end is False
    assert pulses[0].dt == datetime(2026, 11, 30, 9, 5, 12)


def test_ws_loop_recovers_from_auth_failed_and_reconnects() -> None:
    """P0-1: run_ws_loop backs off on AUTH_FAILED, resets to DISCONNECTED, and reconnects with refreshed key."""
    auth_fail = json.dumps(
        {
            "header": {"tr_id": "H0STCNT0"},
            "body": {"msg_cd": "OPSP0011", "msg1": "invalid approval"},
        }
    )
    ok_frame = json.dumps(
        {"header": {"tr_id": "H0STCNT0"}, "body": {"msg_cd": "OPSP0000", "msg1": "OK"}}
    )
    seen_subs, sleeps, states = [], [], []

    class _FakeWS:
        def __init__(self, frames: list[str], stop_after: bool = False) -> None:
            self._frames, self._stop_after, self.closed = frames, stop_after, False

        async def __aenter__(self) -> _FakeWS:
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def send(self, msg: str) -> None:
            return None

        async def close(self) -> None:
            self.closed = True

        def __aiter__(self) -> AsyncIterator[str]:
            return self._gen()

        async def _gen(self) -> AsyncIterator[str]:
            for frame in self._frames:
                yield frame
            if self._stop_after:
                feed._running = False

    ws_list = [_FakeWS([auth_fail]), _FakeWS([ok_frame], stop_after=True)]
    ws_mod = SimpleNamespace(connect=MagicMock(side_effect=ws_list))
    token_mgr = SimpleNamespace(
        get_approval_key=MagicMock(side_effect=["stale_key", "fresh_key"]),
        invalidate_approval_key=MagicMock(),
    )

    async def _send_ws_sub(sym: str, tr_id: str, tr_type: str, key: str) -> None:
        seen_subs.append((sym, tr_id, tr_type, key))

    async def _fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    feed = SimpleNamespace(
        _running=True,
        connection_state="DISCONNECTED",
        ws_url="ws://unit-test",
        _ws=None,
        _subscriptions={"005930": "H0STCNT0"},
        cfg=Settings(env="real", hts_id=""),
        token_mgr=token_mgr,
        last_msg_mono=0.0,
        _send_ws_sub=_send_ws_sub,
    )

    async def _handle_raw(raw: str) -> None:
        await handle_ws_raw_message(feed, raw)
        states.append(feed.connection_state)

    feed._handle_raw_message = _handle_raw
    with patch("v4.adapters.kis.ws_session.asyncio.sleep", side_effect=_fake_sleep):
        asyncio.run(run_ws_loop(feed, ws_mod))

    assert ws_mod.connect.call_count == 2 and ws_list[0].closed is True
    assert (
        token_mgr.invalidate_approval_key.call_count == 1
        and token_mgr.get_approval_key.call_count == 2
    )
    assert sleeps == [AUTH_BACKOFF_INITIAL_SEC] and states == ["AUTH_FAILED", "CONNECTED"]
    assert seen_subs == [
        ("005930", "H0STCNT0", "1", "stale_key"),
        ("005930", "H0STCNT0", "1", "fresh_key"),
    ]


def test_venue_condition_search_un_j_isolation_and_no_double_fallback(caplog) -> None:
    venue = KisVenueResolver({"005930"})
    assert venue.ws_tr_id("005930") == "H0UNCNT0" and venue.ws_tr_id("999990") == "H0STCNT0"
    assert venue.order_exchange("005930") == "SOR" and venue.order_exchange("999990") == "KRX"
    assert venue.minute_bar_divs("005930") == ("UN", "J")
    assert venue.minute_bar_divs("999990") == ("J", "UN")
    assert KisVenueResolver(None).is_nxt_or_none("005930") is None

    client = MagicMock()
    client.cfg = Settings(env="real")
    client.get_condition_search_result.return_value = [
        {
            "code": "005930",
            "name": "삼성전자",
            "open": "50000",
            "low": "49800",
            "price": "51000",
            "trade_amt": "1500000",
        },
        {
            "code": "Q53008",
            "name": "삼성ETN",
            "open": "10000",
            "low": "9900",
            "price": "10100",
            "trade_amt": "50000",
        },
        {
            "code": "0123A0",
            "name": "알파코드",
            "open": "10000",
            "low": "9900",
            "price": "10100",
            "trade_amt": "50000",
        },
    ]

    def _price_side_effect(sym: str, market_div: str) -> dict:
        if market_div == "UN":
            return {
                "stck_oprc": "48000",
                "stck_lwpr": "47500",
                "stck_hgpr": "51500",
                "stck_prpr": "51000",
                "acml_tr_pbmn": "3000000000",
                "acml_vol": "60000",
            }
        return {
            "stck_oprc": "50000",
            "stck_lwpr": "49800",
            "stck_hgpr": "51500",
            "stck_prpr": "51000",
            "acml_tr_pbmn": "2000000000",
            "acml_vol": "40000",
            "stck_prdy_clpr": "49500",
        }

    client.get_current_price.side_effect = _price_side_effect
    adapter = KisConditionSearchAdapter(
        client=client, venue=venue, rate_limiter=RateLimiter(rate=1000.0, capacity=100.0)
    )
    now_dt = datetime(2026, 11, 30, 9, 5, 0)

    async def _run() -> None:
        with caplog.at_level(logging.INFO, logger="korea_market.v4.adapters.kis.condition_search"):
            cands = await adapter.poll_candidates(now_dt)
            cands_repeat = await adapter.poll_candidates(now_dt.replace(second=15))
        assert len(cands) == 1 and len(cands_repeat) == 1
        assert cands[0].krx_cum_turnover == 1_500_000_000.0
        drop_logs = [
            r.message for r in caplog.records if "filtered non-6digit symbols" in r.message
        ]
        assert len(drop_logs) == 1
        assert "raw_count=3" in drop_logs[0] and "kept=1" in drop_logs[0]
        assert "Q53008" in drop_logs[0] and "0123A0" in drop_logs[0]

        snap = await adapter.get_intraday_snapshot("005930", now_dt)
        assert snap is not None and snap.cum_turnover == 3_000_000_000.0
        assert snap.day_open == 50000.0 and snap.day_low == 49800.0

        client.get_current_price.side_effect = lambda sym, m: (
            (_ for _ in ()).throw(RuntimeError("UN failed"))
            if m == "UN"
            else _price_side_effect(sym, "J")
        )
        snap_fb = await adapter.get_intraday_snapshot("005930", now_dt)
        assert (
            snap_fb is not None
            and snap_fb.cum_turnover == 2_000_000_000.0
            and snap_fb.day_open == 50000.0
        )

        client.get_condition_search_result.side_effect = requests.exceptions.HTTPError(
            "500 Server Error"
        )
        assert await adapter.poll_candidates(now_dt, seq="1") == []

    asyncio.run(_run())

    # Real KISRestClient bound method receives allow_fallback=False:
    # NXT symbol queries ["UN", "J"] (2 calls, never 4); non-NXT symbol queries ["J", "UN"] (2 calls, never 4).
    real_client = KISRestClient(
        cfg=Settings(env="real"), limiter=RateLimiter(rate=1000.0, capacity=100.0)
    )
    seen_divs: list[str] = []

    def _fake_send(method, url, headers=None, params=None, json=None, timeout=10):
        seen_divs.append(params["FID_COND_MRKT_DIV_CODE"])
        return _mock_http_resp(200, {"rt_cd": "0", "output2": []})

    with (
        patch.object(real_client.token_mgr, "get_access_token", return_value="tok"),
        patch.object(real_client, "_send_request", side_effect=_fake_send),
    ):
        adapter_real = KisConditionSearchAdapter(client=real_client, venue=venue)
        assert (
            asyncio.run(
                adapter_real.get_recent_minute_bars("005930", datetime(2026, 11, 30, 9, 10, 0))
            )
            == []
        )
        assert seen_divs == ["UN", "J"]
        seen_divs.clear()
        assert (
            asyncio.run(
                adapter_real.get_recent_minute_bars("999990", datetime(2026, 11, 30, 9, 10, 0))
            )
            == []
        )
        assert seen_divs == ["J", "UN"]


def test_condition_search_premarket_only_un_falls_back_to_j() -> None:
    """P2-2: NXT symbol whose UN minute bars are premarket-only (< 09:00) falls back to J regular bars."""
    venue = KisVenueResolver({"005930"})
    client = MagicMock()
    client.cfg = Settings(env="real")
    seen_divs: list[str] = []

    def _bars_side_effect(sym: str, to_hour: str, m_div: str) -> list:
        seen_divs.append(m_div)
        if m_div == "UN":
            return [
                {
                    "stck_cntg_hour": "083000",
                    "stck_oprc": "10000",
                    "stck_hgpr": "10100",
                    "stck_lwpr": "9950",
                    "stck_prpr": "10050",
                    "cntg_vol": "500",
                    "acml_tr_pbmn": "5000000",
                }
            ]
        return [
            {
                "stck_cntg_hour": "090100",
                "stck_oprc": "10200",
                "stck_hgpr": "10400",
                "stck_lwpr": "10150",
                "stck_prpr": "10350",
                "cntg_vol": "1000",
                "acml_tr_pbmn": "10350000",
            }
        ]

    client.get_today_minute_bars.side_effect = _bars_side_effect
    adapter = KisConditionSearchAdapter(
        client=client, venue=venue, rate_limiter=RateLimiter(rate=1000.0, capacity=100.0)
    )
    bars = asyncio.run(adapter.get_recent_minute_bars("005930", datetime(2026, 11, 30, 9, 1, 30)))

    assert seen_divs == ["UN", "J"]
    assert len(bars) == 1
    assert bars[0].dt == datetime(2026, 11, 30, 9, 1, 0)
    assert bars[0].open == 10200.0 and bars[0].close == 10350.0


def test_market_data_session_schedule_staleness_and_missing_features(tmp_path, caplog) -> None:
    daily_file = tmp_path / "daily_bars_2y.parquet"
    stale_dates = [
        "2026-11-19",
        "2026-11-20",
        "2026-11-23",
        "2026-11-24",
        "2026-11-25",
        "2026-11-26",
    ]
    df_stale = pd.DataFrame(
        [
            {
                "date": d_str,
                "symbol": "005930",
                "open": 50000.0 + i * 200.0,
                "high": 51000.0 + i * 200.0,
                "low": 49500.0 + i * 200.0,
                "close": 50500.0 + i * 200.0,
                "prev_close": 50000.0 + max(0, i - 1) * 200.0,
                "volume": 100000 + i * 5000,
                "turnover": 5e9 + i * 1e8,
                "adto20": 5e9 + i * 1e8,
            }
            for i, d_str in enumerate(stale_dates)
        ]
    )
    df_stale.to_parquet(daily_file, index=False)

    with patch("v4.adapters.kis.market_data.refresh_nxt_symbols", return_value={"005930"}):
        adapter = KisMarketDataAdapter(daily_file=str(daily_file))

    async def _run_stale():
        return (
            await adapter.get_session_schedule(date(2026, 11, 30)),
            await adapter.get_session_schedule(date(2026, 1, 2)),
            await adapter.get_session_schedule(date(2026, 11, 19)),
            await adapter.get_prev_closes(date(2026, 11, 30)),
            await adapter.get_symbol_features(date(2026, 11, 30)),
        )

    with caplog.at_level(logging.WARNING, logger="korea_market.v4.adapters.kis.market_data"):
        reg_sched, late_sched, csat_sched, prev_closes, feats = asyncio.run(_run_stale())

    assert reg_sched == SessionSchedule(date(2026, 11, 30), time(9, 0), time(15, 30))
    assert late_sched == SessionSchedule(date(2026, 1, 2), time(10, 0), time(15, 30))
    assert csat_sched == SessionSchedule(date(2026, 11, 19), time(10, 0), time(15, 30))
    assert adapter._check_parquet_staleness(date(2026, 11, 30)) is True
    # Live prev_close always comes from KIS inquire-price('J') stck_sdpr, never daily_bars_2y.parquet
    assert prev_closes == {} and all(f.prev_close == 0.0 for f in feats.values())
    assert (
        "005930" in feats
        and feats["005930"].prior_atr20_pct > 0.0
        and feats["005930"].prior_adto20 > 0.0
    )
    assert any("STALE daily_bars_2y.parquet detected" in rec.message for rec in caplog.records)

    df_fresh = pd.concat(
        [
            df_stale,
            pd.DataFrame(
                [
                    {
                        "date": "2026-11-27",
                        "symbol": "005930",
                        "open": 51500.0,
                        "high": 53000.0,
                        "low": 51000.0,
                        "close": 52500.0,
                        "prev_close": 51500.0,
                        "volume": 130000,
                        "turnover": 6.5e9,
                        "adto20": 6.0e9,
                    }
                ]
            ),
        ],
        ignore_index=True,
    )
    df_fresh.to_parquet(daily_file, index=False)
    with patch("v4.adapters.kis.market_data.refresh_nxt_symbols", return_value={"005930"}):
        fresh = KisMarketDataAdapter(daily_file=str(daily_file))

    assert asyncio.run(fresh.get_prev_closes(date(2026, 11, 30))) == {}
    assert fresh._check_parquet_staleness(date(2026, 11, 30)) is False
    fresh_feats = asyncio.run(fresh.get_symbol_features(date(2026, 11, 30)))
    assert "005930" in fresh_feats
    assert fresh_feats["005930"].prior_atr20_pct > 0.0
    assert fresh_feats["005930"].prior_adto20 == pytest.approx(6.0e9)
    assert fresh_feats["005930"].prev_close == 0.0
    assert fresh_feats["005930"].is_nxt_eligible is True

    # P2-11: missing dynamic features returns empty dict cleanly without crashing
    with patch.object(fresh.feature_provider, "get_day_stock_features", return_value={}):
        miss_feats = asyncio.run(fresh.get_symbol_features(date(2026, 11, 30)))
    assert miss_feats == {}


def test_rest_client_egw00201_retry_and_psearch_http500_tolerance(caplog) -> None:
    client = KISRestClient(
        cfg=Settings(env="real"), limiter=RateLimiter(rate=1000.0, capacity=100.0)
    )

    r_egw = _mock_http_resp(
        500, {"rt_cd": "1", "msg_cd": "EGW00201", "msg1": "초당 거래건수를 초과하였습니다."}
    )
    r_kor = _mock_http_resp(
        200, {"rt_cd": "1", "msg_cd": "", "msg1": "초당 거래건수를 초과했습니다"}
    )
    r_ok = _mock_http_resp(200, {"rt_cd": "0", "output": {"stck_prpr": "50000"}})
    with (
        patch.object(client.session, "get", side_effect=[r_egw, r_kor, r_ok]) as m_get,
        patch("core.rest_client.time.sleep") as m_sleep,
    ):
        assert client._send_request("GET", f"{client.base_url}/test") is r_ok
        assert m_get.call_count == 3 and m_sleep.call_count == 2

    r_biz = _mock_http_resp(500, {"rt_cd": "1", "msg_cd": "APBK0656", "msg1": "주문가능금액 부족"})
    with (
        patch.object(client.session, "post", return_value=r_biz) as m_post,
        patch("core.rest_client.time.sleep") as m_sleep,
    ):
        assert client._send_request("POST", f"{client.base_url}/order", json={}) is r_biz
        assert m_post.call_count == 1 and m_sleep.call_count == 0

    r_mca05918 = _mock_http_resp(
        200, {"rt_cd": "1", "msg_cd": "MCA05918", "msg1": "종목검색 결과가 없습니다."}
    )
    r_500_json = _mock_http_resp(
        500, {"rt_cd": "1", "msg_cd": "MCA00000", "msg1": "조회된 데이터가 없습니다"}
    )
    r_500_html = _mock_http_resp(500, ValueError("not json"), text="Internal Server Error")
    r_empty_ok = _mock_http_resp(
        200, {"rt_cd": "0", "msg_cd": "MCA00000", "msg1": "정상처리 되었습니다.", "output2": []}
    )
    with (
        caplog.at_level(logging.DEBUG, logger="kis.rest"),
        patch.object(client.token_mgr, "get_access_token", return_value="tok"),
        patch.object(
            client.session,
            "get",
            side_effect=[r_mca05918, r_500_json, r_500_html, r_500_html, r_500_html, r_empty_ok],
        ),
        patch("core.rest_client.time.sleep"),
    ):
        assert client.get_condition_search_result("0") == []
        mca_recs = [r for r in caplog.records if "MCA05918" in r.message]
        assert len(mca_recs) == 1 and mca_recs[0].levelno == logging.DEBUG
        assert not any(
            r.levelno >= logging.WARNING and "MCA05918" in r.message for r in caplog.records
        )

        assert client.get_condition_search_result("0") == []
        assert any(r.levelno == logging.WARNING and "MCA00000" in r.message for r in caplog.records)

        assert client.get_condition_search_result("1") == []
        assert any(r.levelno == logging.WARNING and "HTTP 500" in r.message for r in caplog.records)

        assert client.get_condition_search_result("0") == []
        assert any(
            r.levelno == logging.INFO and "rt_cd=0 msg_cd=MCA00000 returned 0 rows" in r.message
            for r in caplog.records
        )


def test_v4_live_cli_safety_gate() -> None:
    from v4.live_cli import cmd_v4_live

    args = argparse.Namespace(yes=False, capital=10_000_000.0)
    with pytest.raises(SystemExit) as exc:
        cmd_v4_live(args)
    assert exc.value.code == 1
