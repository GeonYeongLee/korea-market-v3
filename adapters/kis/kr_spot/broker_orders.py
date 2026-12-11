"""Async KIS REST Order Submission, Cancel & Phase-2 Recovery Helpers (`v4/adapters/kis/kr_spot/broker_orders.py`)."""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import Any

from adapters.kis.kr_spot._parsers import safe_float, safe_int
from adapters.kis.kr_spot.client import KisKrSpotClient
from adapters.kis.rest_client import KisApiError
from core.assets import RoundingMode
from core.models import OrderEvent, OrderRequest, OrderSide, OrderStatus, OrderType
from core.rules import KrxEquityMarketRules

logger = logging.getLogger("korea_market.adapters.kis.kr_spot.broker_orders")
_KRX_RULES = KrxEquityMarketRules()

_NON_EXCHANGE_REJECTION_CODES = frozenset({"APBK0001", "APBK0400", "APBK0656", "APBK0919", "APBK0952", "EGW00201"})
_NON_EXCHANGE_REJECTION_TERMS = (
    "부족", "예수금", "증거금", "가능금액", "가능수량", "잔고", "상한가", "하한가", "호가단위",
    "주문단가", "주문가격", "주문수량", "단주", "장운영", "장마감", "거래정지", "매매정지",
    "계좌", "비밀번호", "권한", "초과", "INSUFFICIENT", "BALANCE", "FUND", "PRICE", "TICK", "HALT", "CLOSED", "AUTH", "RATE",
)
_SOR_FALLBACK_TERMS = (
    "SOR", "NXT", "넥스트", "대체거래", "거래소", "최선집행", "복수시장", "통합주문",
    "거래대상", "매매체결대상", "주문구분", "주문유형", "호가유형", "시장구분", "EXCG", "EXCHANGE", "ORDER_TYPE", "ORDER TYPE",
)
_ALREADY_CANCELLED_CODES = frozenset({"APBK0341", "40230000"})
_ALREADY_CANCELLED_TERMS = (
    "기취소", "이미 취소", "취소된 주문", "취소가능수량이 없", "취소 가능수량이 없",
    "정정취소 가능수량이 없", "정정/취소 가능수량이 없", "ALREADY_CANCELLED", "ALREADY CANCELLED", "NO_CANCELABLE",
)


def should_fallback_sor_to_krx(resp: dict[str, Any]) -> bool:
    if not isinstance(resp, dict) or str(resp.get("rt_cd", "")) == "0":
        return False
    msg_cd = str(resp.get("msg_cd", "")).strip().upper()
    msg1_up = str(resp.get("msg1", "")).strip().upper()
    if msg_cd in _NON_EXCHANGE_REJECTION_CODES or any(t in msg1_up for t in _NON_EXCHANGE_REJECTION_TERMS):
        return False
    return any(t in msg1_up for t in _SOR_FALLBACK_TERMS)


def is_already_cancelled_response(resp: dict[str, Any]) -> bool:
    if not isinstance(resp, dict):
        return False
    msg_cd = str(resp.get("msg_cd", "")).strip().upper()
    msg1_up = str(resp.get("msg1", "")).strip().upper()
    return msg_cd in _ALREADY_CANCELLED_CODES or any(t in msg1_up for t in _ALREADY_CANCELLED_TERMS)


def extract_order_ack(resp: dict[str, Any], fallback_oid: str) -> tuple[str, str, int, float]:
    out = resp.get("output") or {}
    odno = str(out.get("ODNO") or out.get("odno") or fallback_oid).strip()
    org_no = str(out.get("KRX_FWDG_ORD_ORGNO") or out.get("krx_fwdg_ord_orgno") or "").strip()
    return (odno, org_no, safe_int(resp.get("_phase2_filled_qty")), safe_float(resp.get("_phase2_filled_price")))


def to_kis_ord_dvsn(order_type: OrderType) -> str:
    if order_type == OrderType.LIMIT:
        return "00"
    if order_type == OrderType.BEST_LIMIT:
        return "03"
    return "01"


def resolve_order_price(req: OrderRequest) -> int:
    if req.order_type != OrderType.LIMIT or not req.price or req.price <= 0.0:
        return 0
    return int(_KRX_RULES.round_price(float(req.price), side=req.side.value, mode=RoundingMode.PASSIVE))


def _extract_ccld_fields(rec: dict[str, Any]) -> dict[str, Any]:
    odno = str(rec.get("odno") or rec.get("ODNO") or "").strip()
    symbol = str(rec.get("pdno") or rec.get("PDNO") or "").strip()
    org_no = str(
        rec.get("ord_gno_brno") or rec.get("ORD_GNO_BRNO")
        or rec.get("krx_fwdg_ord_orgno") or rec.get("KRX_FWDG_ORD_ORGNO") or ""
    ).strip()
    side_code = str(rec.get("sll_buy_dvsn_cd") or rec.get("SLL_BUY_DVSN_CD") or "").strip()
    raw_rmn = next((rec.get(k) for k in ("rmn_qty", "psbl_qty", "RMN_QTY") if str(rec.get(k) or "").strip() != ""), None)
    return {
        "odno": odno, "symbol": symbol, "org_no": org_no, "side_code": side_code,
        "ord_qty": safe_int(rec.get("ord_qty") or rec.get("ORD_QTY")),
        "ord_price": safe_float(rec.get("ord_unpr") or rec.get("ORD_UNPR")),
        "filled_qty": safe_int(rec.get("tot_ccld_qty") or rec.get("ccld_qty") or rec.get("CCLD_QTY")),
        "filled_price": safe_float(rec.get("avg_prvs") or rec.get("ccld_unpr") or rec.get("CCLD_UNPR")),
        "rmn_qty": safe_int(raw_rmn) if raw_rmn is not None else None,
        "exchange": str(rec.get("excg_id_dvsn_cd") or rec.get("EXCG_ID_DVSN_CD") or rec.get("ord_excg_id_dvsn_cd") or "").strip().upper(),
    }


def _find_ccld_match(
    records: list[dict[str, Any]], symbol: str, qty: int, side: OrderSide, known_order_ids: set[str] | None = None,
) -> dict[str, Any] | None:
    expected_code = "02" if side == OrderSide.BUY else "01"
    known = known_order_ids or set()
    for rec in records or []:
        f = _extract_ccld_fields(rec)
        if f["odno"] and f["odno"] in known:
            continue
        if f["symbol"] == symbol and f["ord_qty"] == qty and f["side_code"] in (expected_code, side.value, ""):
            return f
    return None


async def submit_rest_order(
    client: KisKrSpotClient,
    req: OrderRequest,
    rounded_price: int,
    exchange: str | None = None,
    known_order_ids: set[str] | None = None,
    phase2_wait_sec: float = 1.0,
) -> dict[str, Any]:
    """Submits BUY/SELL asynchronously; executes Phase-2 `inquire_daily_ccld` on timeout / 502-504."""
    ord_dvsn = to_kis_ord_dvsn(req.order_type)
    eff_exchange = exchange if exchange is not None else req.exchange
    if eff_exchange == "NXT" and req.order_type != OrderType.LIMIT:
        return {"rt_cd": "1", "msg1": "NXT_REQUIRES_LIMIT_ORDER"}
    fn = client.order_cash_buy if req.side == OrderSide.BUY else client.order_cash_sell
    if req.order_type == OrderType.MARKET and req.exchange is None:
        eff_exchange = "KRX"

    explicit_sor = (req.exchange or "").strip().upper() == "SOR"
    try:
        resp = await fn(req.symbol, req.quantity, rounded_price, ord_dvsn, eff_exchange)
        # An explicitly requested SOR order falls back to KRX on any rejection;
        # a venue-implied SOR keeps the exchange-error message gate.
        if eff_exchange == "SOR" and str(resp.get("rt_cd", "")) != "0" and (explicit_sor or should_fallback_sor_to_krx(resp)):
            resp = await fn(req.symbol, req.quantity, rounded_price, ord_dvsn, "KRX")
            if isinstance(resp, dict) and str(resp.get("rt_cd", "")) == "0":
                resp["_actual_exchange"] = "KRX"
        return resp
    except KisApiError as api_err:
        if api_err.rt_cd == "1" and api_err.msg1:
            return api_err.payload
        if api_err.status_code not in (0, 502, 503, 504):
            return {"rt_cd": "1", "msg_cd": api_err.msg_cd, "msg1": api_err.msg1 or str(api_err)}
        net_err: Exception = api_err
    except (TimeoutError, ConnectionError, OSError) as exc:
        net_err = exc

    logger.warning("Network timeout/error on %s %s (%s); running Phase-2 ccld check", req.side.value, req.symbol, net_err)
    if phase2_wait_sec > 0.0:
        await asyncio.sleep(phase2_wait_sec)
    try:
        records = await client.inquire_daily_ccld(None, req.symbol, "00")
    except Exception as ccld_err:
        logger.error("Phase-2 inquire_daily_ccld failed: %s", ccld_err)
        records = []

    matched = _find_ccld_match(records, req.symbol, req.quantity, req.side, known_order_ids)
    if matched:
        out: dict[str, Any] = {"ODNO": matched["odno"]}
        if matched["org_no"]:
            out["KRX_FWDG_ORD_ORGNO"] = matched["org_no"]
        return {
            "rt_cd": "0", "msg1": "PHASE2_VERIFIED_ON_EXCHANGE", "output": out,
            "_phase2_filled_qty": matched["filled_qty"], "_phase2_filled_price": matched["filled_price"],
        }
    return {"rt_cd": "1", "msg1": f"TIMEOUT_REJECTED: {net_err}"}


def parse_ccld_pending_events(records: list[dict[str, Any]], now_dt: datetime) -> list[OrderEvent]:
    events: list[OrderEvent] = []
    for rec in records or []:
        f = _extract_ccld_fields(rec)
        rem = f["rmn_qty"] or 0
        if not f["odno"] or not f["symbol"] or rem <= 0:
            continue
        side = OrderSide.BUY if (f["side_code"] or "02") == "02" else OrderSide.SELL
        events.append(
            OrderEvent(
                order_id=f["odno"], symbol=f["symbol"], side=side, status=OrderStatus.PENDING,
                unfilled_quantity=rem, requested_quantity=f["ord_qty"] or rem,
                requested_price=f["ord_price"], dt=now_dt, message="REST_SYNC",
                is_entry=(side == OrderSide.BUY), reduce_only=(side == OrderSide.SELL),
            )
        )
    return events


def extract_ccld_org_nos(records: list[dict[str, Any]]) -> dict[str, str]:
    return {f["odno"]: f["org_no"] for f in (_extract_ccld_fields(r) for r in records or []) if f["odno"] and f["org_no"]}


def extract_ccld_exchanges(records: list[dict[str, Any]]) -> dict[str, str]:
    return {f["odno"]: f["exchange"] for f in (_extract_ccld_fields(r) for r in records or []) if f["odno"] and f["exchange"]}


def inspect_ccld_order(records: list[dict[str, Any]], order_id: str) -> dict[str, Any] | None:
    for rec in records or []:
        f = _extract_ccld_fields(rec)
        if f["odno"] == order_id:
            return {"filled_qty": f["filled_qty"], "filled_price": f["filled_price"], "rmn_qty": f["rmn_qty"], "org_no": f["org_no"]}
    return None


async def cancel_rest_order(
    client: KisKrSpotClient, order_id: str, org_no: str, symbol: str, exchange: str | None = None,
) -> tuple[bool, dict[str, Any], bool, dict[str, Any] | None]:
    try:
        resp = await client.order_cancel(order_id, org_no, 0, True, exchange=exchange, symbol=symbol)
    except KisApiError as api_err:
        resp = api_err.payload or {"rt_cd": "1", "msg_cd": api_err.msg_cd, "msg1": api_err.msg1 or str(api_err)}
    except Exception as exc:
        logger.warning("order_cancel failed for %s (%s): %s", order_id, symbol, exc)
        resp = {}
    ok = isinstance(resp, dict) and str(resp.get("rt_cd", "")) == "0"
    if ok or not symbol:
        return ok, resp, True, None
    try:
        records = await client.inquire_daily_ccld(order_id, symbol, "00")
        return False, resp, True, inspect_ccld_order(records, order_id)
    except Exception as exc:
        logger.warning("inquire_daily_ccld after cancel reject failed for %s: %s", order_id, exc)
        return False, resp, False, None


def init_broker_tracking(broker: Any) -> None:
    for attr in (
        "_pending_orders", "_order_cum_filled", "_order_req_qty", "_order_symbols",
        "_order_sides", "_order_tags", "_order_strategy_ids", "_order_is_entry",
        "_order_reduce_only", "_order_exchanges", "_order_org_no",
        "_inflight_strategy_ids", "_inflight_tags", "_order_cum_notional",
        "_order_cum_pnl", "_order_cum_comm", "_order_cum_tax",
        "_inflight_submits", "_deferred_ws_fills", "_early_ws_emitted",
    ):
        setattr(broker, attr, {})
    broker._filled_emitted = set()
    broker._completed_trades = []


def finalize_ccld_sync(
    broker: Any, records: list[dict[str, Any]], events: list[OrderEvent],
    prev_pending: dict[str, OrderEvent], bal: dict[str, Any], now_dt: datetime,
    reconcile_fn: Any,
) -> list[OrderEvent]:
    open_ids = {ev.order_id for ev in events}
    with broker._lock:
        broker._latest_balance = reconcile_fn(broker._positions, bal, broker.initial_capital, now_dt)
        for oid in list(open_ids) + list(broker._order_symbols.keys()):
            broker._restore_intent_for_order(oid)
        sym_sids = {broker._order_symbols[o]: s for o, s in broker._order_strategy_ids.items() if o in broker._order_symbols and s}
        for sym, pos in broker._positions.items():
            if not pos.strategy_id and sym in sym_sids:
                pos.strategy_id = sym_sids[sym]
        broker.position_store.save(broker._positions)
        broker._order_org_no.update(extract_ccld_org_nos(records))
        broker._order_exchanges.update(extract_ccld_exchanges(records))
        broker._pending_orders = {ev.order_id: ev for ev in events}
        for ev in events:
            broker._restore_intent_for_order(ev.order_id)
            pos = broker._positions.get(ev.symbol)
            ev.strategy_id = broker._order_strategy_ids.get(ev.order_id) or (pos.strategy_id if pos else "")
            ev.tag = broker._order_tags.get(ev.order_id, "")
            ev.is_entry = broker._order_is_entry.get(ev.order_id, ev.is_entry)
            ev.reduce_only = broker._order_reduce_only.get(ev.order_id, ev.reduce_only)
            if ev.order_id in prev_pending and prev_pending[ev.order_id].submitted_at:
                ev.submitted_at = prev_pending[ev.order_id].submitted_at
            broker._order_symbols[ev.order_id], broker._order_sides[ev.order_id] = ev.symbol, ev.side
            broker._order_req_qty.setdefault(ev.order_id, ev.requested_quantity)
            broker._order_cum_filled.setdefault(ev.order_id, max(0, ev.requested_quantity - ev.unfilled_quantity))
    return events


async def run_sync_open_orders(broker: Any, reconcile_balance_fn: Any, reconcile_cancel_fn: Any) -> list[OrderEvent]:
    with broker._lock:
        prev_pending = dict(broker._pending_orders)
    try:
        records = await broker.client.inquire_daily_ccld(None, "", "00")
        broker._last_sync_orders_ok = True
    except Exception as exc:
        broker._last_sync_orders_ok = False
        logger.error("sync_open_orders inquire_daily_ccld failed: %s", exc)
        return list(prev_pending.values())
    now_dt = broker.clock.now()
    events = parse_ccld_pending_events(records, now_dt)
    open_ids = {ev.order_id for ev in events}
    for oid, prev in prev_pending.items():
        if oid in open_ids or (info := inspect_ccld_order(records, oid)) is None:
            continue
        ev_fill, cancel_info = reconcile_cancel_fn(
            broker, oid, prev.symbol, prev.side, broker._order_req_qty.get(oid, prev.requested_quantity), info, now_dt
        )
        if ev_fill is not None:
            broker._emit_event(ev_fill)
        elif cancel_info is not None:
            broker._emit_cancelled(oid, prev.symbol, prev.side, now_dt, cancel_info[0], cum_filled=cancel_info[1])
    try:
        bal = await broker.client.get_balance()
        broker._last_reconcile_ok = True
    except Exception as exc:
        broker._last_reconcile_ok = False
        logger.error("sync_open_orders get_balance failed: %s", exc)
        return events
    return finalize_ccld_sync(broker, records, events, prev_pending, bal, now_dt, reconcile_balance_fn)
