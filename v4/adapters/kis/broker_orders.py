"""
KIS REST Order Submission, Cancel & Phase-2 Recovery Helpers for Korea Market v4.
No `/uapi/hashkey` calls; stops retrying immediately on `rt_cd == "1"`.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime
from typing import Any

import requests

from core.krx_ticks import round_to_krx_tick
from core.rest_client import KISRestClient
from v4.adapters.kis._parsers import safe_float, safe_int
from v4.models import OrderEvent, OrderRequest, OrderSide, OrderStatus, OrderType

logger = logging.getLogger("korea_market.v4.adapters.kis.broker_orders")

_NON_EXCHANGE_REJECTION_CODES = frozenset(
    {
        "APBK0001",
        "APBK0400",
        "APBK0656",
        "APBK0919",
        "APBK0952",
        "EGW00201",
    }
)
_NON_EXCHANGE_REJECTION_TERMS = (
    "부족",
    "예수금",
    "증거금",
    "가능금액",
    "가능수량",
    "잔고",
    "상한가",
    "하한가",
    "호가단위",
    "주문단가",
    "주문가격",
    "주문수량",
    "단주",
    "장운영",
    "장마감",
    "거래정지",
    "매매정지",
    "계좌",
    "비밀번호",
    "권한",
    "초과",
    "INSUFFICIENT",
    "BALANCE",
    "FUND",
    "PRICE",
    "TICK",
    "HALT",
    "CLOSED",
    "AUTH",
    "RATE",
)
_SOR_FALLBACK_TERMS = (
    "SOR",
    "NXT",
    "넥스트",
    "대체거래",
    "거래소",
    "최선집행",
    "복수시장",
    "통합주문",
    "거래대상",
    "매매체결대상",
    "주문구분",
    "주문유형",
    "호가유형",
    "시장구분",
    "EXCG",
    "EXCHANGE",
    "ORDER_TYPE",
    "ORDER TYPE",
)
_ALREADY_CANCELLED_CODES = frozenset({"APBK0341", "40230000"})
_ALREADY_CANCELLED_TERMS = (
    "기취소",
    "이미 취소",
    "취소된 주문",
    "취소가능수량이 없",
    "취소 가능수량이 없",
    "정정취소 가능수량이 없",
    "정정/취소 가능수량이 없",
    "ALREADY_CANCELLED",
    "ALREADY CANCELLED",
    "NO_CANCELABLE",
)


def should_fallback_sor_to_krx(resp: dict[str, Any]) -> bool:
    """Returns True when an SOR rejection reflects an exchange/order-type issue, not balance/price/halt."""
    if not isinstance(resp, dict) or str(resp.get("rt_cd", "")) == "0":
        return False
    msg_cd = str(resp.get("msg_cd", "")).strip().upper()
    msg1_up = str(resp.get("msg1", "")).strip().upper()
    if msg_cd in _NON_EXCHANGE_REJECTION_CODES or any(
        t in msg1_up for t in _NON_EXCHANGE_REJECTION_TERMS
    ):
        return False
    return any(t in msg1_up for t in _SOR_FALLBACK_TERMS)


def is_already_cancelled_response(resp: dict[str, Any]) -> bool:
    """Returns True when KIS explicitly indicates the order is already cancelled / has no cancelable qty."""
    if not isinstance(resp, dict):
        return False
    msg_cd = str(resp.get("msg_cd", "")).strip().upper()
    msg1_up = str(resp.get("msg1", "")).strip().upper()
    return msg_cd in _ALREADY_CANCELLED_CODES or any(t in msg1_up for t in _ALREADY_CANCELLED_TERMS)


def extract_order_ack(resp: dict[str, Any], fallback_oid: str) -> tuple[str, str, int, float]:
    """Extracts `(odno, org_no, phase2_qty, phase2_price)` from a successful order response."""
    out = resp.get("output") or {}
    odno = str(out.get("ODNO") or out.get("odno") or fallback_oid).strip()
    org_no = str(out.get("KRX_FWDG_ORD_ORGNO") or out.get("krx_fwdg_ord_orgno") or "").strip()
    return (
        odno,
        org_no,
        safe_int(resp.get("_phase2_filled_qty")),
        safe_float(resp.get("_phase2_filled_price")),
    )


def to_kis_ord_dvsn(order_type: OrderType) -> str:
    if order_type == OrderType.LIMIT:
        return "00"
    if order_type == OrderType.BEST_LIMIT:
        return "03"
    return "01"


def resolve_order_price(req: OrderRequest) -> int:
    """Rounds LIMIT prices via `round_to_krx_tick`; returns 0 for MARKET/BEST_LIMIT."""
    if req.order_type != OrderType.LIMIT or not req.price or req.price <= 0.0:
        return 0
    return int(round_to_krx_tick(float(req.price), side=req.side.value))


def _parse_http_error(resp: Any, err: Exception) -> tuple[dict[str, Any], str]:
    try:
        body = resp.json() if resp is not None and hasattr(resp, "json") else None
    except Exception:
        logger.debug("Failed to parse HTTP error response JSON body", exc_info=True)
        body = None
    if isinstance(body, dict) and any(k in body for k in ("rt_cd", "msg_cd", "msg1")):
        return (
            body,
            f"rt_cd={body.get('rt_cd')} msg_cd={body.get('msg_cd')} msg1={body.get('msg1')}",
        )
    return (body if isinstance(body, dict) else {}), str(err)


def _format_http_error(resp: Any, err: Exception) -> str:
    return _parse_http_error(resp, err)[1]


def _extract_ccld_fields(rec: dict[str, Any]) -> dict[str, Any]:
    """Normalizes a single KIS `inquire_daily_ccld` row with safe numeric parsing."""
    odno = str(rec.get("odno") or rec.get("ODNO") or "").strip()
    symbol = str(rec.get("pdno") or rec.get("PDNO") or "").strip()
    org_no = str(
        rec.get("ord_gno_brno")
        or rec.get("ORD_GNO_BRNO")
        or rec.get("ord_orgno")
        or rec.get("ORD_ORGNO")
        or rec.get("krx_fwdg_ord_orgno")
        or rec.get("KRX_FWDG_ORD_ORGNO")
        or ""
    ).strip()
    side_code = str(rec.get("sll_buy_dvsn_cd") or rec.get("SLL_BUY_DVSN_CD") or "").strip()
    raw_rmn = next(
        (
            rec.get(k)
            for k in ("rmn_qty", "psbl_qty", "RMN_QTY")
            if str(rec.get(k) or "").strip() != ""
        ),
        None,
    )
    rmn_qty = safe_int(raw_rmn) if raw_rmn is not None else None
    return {
        "odno": odno,
        "symbol": symbol,
        "org_no": org_no,
        "side_code": side_code,
        "ord_qty": safe_int(rec.get("ord_qty") or rec.get("ORD_QTY")),
        "ord_price": safe_float(rec.get("ord_unpr") or rec.get("ORD_UNPR")),
        "filled_qty": safe_int(
            rec.get("tot_ccld_qty") or rec.get("ccld_qty") or rec.get("CCLD_QTY")
        ),
        "filled_price": safe_float(
            rec.get("avg_prvs") or rec.get("ccld_unpr") or rec.get("CCLD_UNPR")
        ),
        "rmn_qty": rmn_qty,
        "exchange": str(
            rec.get("excg_id_dvsn_Cd")
            or rec.get("excg_id_dvsn_cd")
            or rec.get("EXCG_ID_DVSN_CD")
            or rec.get("ord_excg_id_dvsn_cd")
            or ""
        )
        .strip()
        .upper(),
    }


def _find_ccld_match(
    records: list[dict[str, Any]],
    symbol: str,
    qty: int,
    side: OrderSide,
    known_order_ids: set[str] | None = None,
) -> dict[str, Any] | None:
    expected_code = "02" if side == OrderSide.BUY else "01"
    known = known_order_ids or set()
    for rec in records or []:
        fields = _extract_ccld_fields(rec)
        if fields["odno"] and fields["odno"] in known:
            continue
        if (
            fields["symbol"] == symbol
            and fields["ord_qty"] == qty
            and fields["side_code"] in (expected_code, side.value, "")
        ):
            return fields
    return None


async def submit_rest_order(
    client: KISRestClient,
    req: OrderRequest,
    rounded_price: int,
    exchange: str | None = None,
    known_order_ids: set[str] | None = None,
) -> dict[str, Any]:
    """
    Submits BUY/SELL order via `KISRestClient` (no hashkey).
    - Stops immediately on `rt_cd == "1"` or non-retryable 4xx/500 HTTP rejection.
    - On network timeout / 502-504, performs 1.0s Phase-2 `inquire_daily_ccld` verification.
    """
    ord_dvsn = to_kis_ord_dvsn(req.order_type)
    eff_exchange = exchange if exchange is not None else req.exchange
    if eff_exchange == "NXT" and req.order_type != OrderType.LIMIT:
        return {"rt_cd": "1", "msg1": "NXT_REQUIRES_LIMIT_ORDER"}
    fn = client.order_cash_buy if req.side == OrderSide.BUY else client.order_cash_sell

    try:
        resp = await asyncio.to_thread(
            fn, req.symbol, req.quantity, rounded_price, ord_dvsn, eff_exchange
        )
        if req.exchange is None and eff_exchange == "SOR" and should_fallback_sor_to_krx(resp):
            logger.warning(
                "%s SOR rejected for %s (%s); retrying on KRX...",
                req.side.value,
                req.symbol,
                resp.get("msg1", ""),
            )
            eff_exchange = "KRX"
            resp = await asyncio.to_thread(
                fn, req.symbol, req.quantity, rounded_price, ord_dvsn, eff_exchange
            )
        if str(resp.get("rt_cd", "")) == "1":
            logger.error(
                "Business rejection rt_cd=1 for %s %s: %s",
                req.side.value,
                req.symbol,
                resp.get("msg1", ""),
            )
        elif eff_exchange and isinstance(resp, dict):
            return dict(resp, _resolved_exchange=eff_exchange)
        return resp
    except (
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError,
        requests.exceptions.RequestException,
    ) as net_err:
        if isinstance(net_err, requests.exceptions.HTTPError):
            resp_obj = getattr(net_err, "response", None)
            status = getattr(resp_obj, "status_code", 0)
            if status not in (502, 503, 504):
                body, detail = _parse_http_error(resp_obj, net_err)
                if (
                    req.exchange is None
                    and eff_exchange == "SOR"
                    and should_fallback_sor_to_krx(body)
                ):
                    logger.warning(
                        "%s HTTP %s SOR rejected for %s (%s); retrying on KRX...",
                        req.side.value,
                        status,
                        req.symbol,
                        detail,
                    )
                    eff_exchange = "KRX"
                    try:
                        fb = await asyncio.to_thread(
                            fn, req.symbol, req.quantity, rounded_price, ord_dvsn, eff_exchange
                        )
                        return (
                            dict(fb, _resolved_exchange=eff_exchange)
                            if (isinstance(fb, dict) and str(fb.get("rt_cd", "")) == "0")
                            else fb
                        )
                    except requests.exceptions.HTTPError as fb_err:
                        detail = _format_http_error(getattr(fb_err, "response", None), fb_err)
                logger.error("Order HTTP %s rejected for %s: %s", status, req.symbol, detail)
                return {"rt_cd": "1", "msg1": detail}

        logger.warning(
            "Network timeout/error on %s %s (%s); running 1s Phase-2 ccld check",
            req.side.value,
            req.symbol,
            net_err,
        )
        await asyncio.sleep(1.0)
        try:
            records = await asyncio.to_thread(client.inquire_daily_ccld, None, req.symbol, "00")
        except Exception as ccld_err:
            logger.error("Phase-2 inquire_daily_ccld failed: %s", ccld_err, exc_info=True)
            records = []

        matched = _find_ccld_match(records, req.symbol, req.quantity, req.side, known_order_ids)
        if matched:
            out: dict[str, Any] = {"ODNO": matched["odno"]}
            if matched["org_no"]:
                out["KRX_FWDG_ORD_ORGNO"] = matched["org_no"]
            return {
                "rt_cd": "0",
                "msg1": "PHASE2_VERIFIED_ON_EXCHANGE",
                "output": out,
                "_phase2_filled_qty": matched["filled_qty"],
                "_phase2_filled_price": matched["filled_price"],
            }
        return {"rt_cd": "1", "msg1": f"TIMEOUT_REJECTED: {net_err}"}


def parse_ccld_pending_events(records: list[dict[str, Any]], now_dt: datetime) -> list[OrderEvent]:
    """Parses `inquire_daily_ccld(ccld_dvsn='02')` rows into `OrderEvent`s."""
    events: list[OrderEvent] = []
    for rec in records or []:
        fields = _extract_ccld_fields(rec)
        rem = fields["rmn_qty"] or 0
        if not fields["odno"] or not fields["symbol"] or rem <= 0:
            continue
        side = OrderSide.BUY if (fields["side_code"] or "02") == "02" else OrderSide.SELL
        events.append(
            OrderEvent(
                order_id=fields["odno"],
                symbol=fields["symbol"],
                side=side,
                status=OrderStatus.PENDING,
                unfilled_quantity=rem,
                requested_quantity=fields["ord_qty"] or rem,
                requested_price=fields["ord_price"],
                dt=now_dt,
                message="REST_SYNC",
            )
        )
    return events


def extract_ccld_org_nos(records: list[dict[str, Any]]) -> dict[str, str]:
    """Extracts `{odno: org_no}` mapping from `inquire_daily_ccld` rows."""
    org_nos: dict[str, str] = {}
    for rec in records or []:
        fields = _extract_ccld_fields(rec)
        if fields["odno"] and fields["org_no"]:
            org_nos[fields["odno"]] = fields["org_no"]
    return org_nos


def extract_ccld_exchanges(records: list[dict[str, Any]]) -> dict[str, str]:
    """Extracts `{odno: exchange}` mapping from `inquire_daily_ccld` rows."""
    return {
        f["odno"]: f["exchange"]
        for f in (_extract_ccld_fields(r) for r in records or [])
        if f["odno"] and f["exchange"]
    }


def inspect_ccld_order(records: list[dict[str, Any]], order_id: str) -> dict[str, Any] | None:
    """Extracts `{filled_qty, filled_price, rmn_qty, org_no}` for `order_id` from `inquire_daily_ccld`."""
    for rec in records or []:
        fields = _extract_ccld_fields(rec)
        if fields["odno"] != order_id:
            continue
        return {
            "filled_qty": fields["filled_qty"],
            "filled_price": fields["filled_price"],
            "rmn_qty": fields["rmn_qty"],
            "org_no": fields["org_no"],
        }
    return None


async def cancel_rest_order(
    client: KISRestClient,
    order_id: str,
    org_no: str,
    symbol: str,
    exchange: str | None = None,
) -> tuple[bool, dict[str, Any], bool, dict[str, Any] | None]:
    """Submits REST cancel and, on rejection, verifies state via `inquire_daily_ccld`."""
    try:
        kw = {"symbol": symbol, **({"exchange": exchange} if exchange else {})}
        resp = await asyncio.to_thread(client.order_cancel, order_id, org_no, 0, True, **kw)
    except Exception as exc:
        resp, msg = _parse_http_error(getattr(exc, "response", None), exc)
        logger.warning("order_cancel failed for %s (%s): %s", order_id, symbol, msg, exc_info=True)
    ok = isinstance(resp, dict) and str(resp.get("rt_cd", "")) == "0"
    if ok or not symbol:
        return ok, resp, True, None
    try:
        records = await asyncio.to_thread(client.inquire_daily_ccld, order_id, symbol, "00")
        return False, resp, True, inspect_ccld_order(records, order_id)
    except Exception as exc:
        logger.warning(
            "inquire_daily_ccld after cancel reject failed for %s: %s", order_id, exc, exc_info=True
        )
        return False, resp, False, None
