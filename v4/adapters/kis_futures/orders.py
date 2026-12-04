"""
KIS Overseas Futures (해외선물옵션) REST Payload & TR_ID Helpers.
Verified Official KIS Developers TR_IDs:
- `OTFM3001U`: 해외선물옵션 신규주문 (/uapi/overseas-futureoption/v1/trading/order)
- `OTFM3002U`: 해외선물옵션 정정주문 (/uapi/overseas-futureoption/v1/trading/order-rvsecncl)
- `OTFM3003U`: 해외선물옵션 취소주문 (/uapi/overseas-futureoption/v1/trading/order-rvsecncl)
- `OTFM1412R`: 해외선물옵션 예수금/증거금상세 (/uapi/overseas-futureoption/v1/trading/margin-detail)
- `OTFM3120R`: 해외선물옵션 미결제약정/미체결 내역 (/uapi/overseas-futureoption/v1/trading/inquire-unpd)
- `OTFM3122R`: 해외선물옵션 일별주문내역 (/uapi/overseas-futureoption/v1/trading/inquire-daily-order)
- `OTFM3116R`: 해외선물옵션 일별체결내역 (/uapi/overseas-futureoption/v1/trading/inquire-daily-ccld)
"""
from __future__ import annotations

from typing import Any, Dict, Optional

from v4.models import OrderRequest, OrderSide, OrderType
from v4.nq.models import round_cme_tick

TR_ORDER = "OTFM3001U"
TR_MODIFY = "OTFM3002U"
TR_CANCEL = "OTFM3003U"
TR_MARGIN = "OTFM1412R"
TR_UNPAID = "OTFM3120R"
TR_DAILY_ORDERS = "OTFM3122R"
TR_DAILY_FILLS = "OTFM3116R"

PATH_ORDER = "/uapi/overseas-futureoption/v1/trading/order"
PATH_RVSECNCL = "/uapi/overseas-futureoption/v1/trading/order-rvsecncl"
PATH_MARGIN = "/uapi/overseas-futureoption/v1/trading/margin-detail"
PATH_UNPD = "/uapi/overseas-futureoption/v1/trading/inquire-unpd"
PATH_DAILY_ORDER = "/uapi/overseas-futureoption/v1/trading/inquire-daily-order"
PATH_DAILY_CCLD = "/uapi/overseas-futureoption/v1/trading/inquire-daily-ccld"

_PRICE_DVSN_MAP = {
    OrderType.LIMIT: "1",       # 지정가
    OrderType.MARKET: "2",      # 시장가
    OrderType.STOP: "3",        # STOP
    OrderType.STOP_LIMIT: "4",  # S/L (STOP LIMIT)
    OrderType.BEST_LIMIT: "1",
}


def format_cme_price(price: Optional[float], side: str = "BUY") -> str:
    if price is None or price <= 0.0:
        return "0"
    snapped = round_cme_tick(float(price), side=side)
    return f"{snapped:.2f}"


def build_order_payload(
    cano: str,
    acnt_prdt_cd: str,
    req: OrderRequest,
) -> Dict[str, Any]:
    """Constructs official KIS `OTFM3001U` JSON body for CME futures."""
    sll_buy_dvsn = "02" if req.side == OrderSide.BUY else "01"
    pric_dvsn = _PRICE_DVSN_MAP.get(req.order_type, "2")
    lim_px = format_cme_price(req.price, side=req.side.value) if req.order_type in (OrderType.LIMIT, OrderType.STOP_LIMIT) else ""
    stop_px = format_cme_price(req.stop_price or req.price, side=req.side.value) if req.order_type in (OrderType.STOP, OrderType.STOP_LIMIT) else ""
    return {
        "CANO": cano,
        "ACNT_PRDT_CD": acnt_prdt_cd,
        "OVRS_FUTR_FX_PDNO": req.symbol,
        "SLL_BUY_DVSN_CD": sll_buy_dvsn,
        "PRIC_DVSN_CD": pric_dvsn,
        "FM_LIMIT_ORD_PRIC": lim_px,
        "FM_STOP_ORD_PRIC": stop_px,
        "FM_ORD_QTY": str(int(req.quantity)),
        "CCLD_CNDT_CD": "2" if req.order_type == OrderType.MARKET else "6",  # 2:FAK(시장가), 6:일반(DAY)
        "CPLX_ORD_DVSN_CD": "0",
        "ECIS_RSVN_ORD_YN": "N",
        "FM_HDGE_ORD_SCRN_YN": "N",
    }


def build_cancel_payload(
    cano: str,
    acnt_prdt_cd: str,
    orgn_ord_dt: str,
    orgn_odno: str,
    symbol: str,
    qty: int,
    mode: str = "CANCEL",
    new_limit_price: Optional[float] = None,
    side: str = "BUY",
) -> Dict[str, Any]:
    """Constructs official KIS `OTFM3002U` (Modify) / `OTFM3003U` (Cancel) payload."""
    is_cancel = mode.upper() == "CANCEL"
    return {
        "CANO": cano,
        "ACNT_PRDT_CD": acnt_prdt_cd,
        "ORGN_ORD_DT": orgn_ord_dt,
        "ORGN_ODNO": orgn_odno,
        "OVRS_FUTR_FX_PDNO": symbol,
        "FM_ORD_QTY": str(int(qty)),
        "FM_LIMIT_ORD_PRIC": "" if is_cancel else format_cme_price(new_limit_price, side=side),
        "FM_STOP_ORD_PRIC": "",
        "RVSE_CNCL_DVSN_CD": "02" if is_cancel else "01",
    }
