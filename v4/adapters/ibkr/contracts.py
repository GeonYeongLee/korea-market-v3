"""IBKR contract/order construction helpers."""
from __future__ import annotations

from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

from v4.adapters.ibkr._client import import_ibkr_module
from v4.adapters.ibkr.symbols import parse_cme_symbol
from v4.core.assets import RoundingMode
from v4.core.models import OrderRequest, OrderSide, OrderType
from v4.core.rules.cme_futures import FixedTickFuturesMarketRules

_RULES = FixedTickFuturesMarketRules()


def round_cme(price: float, side: str = "BUY") -> float:
    return _RULES.round_price(float(price), side=side, mode=RoundingMode.ADVERSE)


def build_contract(
    symbol: str,
    *,
    contract_builder: Callable[[str], Any] | None = None,
    ib_factory: Callable[[], Any] | None = None,
) -> Any:
    if contract_builder is not None:
        return contract_builder(symbol)
    root, ym = parse_cme_symbol(symbol)
    try:
        mod = import_ibkr_module()
        return mod.Future(symbol=root, lastTradeDateOrContractMonth=ym, exchange="CME", currency="USD", localSymbol=symbol)
    except ImportError:
        if ib_factory is not None:
            return SimpleNamespace(symbol=root, lastTradeDateOrContractMonth=ym, exchange="CME", currency="USD", localSymbol=symbol)
        raise


def build_ib_order(req: OrderRequest, *, ib_factory: Callable[[], Any] | None = None) -> Any:
    action = "BUY" if req.side == OrderSide.BUY else "SELL"
    qty = int(req.quantity)
    try:
        mod = import_ibkr_module()
        if req.order_type == OrderType.MARKET:
            return mod.MarketOrder(action, qty, tif="IOC")
        if req.order_type == OrderType.STOP:
            return mod.StopOrder(action, qty, round_cme(float(req.stop_price or req.price or 0.0), req.side.value), tif="DAY", outsideRth=True)
        if req.order_type == OrderType.STOP_LIMIT:
            stop_px = round_cme(float(req.stop_price or req.price or 0.0), req.side.value)
            lim_px = round_cme(float(req.price or stop_px), req.side.value)
            return mod.StopLimitOrder(action, qty, lim_px, stop_px, tif="DAY", outsideRth=True)
        return mod.LimitOrder(action, qty, round_cme(float(req.price or 0.0), req.side.value), tif="DAY", outsideRth=True)
    except ImportError:
        if ib_factory is not None:
            return SimpleNamespace(
                action=action, totalQuantity=qty, orderType=req.order_type.value,
                lmtPrice=round_cme(float(req.price or 0.0), req.side.value) if req.price else 0.0,
                auxPrice=round_cme(float(req.stop_price or req.price or 0.0), req.side.value) if req.order_type in (OrderType.STOP, OrderType.STOP_LIMIT) else 0.0,
                tif="IOC" if req.order_type == OrderType.MARKET else "DAY",
                outsideRth=(req.order_type != OrderType.MARKET),
                ocaGroup=req.oco_group or "", ocaType=1 if req.oco_group else 0,
            )
        raise
