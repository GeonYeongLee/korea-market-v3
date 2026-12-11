"""KIS overseas futures remote state helpers."""
from __future__ import annotations

import logging
from typing import Any

from v4.core.models import Position, RemotePositionSummary
from v4.core.ports.store import IPositionStore

logger = logging.getLogger("korea_market.v4.adapters.kis.us_futures.state")


async def query_remote(broker: Any) -> RemotePositionSummary:
    if broker.dry_run:
        long_qty: dict[str, int] = {}
        short_qty: dict[str, int] = {}
        with broker._lock:
            for p in broker._positions.values():
                if p.quantity <= 0:
                    continue
                if p.direction > 0:
                    long_qty[p.symbol] = long_qty.get(p.symbol, 0) + int(p.quantity)
                else:
                    short_qty[p.symbol] = short_qty.get(p.symbol, 0) + int(p.quantity)
        return RemotePositionSummary(query_ok=True, long_qty=long_qty, short_qty=short_qty)
    try:
        rows = await broker.client.inquire_unpaid()
    except Exception:
        return RemotePositionSummary(query_ok=False)
    long_qty, short_qty = {}, {}
    for r in rows:
        sym = str(r.get("ovrs_futr_fx_pdno") or r.get("OVRS_FUTR_FX_PDNO") or "").strip()
        qty = int(float(r.get("ustl_qty") or r.get("USTL_QTY") or 0))
        if not sym or qty <= 0:
            continue
        sb = str(r.get("sll_buy_dvsn_cd") or r.get("SLL_BUY_DVSN_CD") or "").strip()
        if sb == "02":
            long_qty[sym] = long_qty.get(sym, 0) + qty
        elif sb == "01":
            short_qty[sym] = short_qty.get(sym, 0) + qty
        else:
            with broker._lock:
                local = broker._positions.get(sym)
            if local is not None and local.direction < 0:
                short_qty[sym] = short_qty.get(sym, 0) + qty
            else:
                long_qty[sym] = long_qty.get(sym, 0) + qty
    return RemotePositionSummary(query_ok=True, long_qty=long_qty, short_qty=short_qty)


async def reconcile(broker: Any, position_store: IPositionStore | None = None) -> dict[str, Position]:
    if broker.dry_run:
        broker._last_reconcile_ok = True
        if position_store is None:
            return broker.get_positions()
        loaded = position_store.load()
        with broker._lock:
            broker._positions = {p.symbol: p for p in loaded.values() if p.quantity > 0}
            return dict(broker._positions)
    try:
        rows = await broker.client.inquire_unpaid()
    except Exception as exc:
        broker._last_reconcile_ok = False
        logger.critical("OTFM1412R failed during reconciliation; preserving ledger: %s", exc)
        return broker.get_positions()
    broker._last_reconcile_ok = True
    saved_dirs: dict[str, int] = {}
    if position_store is not None:
        saved_dirs = {p.symbol: p.direction for p in position_store.load().values() if p.quantity > 0 and p.direction in (-1, 1)}
    remote: dict[str, Position] = {}
    authoritative: dict[str, int] = {}
    for row in rows:
        sym = str(row.get("ovrs_futr_fx_pdno") or row.get("OVRS_FUTR_FX_PDNO") or "").strip()
        qty = int(float(row.get("ustl_qty") or row.get("USTL_QTY") or 0))
        if not sym or qty <= 0:
            continue
        sll_buy = str(row.get("sll_buy_dvsn_cd") or row.get("SLL_BUY_DVSN_CD") or "").strip()
        if sll_buy == "02":
            direction = 1
            authoritative[sym] = 1
        elif sll_buy == "01":
            direction = -1
            authoritative[sym] = -1
        else:
            direction = saved_dirs.get(sym, 1)
        avg_px = float(row.get("pchs_avg_pric") or row.get("avg_pric") or row.get("now_pric") or broker._latest_prices.get(sym, 0.0) or 0.0)
        cur_px = float(row.get("now_pric") or broker._latest_prices.get(sym, avg_px) or avg_px)
        pv, _ = broker.contract_spec(sym)
        prev = remote.get(sym)
        if prev is None:
            remote[sym] = Position(
                symbol=sym, quantity=qty, avg_price=avg_px, current_price=cur_px,
                high_water_mark=cur_px, low_water_mark=cur_px,
                asset_class=broker._contract_spec.asset_class if broker._contract_spec else "US_FUTURE",
                venue="CME", contract_multiplier=pv, direction=direction,
            )
        else:
            tot_q = prev.quantity + qty
            prev.avg_price = (prev.avg_price * prev.quantity + avg_px * qty) / tot_q if tot_q > 0 else avg_px
            prev.quantity = tot_q
            if cur_px > 0.0:
                prev.current_price = cur_px
                prev.high_water_mark = max(prev.high_water_mark, cur_px)
                prev.low_water_mark = cur_px if prev.low_water_mark <= 0.0 else min(prev.low_water_mark, cur_px)
    if position_store is not None:
        remote = position_store.reconcile_with_broker_positions(remote)
        for sym, bpos in remote.items():
            if sym in authoritative:
                bpos.direction = authoritative[sym]
    with broker._lock:
        broker._positions = remote
        return dict(broker._positions)
