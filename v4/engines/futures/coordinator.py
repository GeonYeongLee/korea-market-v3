"""Futures position coordinator: entry/exit execution over TradeGroup legs."""
from __future__ import annotations

import logging
from datetime import datetime

from v4.core.assets import FuturesContractSpec, RoundingMode
from v4.core.models import (
    EntryIntent,
    OrderEvent,
    OrderRequest,
    OrderSide,
    OrderStatus,
    OrderType,
    TradeGroup,
)
from v4.core.ports.broker import IBrokerPort
from v4.core.ports.strategy import IFuturesSizer
from v4.core.rules.cme_futures import FixedTickFuturesMarketRules

logger = logging.getLogger("korea_market.v4.engines.futures.coordinator")


class FuturesPositionCoordinator:
    """Owns one open TradeGroup at a time and submits leg orders via the broker port."""

    def __init__(
        self,
        broker: IBrokerPort,
        spec: FuturesContractSpec,
        sizer: IFuturesSizer,
        *,
        strategy_id: str = "nq_quad_alpha_v1",
        slippage_mult: float = 1.0,
    ) -> None:
        self.broker = broker
        self.spec = spec
        self.sizer = sizer
        self.strategy_id = strategy_id
        self.slippage_mult = float(slippage_mult)
        self._rules = FixedTickFuturesMarketRules(tick_size_val=float(spec.tick_size))
        self._group_seq = 1

    def _round(self, price: float, side: str) -> float:
        return self._rules.round_price(float(price), side=side, mode=RoundingMode.ADVERSE)

    async def open_group(
        self,
        intent: EntryIntent,
        entry_symbol_by_root: dict[str, tuple[str, str]],
        entry_price: float,
        dt: datetime,
        *,
        specs: dict[str, object] | None = None,
    ) -> TradeGroup | None:
        legs = self.sizer.allocate(intent, float(self.broker.get_balance().total_equity), specs or {"__contract_spec__": self.spec})
        if not legs:
            return None
        is_long = intent.direction > 0
        # Fast oracle enters at slipped tick: close +/- slip_e, snapped adverse.
        tick = float(self.spec.tick_size)
        slip_e = tick * self.slippage_mult
        slipped = float(entry_price) + (slip_e if is_long else -slip_e)
        entry_px = self._round(slipped, "BUY" if is_long else "SELL")
        side = OrderSide.BUY if is_long else OrderSide.SELL
        leg_contracts: dict[str, str] = {}
        leg_quantities: dict[str, int] = {}
        leg_prices: dict[str, float] = {}
        for root, qty in legs.items():
            sym, month = entry_symbol_by_root.get(root, (root, ""))
            leg_contracts[sym] = month
            req = OrderRequest(
                symbol=sym, side=side, order_type=OrderType.MARKET,
                quantity=int(qty), price=float(entry_px), tag=intent.engine,
                created_at=dt, strategy_id=self.strategy_id,
                asset_class=self.spec.asset_class, is_entry=True, reduce_only=False,
            )
            ev = await self.broker.submit_order(req)
            if ev.status != OrderStatus.FILLED or ev.filled_quantity <= 0:
                logger.warning("entry leg not filled %s: %s %s", sym, ev.status, ev.message)
                continue
            leg_quantities[sym] = int(ev.filled_quantity)
            leg_prices[sym] = float(ev.filled_price or entry_px)
        if not leg_quantities:
            return None
        init_sl = self._round(entry_px - intent.sl_dist, "SELL") if is_long else self._round(entry_px + intent.sl_dist, "BUY")
        tp_px = self._round(entry_px + intent.tp_dist, "SELL") if is_long else self._round(entry_px - intent.tp_dist, "BUY")
        # Fast oracle prices SL/TP off the slipped entry tick, not the leg-weighted fill.
        weighted = float(entry_px)
        group = TradeGroup(
            group_id=f"{intent.engine}_{self._group_seq}",
            strategy_id=self.strategy_id, engine=intent.engine, direction=intent.direction,
            entry_dt=dt, entry_price=float(weighted), tp_price=float(tp_px),
            init_sl=float(init_sl), local_sl=float(init_sl), sl_dist=float(intent.sl_dist),
            max_hold=int(intent.max_hold), eod_time=intent.eod_time,
            allow_overnight=bool(intent.allow_overnight),
            decay_start=intent.decay_start, decay_floor=float(intent.decay_floor),
            leg_contracts=dict(leg_contracts), leg_quantities=dict(leg_quantities),
            leg_entry_prices=dict(leg_prices),
            # Per-group OCO id: Sim broker cancels the peer leg on (symbol, oco_group).
            oco_group=f"{intent.engine}-{self._group_seq}",
            metadata={"risk_budget": float(intent.risk_budget), "max_equiv": int(intent.max_equiv)},
        )
        self._group_seq += 1
        return group

    async def close_group(self, group: TradeGroup, reason: str, dt: datetime, price_hint: float) -> list[OrderEvent]:
        events: list[OrderEvent] = []
        exit_side = OrderSide.SELL if group.direction > 0 else OrderSide.BUY
        # Fast oracle exits at slipped tick: hint -/+ slip_e, snapped adverse.
        tick = float(self.spec.tick_size)
        slip_e = tick * self.slippage_mult
        slipped = float(price_hint) - (slip_e if group.direction > 0 else -slip_e)
        exit_px = self._round(slipped, exit_side.value)
        for sym, qty in list(group.leg_quantities.items()):
            if qty <= 0:
                continue
            req = OrderRequest(
                symbol=sym, side=exit_side, order_type=OrderType.MARKET,
                quantity=int(qty), price=float(exit_px), tag=reason,
                created_at=dt, strategy_id=group.strategy_id,
                asset_class=self.spec.asset_class, is_entry=False, reduce_only=True,
            )
            ev = await self.broker.submit_order(req)
            events.append(ev)
        return events

    def decayed_sl(self, group: TradeGroup) -> float:
        if group.decay_start is None or group.max_hold <= group.decay_start:
            return float(group.local_sl)
        if group.bars_held < group.decay_start:
            return float(group.local_sl)
        prog = min((group.bars_held - group.decay_start) / max(1.0, float(group.max_hold - group.decay_start)), 1.0)
        cur_dist = group.sl_dist * (1.0 - (1.0 - group.decay_floor) * prog)
        if group.direction > 0:
            return self._round(group.entry_price - cur_dist, "SELL")
        return self._round(group.entry_price + cur_dist, "BUY")

    def local_exit_decision(self, group: TradeGroup, bar_high: float, bar_low: float) -> str | None:
        sl = self.decayed_sl(group)
        group.local_sl = float(sl)
        if group.direction > 0:
            if bar_low <= sl:
                return "STOP_LOSS"
            if bar_high >= group.tp_price:
                return "LIMIT_TP"
        else:
            if bar_high >= sl:
                return "STOP_LOSS"
            if bar_low <= group.tp_price:
                return "LIMIT_TP"
        return None
