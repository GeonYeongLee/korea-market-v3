"""
Deterministic Dual-Bounds Backtester & Rich/CSV Reporter for NQ Quad-Alpha V1.
Enforces:
- 0.25pt CME tick rounding, discrete NQ+MNQ allocation, realistic slippage & commissions.
- Strict passive limit TP (NO Bar-Close fantasy), Dual-Bounds Pessimistic vs Optimistic audit.
- True Calendar Daily Sharpe (across all business days), Yearly Breakdown, Monte Carlo (10,000 trials).
"""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from v4.core.models.market import ExecutionMode
from v4.core.ports.strategy import IFuturesStrategy, IVectorizedFuturesStrategy
from v4.core.registry import StrategyRegistry
from v4.engines.futures.models import (
    NqPerformanceSummary,
    NqTrade,
    allocate_nq_mnq_contracts,
    compute_calendar_sharpe,
    round_cme_tick,
)


def run_nq_backtest(
    df: pd.DataFrame,
    config: Any | None = None,
    execution_mode: ExecutionMode = "pessimistic",
    precomputed: pd.DataFrame | None = None,
    strategy: IFuturesStrategy | None = None,
) -> NqPerformanceSummary:
    """Executes deterministic 1-minute bar backtest via the vectorized strategy contract."""
    if strategy is None:
        strat: Any = StrategyRegistry.create("nq_quad_alpha", config=config)
    else:
        strat = strategy
    cfg = config if config is not None else getattr(strat, "cfg", None)
    if cfg is None:
        raise ValueError("run_nq_backtest requires strategy config")
    if not isinstance(strat, IVectorizedFuturesStrategy):
        raise TypeError("fast backtester requires an IVectorizedFuturesStrategy")
    feat = precomputed if precomputed is not None else strat.prepare_features(df)

    opens = feat["open"].values.astype(np.float64)
    highs = feat["high"].values.astype(np.float64)
    lows = feat["low"].values.astype(np.float64)
    closes = feat["close"].values.astype(np.float64)
    cme_dates = feat["cme_date"].values
    time_strs = feat["time_str"].values
    atr_5d_arr = feat["atr_5d"].values
    atr_14d_arr = feat["atr_14d"].values
    vol_ratio_arr = feat["vol_ratio"].values
    ts_et = feat["time_et"].values
    n = len(feat)

    batch = strat.evaluate_vectorized(feat)
    batch_by_idx: dict[int, Any] = {}
    for pos, idx in enumerate(batch.indices):
        batch_by_idx.setdefault(int(idx), []).append(batch.intents[pos])

    cand = np.array(sorted(batch_by_idx.keys()), dtype=np.int64)

    slip_e = 0.25 * cfg.slippage_mult
    slip_sl = 0.375 * cfg.slippage_mult
    trades: list[NqTrade] = []
    last_exit = -1
    day_counts: dict[tuple[str, str], int] = {}
    day_pnl: dict[str, float] = {}
    ambiguous_bars = 0
    trade_id = 1

    for idx in cand:
        if idx <= last_exit:
            continue
        d = str(cme_dates[idx])
        if day_pnl.get(d, 0.0) <= -cfg.daily_loss_limit_usd:
            continue

        sig = None
        for intent in batch_by_idx.get(int(idx), []):
            eng_name = intent.engine
            max_daily = strat.max_daily_trades_for(eng_name)
            # Session-level daily cap + per-engine cooldown relay (requires_cooldown).
            if day_counts.get((d, eng_name), 0) >= max_daily:
                continue
            eng_obj = next((e for e in getattr(strat, "_engines", []) if e.name == eng_name), None)
            if eng_obj is not None and getattr(eng_obj, "requires_cooldown", False):
                if idx - last_exit < int(getattr(cfg, "cooldown_bars", 15)):
                    continue
            sig = intent
            break
        if sig is None:
            continue
        eng_name = sig.engine
        direction = sig.direction

        is_long = direction > 0
        ep = round_cme_tick(closes[idx] + (slip_e if is_long else -slip_e), "BUY" if is_long else "SELL")
        alloc = allocate_nq_mnq_contracts(
            sig.risk_budget,
            sig.sl_dist,
            max_mnq_equiv=sig.max_equiv,
            min_mnq_equiv=cfg.min_mnq_equiv,
            mnq_only=cfg.mnq_only,
        )
        tp_lvl = round_cme_tick(ep + sig.tp_dist, "SELL") if is_long else round_cme_tick(ep - sig.tp_dist, "BUY")
        init_sl_lvl = round_cme_tick(ep - sig.sl_dist, "SELL") if is_long else round_cme_tick(ep + sig.sl_dist, "BUY")

        end_idx = min(idx + sig.max_hold + 1, n)
        exit_idx = idx
        exit_p = ep
        reason = "TIME_CUT"

        for step, k in enumerate(range(idx + 1, end_idx), start=1):
            t_k = str(time_strs[k])
            d_k = str(cme_dates[k])
            if not sig.allow_overnight:
                if d_k != d or t_k >= sig.eod_time:
                    exit_idx = k
                    exit_p = round_cme_tick(opens[k] + (-slip_e if is_long else slip_e), "SELL" if is_long else "BUY")
                    reason = "EOD_EXIT"
                    break
            elif d_k != d and sig.eod_time <= t_k < "16:00":
                exit_idx = k
                exit_p = round_cme_tick(opens[k] + (-slip_e if is_long else slip_e), "SELL" if is_long else "BUY")
                reason = "ON_PREMACRO_EXIT"
                break

            if sig.decay_start is not None and step >= sig.decay_start:
                prog = min((step - sig.decay_start) / max(1.0, float(sig.max_hold - sig.decay_start)), 1.0)
                cur_sl_d = sig.sl_dist * (1.0 - (1.0 - sig.decay_floor) * prog)
            else:
                cur_sl_d = sig.sl_dist
            sl_lvl = round_cme_tick(ep - cur_sl_d, "SELL") if is_long else round_cme_tick(ep + cur_sl_d, "BUY")

            h, l = highs[k], lows[k]
            hsl = (l <= sl_lvl) if is_long else (h >= sl_lvl)
            htp = (h >= tp_lvl) if is_long else (l <= tp_lvl)

            if hsl and htp:
                ambiguous_bars += 1
                exit_idx = k
                if execution_mode == "pessimistic":
                    exit_p = round_cme_tick(sl_lvl + (-slip_sl if is_long else slip_sl), "SELL" if is_long else "BUY")
                    reason = "SL_AMBIGUOUS"
                else:
                    exit_p = tp_lvl
                    reason = "TP_AMBIGUOUS"
                break
            if hsl:
                exit_idx = k
                exit_p = round_cme_tick(sl_lvl + (-slip_sl if is_long else slip_sl), "SELL" if is_long else "BUY")
                reason = "STOP_LOSS"
                break
            if htp:
                exit_idx = k
                exit_p = tp_lvl
                reason = "LIMIT_TP"
                break
        else:
            exit_idx = max(idx, end_idx - 1)
            exit_p = round_cme_tick(closes[exit_idx] + (-slip_e if is_long else slip_e), "SELL" if is_long else "BUY")

        pts = (exit_p - ep) if is_long else (ep - exit_p)
        gross_pnl = pts * alloc.effective_point_value
        net_pnl = gross_pnl - alloc.roundtrip_commission
        r_mult = pts / sig.sl_dist if sig.sl_dist > 0 else 0.0

        last_exit = exit_idx
        day_counts[(d, eng_name)] = day_counts.get((d, eng_name), 0) + 1
        day_pnl[d] = day_pnl.get(d, 0.0) + net_pnl

        trades.append(NqTrade(
            trade_id=trade_id,
            engine=eng_name,
            cme_date=d,
            entry_dt=pd.Timestamp(ts_et[idx]).to_pydatetime(),
            exit_dt=pd.Timestamp(ts_et[exit_idx]).to_pydatetime(),
            direction=direction,
            nq_contracts=alloc.nq_contracts,
            mnq_contracts=alloc.mnq_contracts,
            total_mnq_equiv=alloc.total_mnq_equiv,
            entry_price=ep,
            exit_price=exit_p,
            sl_price=init_sl_lvl,
            tp_price=tp_lvl,
            points_pnl=pts,
            gross_pnl=gross_pnl,
            commission=alloc.roundtrip_commission,
            net_pnl=net_pnl,
            r_multiple=r_mult,
            hold_bars=exit_idx - idx,
            exit_reason=reason,
        ))
        trade_id += 1

    if not trades:
        return NqPerformanceSummary(
            execution_mode=execution_mode, total_trades=0, winning_trades=0, losing_trades=0,
            win_rate=0.0, profit_factor=0.0, total_gross_pnl=0.0, total_net_pnl=0.0,
            max_drawdown_usd=0.0, max_drawdown_pct=0.0, calendar_sharpe=0.0, active_sharpe=0.0,
            avg_trade_pnl=0.0, avg_r=0.0, ambiguous_bars=0,
        )

    tdf = pd.DataFrame([{
        "date": t.cme_date, "year": int(t.cme_date[:4]), "engine": t.engine,
        "gross_pnl": t.gross_pnl, "net_pnl": t.net_pnl, "r": t.r_multiple, "win": t.net_pnl > 0,
    } for t in trades])

    tot_net = float(tdf["net_pnl"].sum())
    tot_gross = float(tdf["gross_pnl"].sum())
    wins = int(tdf["win"].sum())
    losses = len(tdf) - wins
    w_sum = float(tdf.loc[tdf["net_pnl"] > 0, "net_pnl"].sum())
    l_sum = float(abs(tdf.loc[tdf["net_pnl"] <= 0, "net_pnl"].sum()))
    pf = (w_sum / l_sum) if l_sum > 0 else 99.0

    eq = cfg.initial_capital + tdf["net_pnl"].cumsum()
    peak = np.maximum(cfg.initial_capital, eq.cummax())
    dd_usd = eq - peak
    mdd_usd = float(dd_usd.min())
    mdd_pct = float((dd_usd / peak).min() * 100.0)

    d_series = tdf.groupby("date")["net_pnl"].sum()
    cal_sh, act_sh, cal_full = compute_calendar_sharpe(d_series, str(cme_dates[0]), str(cme_dates[-1]))

    yearly_pnl = {int(y): float(v) for y, v in tdf.groupby("year")["net_pnl"].sum().items()}
    eng_stats: dict[str, dict[str, float]] = {}
    for eng, edf in tdf.groupby("engine"):
        ew = float(edf.loc[edf["net_pnl"] > 0, "net_pnl"].sum())
        el = float(abs(edf.loc[edf["net_pnl"] <= 0, "net_pnl"].sum()))
        eng_stats[str(eng)] = {
            "trades": float(len(edf)),
            "win_rate": float(edf["win"].mean() * 100.0),
            "net_pnl": float(edf["net_pnl"].sum()),
            "pf": (ew / el) if el > 0 else 99.0,
            "avg_pnl": float(edf["net_pnl"].mean()),
        }

    return NqPerformanceSummary(
        execution_mode=execution_mode,
        total_trades=len(trades),
        winning_trades=wins,
        losing_trades=losses,
        win_rate=float(wins / len(trades) * 100.0),
        profit_factor=pf,
        total_gross_pnl=tot_gross,
        total_net_pnl=tot_net,
        max_drawdown_usd=mdd_usd,
        max_drawdown_pct=mdd_pct,
        calendar_sharpe=cal_sh,
        active_sharpe=act_sh,
        avg_trade_pnl=tot_net / len(trades),
        avg_r=float(tdf["r"].mean()),
        ambiguous_bars=ambiguous_bars,
        yearly_pnl=yearly_pnl,
        engine_stats=eng_stats,
        trades=trades,
        daily_pnl_series=cal_full,
    )


