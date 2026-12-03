"""
Deterministic Dual-Bounds Backtester & Rich/CSV Reporter for NQ Quad-Alpha V1.
Enforces:
- 0.25pt CME tick rounding, discrete NQ+MNQ allocation, realistic slippage & commissions.
- Strict passive limit TP (NO Bar-Close fantasy), Dual-Bounds Pessimistic vs Optimistic audit.
- True Calendar Daily Sharpe (across all business days), Yearly Breakdown, Monte Carlo (10,000 trials).
"""
from __future__ import annotations

import csv
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
from rich.console import Console
from rich.table import Table

from v4.models import ExecutionMode
from v4.nq.data_loader import BarFeatureSnapshot, compute_causal_features
from v4.nq.models import (
    NqPerformanceSummary,
    NqQuadConfig,
    NqTrade,
    allocate_nq_mnq_contracts,
    compute_calendar_sharpe,
    compute_monte_carlo,
    round_cme_tick,
)
from v4.nq.strategies.quad_alpha import NqQuadAlphaStrategy


def run_nq_backtest(
    df: pd.DataFrame,
    config: Optional[NqQuadConfig] = None,
    execution_mode: ExecutionMode = "pessimistic",
    precomputed: Optional[pd.DataFrame] = None,
) -> NqPerformanceSummary:
    """Executes deterministic 1-minute bar backtest of NQ Quad-Alpha V1."""
    cfg = config or NqQuadConfig()
    strat = NqQuadAlphaStrategy(cfg)
    feat = precomputed if precomputed is not None else compute_causal_features(df)

    opens = feat["open"].values.astype(np.float64)
    highs = feat["high"].values.astype(np.float64)
    lows = feat["low"].values.astype(np.float64)
    closes = feat["close"].values.astype(np.float64)
    cme_dates = feat["cme_date"].values
    time_strs = feat["time_str"].values
    atr_5d_arr = feat["atr_5d"].values
    atr_14d_arr = feat["atr_14d"].values
    orb_ratio_arr = (feat["open15_high"].values - feat["open15_low"].values) / np.where(atr_5d_arr > 0, atr_5d_arr, np.nan)
    vol_ratio_arr = feat["vol_ratio"].values
    ts_et = feat["time_et"].values
    n = len(feat)

    e1_l, e1_s = strat.e1.evaluate_vectorized(feat) if cfg.e1.enabled else (np.zeros(n, bool), np.zeros(n, bool))
    e2_l, e2_s = strat.e2.evaluate_vectorized(feat) if cfg.e2.enabled else (np.zeros(n, bool), np.zeros(n, bool))
    e3_l, e3_s = strat.e3.evaluate_vectorized(feat) if cfg.e3.enabled else (np.zeros(n, bool), np.zeros(n, bool))
    e4_l, e4_s = strat.e4.evaluate_vectorized(feat) if cfg.e4.enabled else (np.zeros(n, bool), np.zeros(n, bool))

    cand = np.sort(np.unique(np.concatenate([
        np.where(e1_l | e1_s)[0],
        np.where(e2_l | e2_s)[0],
        np.where(e3_l | e3_s)[0],
        np.where(e4_l | e4_s)[0],
    ])))

    slip_e = 0.25 * cfg.slippage_mult
    slip_sl = 0.375 * cfg.slippage_mult
    trades: List[NqTrade] = []
    last_exit = -1
    day_counts: Dict[Tuple[str, str], int] = {}
    day_pnl: Dict[str, float] = {}
    ambiguous_bars = 0
    trade_id = 1

    for idx in cand:
        if idx <= last_exit:
            continue
        d = str(cme_dates[idx])
        if day_pnl.get(d, 0.0) <= -cfg.daily_loss_limit_usd:
            continue

        eng_name: Optional[str] = None
        direction = 0
        if (e1_l[idx] ^ e1_s[idx]) and day_counts.get((d, strat.e1.name), 0) < cfg.e1.max_daily_trades:
            if last_exit < 0 or (idx - last_exit) >= cfg.cooldown_bars:
                eng_name = strat.e1.name
                direction = 1 if e1_l[idx] else -1
        if eng_name is None and (e2_l[idx] ^ e2_s[idx]) and day_counts.get((d, strat.e2.name), 0) < cfg.e2.max_daily_trades:
            if last_exit < 0 or (idx - last_exit) >= cfg.cooldown_bars:
                eng_name = strat.e2.name
                direction = 1 if e2_l[idx] else -1
        if eng_name is None and (e3_l[idx] ^ e3_s[idx]) and day_counts.get((d, strat.e3.name), 0) < cfg.e3.max_daily_trades:
            eng_name = strat.e3.name
            direction = 1 if e3_l[idx] else -1
        if eng_name is None and (e4_l[idx] ^ e4_s[idx]) and day_counts.get((d, strat.e4.name), 0) < cfg.e4.max_daily_trades:
            eng_name = strat.e4.name
            direction = 1 if e4_l[idx] else -1
        if eng_name is None:
            continue

        snap = BarFeatureSnapshot(
            ts_utc=pd.Timestamp(feat.index[idx]),
            time_et=pd.Timestamp(ts_et[idx]),
            cme_date=d,
            date_et=str(feat["date_et"].values[idx]),
            time_str=str(time_strs[idx]),
            dow_cme=int(feat["dow_cme"].values[idx]),
            open=opens[idx], high=highs[idx], low=lows[idx], close=closes[idx],
            volume=float(feat["volume"].values[idx]),
            tr_1d=float(feat["tr_1d"].values[idx]),
            atr_5d=float(atr_5d_arr[idx]),
            atr_14d=float(atr_14d_arr[idx]),
            sma20_d=float(feat["sma20_d"].values[idx]),
            mid_open=float(feat["mid_open"].values[idx]),
            vwap_mid=float(feat["vwap_mid"].values[idx]),
            rth_open=float(feat["rth_open"].values[idx]),
            vwap_rth=float(feat["vwap_rth"].values[idx]),
            open15_high=float(feat["open15_high"].values[idx]),
            open15_low=float(feat["open15_low"].values[idx]),
            p_1429=float(feat["p_1429"].values[idx]),
            vol_ratio=float(vol_ratio_arr[idx]),
            bull_strength=float(feat["bull_strength"].values[idx]),
            bear_strength=float(feat["bear_strength"].values[idx]),
            is_5m_close=bool(feat["is_5m_close"].values[idx]),
            rsi2_5m=float(feat["rsi2_5m"].values[idx]),
            ema50_5m=float(feat["ema50_5m"].values[idx]),
        )
        engine_map = {e.name: e for e in strat.engines}
        engine_obj = engine_map[eng_name]
        sig = engine_obj.build_params_for_bar(snap, direction)

        is_long = direction > 0
        ep = round_cme_tick(closes[idx] + (slip_e if is_long else -slip_e), "BUY" if is_long else "SELL")
        alloc = allocate_nq_mnq_contracts(
            sig.risk_usd,
            sig.sl_dist,
            max_mnq_equiv=sig.max_mnq_equiv,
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
            else:
                if d_k != d and sig.eod_time <= t_k < "16:00":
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
            elif hsl:
                exit_idx = k
                exit_p = round_cme_tick(sl_lvl + (-slip_sl if is_long else slip_sl), "SELL" if is_long else "BUY")
                reason = "STOP_LOSS"
                break
            elif htp:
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
    eng_stats: Dict[str, Dict[str, float]] = {}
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


def render_nq_report(
    pess: NqPerformanceSummary,
    opti: Optional[NqPerformanceSummary] = None,
    initial_capital: float = 50_000.0,
    console: Optional[Console] = None,
) -> None:
    out = console or Console()
    if opti is not None:
        tbl = Table(title="⚖️ NQ Quad-Alpha V1 Dual-Bounds Audit (Pessimistic vs Optimistic)", header_style="bold magenta")
        tbl.add_column("Metric", style="bold cyan")
        tbl.add_column("Pessimistic (SL First)", justify="right", style="red")
        tbl.add_column("Optimistic (TP First)", justify="right", style="green")
        tbl.add_column("Spread (Δ)", justify="right", style="yellow")
        tbl.add_row("Total Trades", f"{pess.total_trades:,}", f"{opti.total_trades:,}", f"{opti.total_trades - pess.total_trades:+d}")
        tbl.add_row("Win Rate", f"{pess.win_rate:.1f}%", f"{opti.win_rate:.1f}%", f"{opti.win_rate - pess.win_rate:+.1f}%p")
        tbl.add_row("Total Net PnL", f"${pess.total_net_pnl:+,.2f}", f"${opti.total_net_pnl:+,.2f}", f"${opti.total_net_pnl - pess.total_net_pnl:+,.2f}")
        tbl.add_row("Profit Factor", f"{pess.profit_factor:.2f}", f"{opti.profit_factor:.2f}", f"{opti.profit_factor - pess.profit_factor:+.2f}")
        tbl.add_row("Max Drawdown", f"-${abs(pess.max_drawdown_usd):,.2f}", f"-${abs(opti.max_drawdown_usd):,.2f}", f"${opti.max_drawdown_usd - pess.max_drawdown_usd:+,.2f}")
        tbl.add_row("True Calendar Sharpe", f"{pess.calendar_sharpe:.2f}", f"{opti.calendar_sharpe:.2f}", f"{opti.calendar_sharpe - pess.calendar_sharpe:+.2f}")
        tbl.add_row("Active-Day Sharpe", f"{pess.active_sharpe:.2f}", f"{opti.active_sharpe:.2f}", f"{opti.active_sharpe - pess.active_sharpe:+.2f}")
        tbl.add_row("Ambiguous Bars", f"{pess.ambiguous_bars}", f"{opti.ambiguous_bars}", "-")
        out.print(tbl)
    else:
        tbl = Table(title=f"📊 NQ Quad-Alpha V1 Summary ({pess.execution_mode.upper()})", header_style="bold cyan")
        tbl.add_column("Metric", style="bold")
        tbl.add_column("Value", justify="right")
        tbl.add_row("Trades", f"{pess.total_trades:,} ({pess.winning_trades}W / {pess.losing_trades}L)")
        tbl.add_row("Win Rate", f"{pess.win_rate:.2f}%")
        tbl.add_row("Total Net PnL", f"${pess.total_net_pnl:+,.2f}")
        tbl.add_row("Profit Factor", f"{pess.profit_factor:.2f}")
        tbl.add_row("Max Drawdown", f"-${abs(pess.max_drawdown_usd):,.2f} ({pess.max_drawdown_pct:.2f}%)")
        tbl.add_row("True Calendar Sharpe", f"{pess.calendar_sharpe:.2f}")
        tbl.add_row("Active-Day Sharpe", f"{pess.active_sharpe:.2f}")
        tbl.add_row("Avg Trade / Avg R", f"${pess.avg_trade_pnl:+,.2f} / {pess.avg_r:+.3f}R")
        out.print(tbl)

    ytbl = Table(title="📅 Yearly Net PnL Breakdown (Pessimistic)", header_style="bold green")
    ytbl.add_column("Year", justify="center", style="cyan")
    ytbl.add_column("Net PnL ($)", justify="right")
    for yr, val in sorted(pess.yearly_pnl.items()):
        col = "green" if val >= 0 else "red"
        ytbl.add_row(str(yr), f"[{col}]${val:+,.2f}[/{col}]")
    out.print(ytbl)

    etbl = Table(title="🧩 Per-Engine Contribution Breakdown", header_style="bold blue")
    etbl.add_column("Engine", style="cyan")
    etbl.add_column("Trades", justify="right")
    etbl.add_column("Win Rate", justify="right")
    etbl.add_column("PF", justify="right")
    etbl.add_column("Net PnL ($)", justify="right")
    etbl.add_column("Avg Trade ($)", justify="right")
    for eng, st in sorted(pess.engine_stats.items()):
        col = "green" if st["net_pnl"] >= 0 else "red"
        etbl.add_row(
            eng, f"{int(st['trades']):,}", f"{st['win_rate']:.1f}%",
            f"{st['pf']:.2f}", f"[{col}]${st['net_pnl']:+,.2f}[/{col}]", f"${st['avg_pnl']:+,.2f}",
        )
    out.print(etbl)

    mc = compute_monte_carlo(np.array([t.net_pnl for t in pess.trades], dtype=np.float64), initial_capital=initial_capital)
    out.print(
        f"[bold cyan]🎲 Monte Carlo (10,000 trials):[/bold cyan] "
        f"Median MDD=${abs(mc['p50_mdd']):,.0f} | 95% MDD=${abs(mc['p95_mdd']):,.0f} | "
        f"99% MDD=${abs(mc['p99_mdd']):,.0f} | Ruin Prob={mc['ruin_prob_pct']:.3f}%"
    )


def export_nq_trades_csv(trades: List[NqTrade], path: str | Path) -> Path:
    out_path = Path(path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with open(out_path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow([
            "trade_id", "engine", "cme_date", "entry_dt", "exit_dt", "side",
            "nq", "mnq", "mnq_equiv", "entry_price", "exit_price", "sl_price", "tp_price",
            "points_pnl", "gross_pnl", "commission", "net_pnl", "r_multiple", "hold_bars", "exit_reason",
        ])
        for t in trades:
            writer.writerow([
                t.trade_id, t.engine, t.cme_date, t.entry_dt.isoformat(), t.exit_dt.isoformat(),
                "LONG" if t.direction > 0 else "SHORT",
                t.nq_contracts, t.mnq_contracts, t.total_mnq_equiv,
                f"{t.entry_price:.2f}", f"{t.exit_price:.2f}", f"{t.sl_price:.2f}", f"{t.tp_price:.2f}",
                f"{t.points_pnl:.2f}", f"{t.gross_pnl:.2f}", f"{t.commission:.2f}", f"{t.net_pnl:.2f}",
                f"{t.r_multiple:.3f}", t.hold_bars, t.exit_reason,
            ])
    return out_path
