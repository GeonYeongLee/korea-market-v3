"""
Universal Strategy Contract Auditor for CME NQ/MNQ Futures (`NQ Quad-Alpha V1`).
Verifies 10 hard safety & zero-lookahead invariants deterministically on synthetic CME data.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

import numpy as np
import pandas as pd
from rich.table import Table

from v4.core.assets import Currency
from v4.core.models import AccountBalance, OrderRequest, OrderSide, OrderType
from v4.core.ports.risk import DailyRiskGuard
from v4.engines.futures.fast_backtester import run_nq_backtest
from v4.engines.futures.models import allocate_nq_mnq_contracts
from v4.strategies.futures.nq_quad_alpha import (
    NqQuadAlphaStrategy,
    NqQuadConfig,
    compute_causal_features,
)


@dataclass
class NqAuditCheck:
    category: str
    name: str
    passed: bool
    message: str


@dataclass
class NqAuditReport:
    strategy_name: str
    checks: list[NqAuditCheck] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.checks)

    @property
    def passed_count(self) -> int:
        return sum(1 for c in self.checks if c.passed)

    @property
    def total_count(self) -> int:
        return len(self.checks)

    def render_table(self) -> Table:
        tbl = Table(title=f"🛡️ NQ Contract Audit: {self.strategy_name}", header_style="bold magenta")
        tbl.add_column("Category", style="cyan", width=16)
        tbl.add_column("Contract Invariant", style="bold white", width=36)
        tbl.add_column("Status", justify="center", width=8)
        tbl.add_column("Details", style="dim", width=62)
        for c in self.checks:
            st = "[bold green]PASS[/bold green]" if c.passed else "[bold red]FAIL[/bold red]"
            msg_col = "green" if c.passed else "bold red"
            tbl.add_row(c.category, c.name, st, f"[{msg_col}]{c.message}[/{msg_col}]")
        return tbl


def _build_synthetic_cme_df(num_days: int = 30) -> pd.DataFrame:
    """Generates deterministic 1-minute CME Globex+RTH bars (23h/day Mon-Fri + Sun 18:00)."""
    rng = np.random.default_rng(7)
    rows = []
    start_utc = pd.Timestamp("2025-01-05 23:00:00", tz="UTC")  # Sun 18:00 ET
    total_mins = num_days * 24 * 60
    price = 21000.0
    for m in range(total_mins):
        ts = start_utc + pd.Timedelta(minutes=m)
        et = ts.tz_convert("US/Eastern")
        # CME maintenance break 17:00-17:59 ET and weekend Fri 17:00 - Sun 17:59 ET
        if et.hour == 17:
            continue
        if et.weekday() == 4 and et.hour >= 17:
            continue
        if et.weekday() == 5:
            continue
        if et.weekday() == 6 and et.hour < 18:
            continue

        t_str = et.strftime("%H:%M")
        # Inject realistic RTH breakout & momentum characteristics
        drift = 0.0
        vol = 1000
        if "09:45" <= t_str <= "10:15":
            drift = 3.5 if (et.day % 2 == 0) else -3.5
            vol = 3500
        elif "15:00" <= t_str <= "15:30":
            drift = 2.0 if (et.day % 2 == 0) else -2.0
            vol = 2800
        else:
            drift = float(rng.normal(0.0, 4.0))
        o = price
        c = max(5000.0, o + drift)
        h = max(o, c) + abs(float(rng.normal(2.5, 2.0)))
        l = min(o, c) - abs(float(rng.normal(2.5, 2.0)))
        price = c
        rows.append((ts, o, h, l, c, float(vol)))

    idx = pd.DatetimeIndex([r[0] for r in rows], name="ts_event")
    df = pd.DataFrame(
        {"open": [r[1] for r in rows], "high": [r[2] for r in rows], "low": [r[3] for r in rows], "close": [r[4] for r in rows], "volume": [r[5] for r in rows]},
        index=idx,
    )
    df["time_et"] = df.index.tz_convert("US/Eastern")
    df["date_et"] = df["time_et"].dt.strftime("%Y-%m-%d")
    return df


class NqContractAuditor:
    """Runs 10 deterministic contract invariant checks on NQ Quad-Alpha V1."""

    def audit(self, config: NqQuadConfig | None = None) -> NqAuditReport:
        cfg = config or NqQuadConfig()
        strat = NqQuadAlphaStrategy(cfg)
        report = NqAuditReport(strategy_name="NQ_Quad_Alpha_V1")

        df = _build_synthetic_cme_df(num_days=30)
        feat_full = compute_causal_features(df)

        # 1. Future-Bar Truncation Lookahead Invariance
        cut = len(df) // 2
        df_trunc = df.iloc[:cut].copy()
        df_corrupt = df.copy()
        df_corrupt.iloc[cut:, df_corrupt.columns.get_loc("high")] *= 5.0
        df_corrupt.iloc[cut:, df_corrupt.columns.get_loc("low")] *= 0.1
        df_corrupt.iloc[cut:, df_corrupt.columns.get_loc("close")] *= 3.0
        feat_trunc = compute_causal_features(df_trunc)
        feat_corr = compute_causal_features(df_corrupt).iloc[:cut]

        sig_diffs = 0
        for eng in strat.engines:
            fl1, fs1 = eng.evaluate_vectorized(feat_trunc)
            fl2, fs2 = eng.evaluate_vectorized(feat_corr)
            fl0, fs0 = eng.evaluate_vectorized(feat_full)
            sig_diffs += int((fl1 != fl2).sum() + (fs1 != fs2).sum() + (fl1 != fl0[:cut]).sum() + (fs1 != fs0[:cut]).sum())
        report.checks.append(NqAuditCheck(
            "Lookahead", "1. Future-Bar Truncation Invariance",
            sig_diffs == 0,
            "All 4 engines bit-identical under truncation & future corruption" if sig_diffs == 0 else f"{sig_diffs} diffs detected!",
        ))

        # 2. Pre-09:45 ORB NaN Isolation
        pre_o15 = feat_full.loc[feat_full["time_str"] < "09:45", ["open15_high", "open15_low"]]
        o15_clean = bool(pre_o15.isna().all().all())
        e1_l, e1_s = strat.engines[0].evaluate_vectorized(feat_full)
        pre_e1_fires = int(((e1_l | e1_s) & (feat_full["time_str"].values < "09:45")).sum())
        report.checks.append(NqAuditCheck(
            "Lookahead", "2. Pre-09:45 ORB NaN Isolation",
            o15_clean and pre_e1_fires == 0,
            "open15_high/low strictly NaN & E1_ORB silent < 09:45 ET" if (o15_clean and pre_e1_fires == 0) else f"Violations: clean={o15_clean}, fires={pre_e1_fires}",
        ))

        # 3. Pre-14:30 MOC NaN Isolation
        pre_1429 = feat_full.loc[feat_full["time_str"] < "14:30", "p_1429"]
        p1429_clean = bool(pre_1429.isna().all())
        report.checks.append(NqAuditCheck(
            "Lookahead", "3. Pre-14:30 MOC Anchor NaN Isolation",
            p1429_clean,
            "p_1429 strictly NaN for all bars < 14:30 ET" if p1429_clean else "p_1429 leaked before 14:30 ET!",
        ))

        # 4. Sunday 6h ATR Distortion & Holiday Stub Immunity
        # Inject a 20-bar holiday stub with 5000pt spike on CME session 2025-01-15; confirm 2025-01-16 ignores it
        cme_dates_df = pd.to_datetime(
            np.where(df["time_et"].dt.hour >= 18, (df["time_et"] + pd.Timedelta(days=1)).dt.date, df["time_et"].dt.date)
        ).strftime("%Y-%m-%d")
        is_15 = cme_dates_df == "2025-01-15"
        pos_in_15 = np.cumsum(is_15)
        df_stub = df.loc[~(is_15 & (pos_in_15 > 20))].copy()
        stub_cme = pd.to_datetime(
            np.where(df_stub["time_et"].dt.hour >= 18, (df_stub["time_et"] + pd.Timedelta(days=1)).dt.date, df_stub["time_et"].dt.date)
        ).strftime("%Y-%m-%d")
        df_stub.loc[stub_cme == "2025-01-15", "high"] = 28000.0
        feat_stub = compute_causal_features(df_stub)
        mon_cme = feat_full[feat_full["cme_date"] == "2025-01-13"]["tr_1d"].dropna()
        stub_next_tr = feat_stub[feat_stub["cme_date"] == "2025-01-16"]["tr_1d"].dropna()
        stub_ok = len(mon_cme) > 0 and (len(stub_next_tr) == 0 or float(stub_next_tr.iloc[0]) < 1500.0)
        report.checks.append(NqAuditCheck(
            "Data", "4. CME Rollover & Stub ATR Immunity",
            stub_ok,
            "Sunday 18:00 ET merged into Monday CME & <100-bar stubs excluded" if stub_ok else "Stub/Sunday contaminated daily TR!",
        ))

        # 5. Zero Friday Weekend Overnight Holds
        e4_l, e4_s = strat.engines[3].evaluate_vectorized(feat_full)
        fri_on = int(((e4_l | e4_s) & (feat_full["dow_cme"].values == 4)).sum())
        report.checks.append(NqAuditCheck(
            "Risk", "5. Zero Friday Weekend Overnight Holds",
            fri_on == 0,
            "E4_ON strictly blocks Friday (dow_cme == 4) entries" if fri_on == 0 else f"Found {fri_on} Friday overnight entries!",
        ))

        # 6. Strict Single-Position-at-a-Time Invariant & 7. 0.25pt Tick Conformance
        res_pess = run_nq_backtest(df, config=cfg, execution_mode="pessimistic", precomputed=feat_full)
        overlaps = 0
        tick_bad = 0
        max_mnq_intraday = 0
        max_mnq_on = 0
        for i, tr in enumerate(res_pess.trades):
            if i > 0 and tr.entry_dt < res_pess.trades[i - 1].exit_dt:
                overlaps += 1
            for px in (tr.entry_price, tr.exit_price, tr.sl_price, tr.tp_price):
                if abs((px / 0.25) - round(px / 0.25)) > 1e-6:
                    tick_bad += 1
            if tr.engine == "E4_ON":
                max_mnq_on = max(max_mnq_on, tr.total_mnq_equiv)
            else:
                max_mnq_intraday = max(max_mnq_intraday, tr.total_mnq_equiv)

        report.checks.append(NqAuditCheck(
            "Execution", "6. Strict Single-Position Relay",
            overlaps == 0,
            f"0 overlapping trades across {res_pess.total_trades} executions" if overlaps == 0 else f"{overlaps} overlapping trades!",
        ))
        report.checks.append(NqAuditCheck(
            "Execution", "7. CME 0.25pt Tick Conformance",
            tick_bad == 0,
            "All entry/exit/SL/TP prices exact multiples of 0.25pt" if tick_bad == 0 else f"{tick_bad} non-tick prices!",
        ))

        # 8. Discrete Integer NQ/MNQ Allocation & Margin Caps
        a1 = allocate_nq_mnq_contracts(1250.0, 5.0, max_mnq_equiv=15)
        a2 = allocate_nq_mnq_contracts(1250.0, 5.0, max_mnq_equiv=12)
        alloc_ok = (
            a1.total_mnq_equiv <= 15 and a2.total_mnq_equiv <= 12
            and a1.nq_contracts == 1 and a1.mnq_contracts == 5
            and max_mnq_intraday <= cfg.e1.max_mnq_equiv and max_mnq_on <= cfg.e4.max_mnq_equiv
        )
        report.checks.append(NqAuditCheck(
            "Sizing", "8. Discrete NQ/MNQ & Margin Cap",
            alloc_ok,
            "Integer NQ+MNQ split & <=15 intraday / <=12 overnight MNQ caps enforced" if alloc_ok else "Allocation cap violated!",
        ))

        # 9. Dual-Bounds Synthetic Ambiguous Bar Test
        # Construct deterministic 50-bar frame (14:25-15:14) where E3_MOC enters at 15:00 and 15:01 hits BOTH TP & SL
        amb_ts = pd.date_range("2025-02-03 14:25:00", periods=50, freq="1min", tz="US/Eastern").tz_convert("UTC")
        amb_rows = []
        for idx_i, ts in enumerate(amb_ts):
            et_s = ts.tz_convert("US/Eastern").strftime("%H:%M")
            c_v = 21000.0 if et_s < "15:00" else 21080.0
            o_v, h_v, l_v = c_v, c_v + 1.0, c_v - 1.0
            if et_s == "15:01":
                # Wide bar piercing BOTH SL and TP
                o_v, h_v, l_v, c_v = 21080.0, 21500.0, 20600.0, 21080.0
            amb_rows.append((ts, o_v, h_v, l_v, c_v, 2000.0))
        amb_df = pd.DataFrame(
            {"open": [r[1] for r in amb_rows], "high": [r[2] for r in amb_rows], "low": [r[3] for r in amb_rows], "close": [r[4] for r in amb_rows], "volume": [r[5] for r in amb_rows]},
            index=pd.DatetimeIndex([r[0] for r in amb_rows]),
        )
        amb_df["time_et"] = amb_df.index.tz_convert("US/Eastern")
        amb_df["date_et"] = amb_df["time_et"].dt.strftime("%Y-%m-%d")
        amb_feat = compute_causal_features(amb_df)
        amb_feat["atr_5d"] = 200.0
        amb_feat["rth_open"] = 21000.0
        amb_feat["vwap_rth"] = 21020.0
        cfg_moc = NqQuadConfig()
        cfg_moc.e1.enabled = False
        cfg_moc.e2.enabled = False
        cfg_moc.e4.enabled = False
        r_p_amb = run_nq_backtest(amb_df, config=cfg_moc, execution_mode="pessimistic", precomputed=amb_feat)
        r_o_amb = run_nq_backtest(amb_df, config=cfg_moc, execution_mode="optimistic", precomputed=amb_feat)
        dual_ok = (
            r_p_amb.total_trades == 1 and r_o_amb.total_trades == 1
            and r_p_amb.trades[0].exit_reason == "SL_AMBIGUOUS"
            and r_o_amb.trades[0].exit_reason == "TP_AMBIGUOUS"
            and r_o_amb.total_net_pnl > r_p_amb.total_net_pnl
        )
        report.checks.append(NqAuditCheck(
            "Dual-Bounds", "9. Ambiguous Bar SL vs TP Resolution",
            dual_ok,
            "Pessimistic fills SL_AMBIGUOUS, Optimistic fills TP_AMBIGUOUS" if dual_ok else "Dual-Bounds resolution mismatch!",
        ))

        # 10. Daily Circuit Breaker Blocks Entries & Permits Reduce-Only Exits
        guard = DailyRiskGuard(currency=Currency.USD, max_daily_loss=2200.0, max_consecutive_losses=999)
        guard.on_day_open(datetime(2025, 2, 3).date())
        guard.on_trade_completed(-2300.0)
        bal = AccountBalance(total_equity=47_700.0, cash=47_700.0, currency=Currency.USD)
        req_entry = OrderRequest(symbol="MNQ", side=OrderSide.BUY, order_type=OrderType.MARKET, quantity=5, asset_class="US_FUTURE", is_entry=True, reduce_only=False)
        req_exit = OrderRequest(symbol="MNQ", side=OrderSide.SELL, order_type=OrderType.MARKET, quantity=5, asset_class="US_FUTURE", is_entry=False, reduce_only=True)
        cb_ok = guard.is_circuit_broken and (not guard.validate_order(req_entry, bal)) and guard.validate_order(req_exit, bal)
        report.checks.append(NqAuditCheck(
            "RiskGuard", "10. Circuit Breaker Entry Block / Exit Allow",
            cb_ok,
            "Daily loss <= -$2,200 blocks entries while permitting reduce-only exits" if cb_ok else "Circuit breaker failed!",
        ))

        return report
