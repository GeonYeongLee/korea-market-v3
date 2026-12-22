# Research Results Archive

> All ad-hoc research/review scripts (`open15`, `dusk-check`, `swing-check`, `blend-check`, `anchor-review`) and their CLI subcommands were deleted after recording their quantitative findings here.
> Base dataset: **528 trading days** (`2024-10-21` ~ `2026-12-17`), post-cost, 10,000,000 KRW fixed notional unless stated otherwise. Walk-forward splits: initial **210 days** train followed by four sequential OOS folds (**80 / 80 / 80 / 78 = 318 days**). Note: `2026-11-20` had widespread missing morning quotes.

---

## 1. Prior Intraday Synthetic-Tick Screening

None of the early intraday experiments met live promotion criteria:

| Study | Key Result | Decision |
|---|---|---|
| `morning_study` | No morning-session candidate met replacement threshold. | Rejected |
| `discovery_idea` | Sequential intraday selection: LHC −4,979,088 KRW / HLC −4,982,701 KRW (incl. 1 unresolved full loss each). | Rejected |
| `discovery_data` | Best net PnL +65,193 KRW, frequency only 0.32 trades/day. | Rejected |
| `discovery_peer` | Peer-driven baseline: LHC −5,442,129 KRW (−2,947,979 KRW excluding 1 unresolved). | Rejected |
| `breadth` | Best market-breadth net PnL +69,441 KRW, frequency only 0.19 trades/day. | Rejected |
| `discovery_pm` | PM top-liquidity −1,427,494 KRW; rank 51–250 −494,129 KRW. | Rejected |

---

## 2. `open15` — Prior-Day Universe + 09:00~09:14 Synthetic-Tick Lab

- **Scope**: 44 combinations across 10 prior-day ranking criteria × 4 entry modes (09:00/09:01 market, −1.5%/−3.0% limit) plus 4 top-20 turnover gap-rebound/breakout rules.
- **528-day result**: **All 44 combinations lost money on LHC.**
- **4-fold walk-forward (318d OOS)**: 0/4 folds passed train criteria. Forced top-ranked comparison: 99 trades (0.31/day), 530 unfilled, 0 unresolved — **LHC −572,707 KRW (MDD 6.17%, Sharpe −2.38)**, **HLC −504,461 KRW (MDD 5.48%, Sharpe −2.08)**. With +1 tick each side: LHC −754,356 KRW, HLC −686,534 KRW.
- **Top-20 turnover gap rules (528d)**:
  - Down-gap rebound 09:01: 530 trades (2 unresolved), LHC −4,016,821 / HLC −4,021,675 KRW
  - Down-gap rebound 09:02: 420 trades (2 unresolved), LHC −3,598,105 / HLC −3,600,150 KRW
  - Up-gap breakout 09:02: 375 trades (0 unresolved), LHC −1,184,729 / HLC −1,186,694 KRW
  - Up-gap breakout 09:03: 282 trades (0 unresolved), LHC −982,383 / HLC −980,996 KRW
- **Decision**: Excluded from live.

---

## 3. `dusk-check` — 15:15 Entry → Next-Day Open Exit

- **Scope**: 1M KRW/stock, max 3 positions, 162 grid combinations.
- **Sequential OOS (318d)**: 407 trades (1.28/day), 0 unresolved, **+646,174 KRW, MDD 6.21%, Sharpe 0.72**.
  - Fold PnLs: **+273,338 / +715,104 / −141,272 / −200,996 KRW**.
  - Cost sensitivity: +0.1%p round-trip → **+280,015 KRW**; +0.2%p → **−85,951 KRW**.
- **Fixed `continuation_breadth` (selected ex-post)**: 407 trades, **+1,201,426 KRW, MDD 5.92%, Sharpe 1.28**; however, Folds 3–4 were negative (−141,272 / −200,996 KRW), and dropping top 10 days turned PnL negative (**−420,132 KRW**, MDD 10.88%, Sharpe −0.60).
- **Decision**: Excluded from live (fragile cost sensitivity, recent negative folds, overlaps overnight holding window with `anchor_overnight`).

---

## 4. `swing-check` — Multi-Session Swing Study

- **Fixed configs (528d)**:
  - `('breakout', 'trend', 3)`: 87 trades (0.165/day), **+2,838,603 KRW, MDD 6.22%, Sharpe 1.63**, 0 missing.
  - `('steady', 'all', 10)`: 863 trades (1.634/day), +2,528,903 KRW, **MDD 40.26%**, Sharpe 0.99, 42 missing.
  - `('liquid', 'trend', 3)`: 88 trades, +1,683,507 KRW, MDD 7.32%, Sharpe 1.12.
  - `('liquid', 'recovery', 3)`: 274 trades, +1,108,166 KRW, MDD 17.32%, Sharpe 0.46.
  - `('breakout', 'trend', 5)`: 86 trades, +1,058,127 KRW, MDD 9.22%, Sharpe 0.73.
  - `('breakout', 'recovery', 5)`: 274 trades, +867,563 KRW, MDD 17.92%, Sharpe 0.37.
- **Walk-forward OOS (318d)**: 505 trades (1.59/day), 42 missing, **+907,284 KRW, MDD 45.25%, Sharpe 0.54** (LHC=HLC); stress: +568,947 KRW, MDD 47.18%, Sharpe 0.34.
- **Decision**: Excluded from standalone live (excessive drawdown on active configs; too infrequent on conservative config).

---

## 5. `blend-check` — Isolated Swing (6M) + Dusk Overnight (4M) Split

- **Fixed 80% sizing (528d)**: **+3,303,737 KRW, MDD 4.62%, Sharpe 2.15**, 1.403 trades/day.
  - Combined stress (extra tick + 1m lag + thin-fill screen): collapsed to **+87,885 KRW, MDD 12.017%** (breaches 12.0% guard).
  - Final 78d (`2026-08-26` ~ `2026-12-17`): **−307,319 KRW** base (**−626,565 KRW** under combined stress), with 104 overnight trades active.
- **Walk-forward adaptive sizing (318d OOS, swing 80% fixed / dusk 40·60·80%)**:
  - Base: **+2,033,713 KRW, MDD 3.54%, Sharpe 2.49** (Fold 4: −237,809 KRW).
  - Combined stress (`both`, screened): **+628,851 KRW** (528d) — *note: prior index also noted +1,034,345 KRW / MDD 6.61% under alternative config; exact CSV baseline in `_legacy/reports/blend_walk/summary.csv`*.
  - Caveat: Strategy family and sizing grid were selected on the same dataset with no independent OOS period.
- **Decision**: Not deployed to live.

---

## 6. `anchor-review` & Opening-Auction Audit (`anchor_overnight`)

### Baseline Performance
- **Full 528d (`2024-10-21` ~ `2026-12-17`)**: 196 trades, **LHC = HLC exact parity**, **+3,206,849 KRW**. (Of 107 losing trades, 20 had non-negative gross price gain before costs.)
- **106-day opening-auction audit (`2026-07-15` ~ `2026-12-17`, 10M KRW)**:
  - Default: 29 trades, **+622,913 KRW, MDD 4.91%, Sharpe 1.07** (top 3 days drive ~+1.08M KRW; excluding them yields ~−460k KRW).
  - `--anchor-leader-only`: 25 trades, **+472,321 KRW, MDD 4.98%, Sharpe 0.90**.
  - Both synthetic tick paths matched identically.

### Exit Counterfactuals (90 Continuous-Quote Trades, Baseline = +719,445 KRW)
All delayed or protective exits underperformed immediate 09:00 opening-auction exit:

| Rule | Counterfactual PnL (KRW) | Delta vs Baseline (KRW) |
|---|---:|---:|
| Delay 1m | +157,587 | −561,858 |
| Delay 3m | −545,736 | −1,265,181 |
| Delay 5m | −652,908 | −1,372,353 |
| Delay 10m | −700,645 | −1,420,090 |
| Delay 15m | −1,656,876 | −2,376,321 |
| Down-gap delay 1m | +477,305 | −242,140 |
| Down-gap delay 3m | +227,940 | −491,505 |
| Down-gap delay 5m | +451,974 | −267,471 |
| Down-gap delay 10m | +227,401 | −492,044 |
| Down-gap delay 15m | +141,678 | −577,767 |
| Protective exit (LHC / HLC) | −23,072 / −679,047 | −742,517 / −1,398,492 |

### Candidate Ranking Counterfactuals (Fixed-Slot Paired Comparison)
- Pure turnover rank (`거래대금`): 37 paired trades, **−1,928,763 KRW delta** (+1,779,240 → −149,523).
- Pure bullish body return (`양봉 상승률`): 97 paired trades, **−2,674,683 KRW delta** (+57,098 → −2,617,585).

### Market / Regime Filter Counterfactuals
- `both_up_body` substitution (63 filled / 122 subs): **−1,374,718 KRW delta** (OOS −951,317 KRW).
- `not_both_up_liquid` substitution (12 filled / 74 subs): **−428,670 KRW delta** (OOS −143,000 KRW).
- Excluding `BULL_LEADER` (raw ledger, 196 trades, 107 changed): +3,206,849 → **+3,995,070 KRW (+788,221 KRW)**; recent 26 trades: +915,231 → +1,207,327 KRW (+292,096 KRW). Retained solely as opt-in `--anchor-skip-bull-leader` flag.

---

## 7. Retired Strategies (Archived Under `_legacy/`)

- **`all_weather`** (`_legacy/all_weather/`): Failed 106-day audit with **MDD 32.53~38.42%** and net losses on both synthetic paths.
- **`vcp_intraday` / `combined_vcp`** (`_legacy/vcp_intraday/`): Retired in favor of single active strategy `anchor_overnight`.

---

## 8. Key Takeaways for Live Trading

1. Keep `anchor_overnight` default `hold_minutes=0` (08:55 opening-call reservation exit).
2. Keep Anchor cross-sectional scoring intact (never substitute naive turnover or body-return ranking).
3. Do not allocate live capital to `open15`, `dusk`, `swing`, or `blend` until validated on truly independent OOS data and real order-book execution.
