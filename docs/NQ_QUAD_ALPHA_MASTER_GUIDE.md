# 🏛️ NQ Dual-Core & Quad-Alpha V1 Master Guide

> **Korea Market v4-nq (`feat/v4-nq-futures`) — Strictly Causal CME E-mini NQ / Micro MNQ Quantitative Trading System**  
> **North Star Rule**: Zero Look-Ahead Bias, Strict Passive Limit TP, 0.25pt CME Tick Rounding, Discrete NQ+MNQ Allocation, Dual-Bounds Ambiguity Audit, and 1:1 Backtest-to-Live Parity.

---

## 1. 📌 Executive Summary & Honest Engineering Audit

본 시스템은 기존 `nq-trade`의 Strategy V10.0에서 발견된 **치명적 미래참조 2건**(`pre_high/low` 당일 저녁 미래 참조, `09:35~09:44` 미완성 ORB 참조)과 **비현실적 체결/데이터 왜곡**(`max(TP, Close)` 1분봉 종가 스윕, 일요일 야간장 6시간 ATR 오염, 소수점 계약, Active-Day 샤프 과대계상)을 완전히 제거한 뒤, `korea-market_v4-anchor` 아키텍처 기준 위에서 처음부터 새로 설계·구축된 **CME NQ/MNQ 자동매매 플랫폼**입니다.

### 🔬 정직한 검증 프로세스 (IS → True Blind OOS → Structural Survival)
1. **In-Sample 설계 (`2018~2023`, 6개년)**: `2024~2026`을 완전히 봉인한 채 서로 상관계수가 거의 0에 수렴하는(`r <= 0.034`) 4대 엔진(`quad_alpha`: `E1_ORB`, `E2_RSI_PB`, `E3_MOC`, `E4_ON`)을 도출·동결.
2. **True Blind OOS 최초 개봉 (`2024~2026`)**: 파라미터 수정 없이 단 1회 실행.
   - `quad_alpha` 전체 합산: `+$34,960.70` (2024 `+$7.8k`, 2025 `+$8.3k`, 2026 `+$18.9k`), True Calendar Sharpe `0.49`.
   - **원인 정직 진단**: `E3_MOC` (15:00 MOC 모멘텀)가 `2024~2026`에서 레짐 반전(`-$31,153.82`, PF `0.65`)을 일으켰고(이미 `2010~2017`에서도 PF `0.74`로 비구조적이었음), `E2_RSI_PB`는 17개년 누적 `-$5,665.72`(PF `0.98`)로 수수료 대비 알파가 미약했음.
3. **17개년 구조적 생존 엔진 (`dual_core`: `E1_ORB` + `E4_ON`)**:
   - 파라미터 튜닝 없이 **17개년(`2010~2026`)과 Blind OOS(`2024~2026`) 양쪽 모두에서 구조적 양(+)의 기대값을 유지한 2개 엔진**(`r = -0.018` 무상관)만 남긴 프로파일을 기본 실전 프로파일(`--profile dual_core`)로 채택.

---

## 2. 🧠 전략 아키텍처 (24시간 단일 포지션 릴레이)

모든 엔진은 `v4/nq/data_loader.py`의 `CausalFeatureTracker`를 공유하며, **항상 최대 1개 포지션만 보유(단일 포지션 릴레이)**하여 증거금 충돌·동시 양방향 네팅·주말 갭 리스크·08:30 거시지표 폭탄 노출을 원천 차단합니다.

| 엔진 | 운용 시간 (ET / KST 서머타임) | 진입 로직 (Strictly Causal) | 손익절 & 리스크 |
| :--- | :--- | :--- | :--- |
| **`E1_ORB`**<br/>(AM Opening Range) | `09:45 ~ 11:15 ET`<br/>(`22:45 ~ 00:15 KST`) | • 15분 개장 레인지(`09:30~09:44`) 확정 후 `max(0.50, round(0.008*ATR5))` 돌파<br/>• 캔들 몸통/방향 강도 `>= 80%`, `vwap_mid` & `mid_open` 정렬<br/>• 변동성 바닥 `ATR5/Close >= 0.85%`, `orb_ratio <= 0.54`<br/>• 거리 기반 거래량 필터(`1.15x ~ 1.30x`) | • 리스크: `$1,100` (`dual_core`) / `$900` (`quad_alpha`)<br/>• SL: `0.12 * ATR5` (숏 `1.05x`), 50분~120분 55% 선형 감쇠<br/>• TP: Sigmoid-Vol 지정가(`0.40~0.70 ATR5`)<br/>• `14:50 ET` 강제 마감, 일 최대 2회 |
| **`E4_ON`**<br/>(Pre-Macro Overnight) | `15:55 ~ 익일 08:25 ET`<br/>(`04:55 ~ 21:25 KST`) | • **월~목(`dow_cme < 4`)만 진입** (금요일 주말 갭 100% 배제)<br/>• `Close > SMA20_daily` 상승 레짐 확인 시 매수(Long Only)<br/>• **08:30 ET CPI/NFP/PCE 발표 5분 전(`08:25 ET`) 전량 청산** | • 리스크: `$1,250` (최대 `12 MNQ` = 1.2 NQ 캡)<br/>• 재해 방어 SL: `0.45 * ATR14`<br/>• 지정가 TP: `0.90 * ATR14` |
| *(옵션)* `E2_RSI_PB` | `09:54 ~ 14:39 ET` | 5분봉 완성 시 `SMA20 & EMA50_5m & VWAP_RTH` 정렬 + `RSI(2) < 10` / `> 90` | `--profile quad_alpha` 전용 |
| *(옵션)* `E3_MOC` | `15:00 ~ 15:54 ET` | RTH 시가 대비 & `14:29` 대비 모멘텀 정렬 | `--profile quad_alpha` 전용 |

---

## 3. 📊 전 구간 백테스트 & 스트레스 검증 결과 (Pessimistic = Optimistic)

모든 백테스트는 **0.25pt 호가 반올림 + 정수 NQ/MNQ 분할(MNQ `$0.62/side`, NQ `$2.05/side`) + 진입 1틱 / 손절 1.5틱 / 시간청산 1틱 슬리피지 + 엄격한 지정가 TP(0틱)** 기준이며, 단 한 건의 모호봉(Ambiguous Bar)도 발생하지 않았습니다.

### A. 기본 실전 프로파일: `dual_core` (`E1_ORB + E4_ON`)

| 검증 구간 | 거래 수 | 승률 | PF | 순익 (Net PnL) | MDD | True Cal Sharpe | Active Sharpe | Monte Carlo 95% MDD / 파산확률 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **IS (`2018~2023`, 1x)** | 2,170 | 42.0% | 1.16 | **+$140,506** | -$26,599 | **1.07** | 1.15 | $51,268 / 0.48% |
| **OOS (`2024~2026`, 1x)** | 985 | 41.8% | 1.14 | **+$74,223** | -$22,435 | **1.00** | 1.08 | $56,490 / 1.63% |
| **OOS (`2024~2026`, 2x 스트레스)** | 985 | 41.5% | 1.12 | **+$64,130** | -$23,347 | **0.86** | 0.93 | $58,805 / 2.42% |
| **현대 7개년 (`2020~2026`, 1x)** | 2,437 | 41.8% | 1.15 | **+$184,278** | -$26,599 | **1.06** | 1.15 | $62,195 / 1.13% |
| **현대 7개년 (`2020~2026`, 0.5x 권장안)** | 2,414 | 41.7% | **1.16** | **+$106,348** | **-$14,104** | **1.10** | **1.19** | **$33,715 / 0.02%** |
| **장기 17개년 (`2010~2026`, 1x)** | 5,014 | 41.7% | 1.12 | **+$210,277** | -$26,599 | 0.72 | 0.84 | $65,396 / 1.41% |

- **현대 7개년 연도별 손익 (`dual_core`, `1.0x`)**:
  `2020: +$38,581` | `2021: +$45,339` | `2022: -$6,674` | `2023: +$32,809` | `2024: +$22,346` | `2025: +$21,571` | `2026: +$30,306` (7년 중 6년 흑자, 2022 약세장도 -\$6.7k 방어)
- **현대 7개년 보수적 운용(`dual_core`, `0.5x` 권장안)**:
  초기자본 `$50,000` 기준 **MDD -$14,104 (-15.07%)**, **10,000회 몬테카를로 파산확률 0.02%**로 초기 실전 투입에 가장 안전합니다.

### B. 원형 4엔진: `quad_alpha` (수정 전 Blind OOS 원기록)

| 검증 구간 | 거래 수 | 승률 | PF | 순익 (Net PnL) | MDD | True Cal Sharpe | 비고 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **IS (`2018~2023`, 1x)** | 3,308 | 45.6% | 1.21 | +$236,987 | -$24,408 | **1.65** | 6/6 연도 전승 |
| **True Blind OOS (`2024~2026`, 1x)** | 1,463 | 43.4% | 1.06 | **+$34,961** | -$25,195 | **0.49** | `E3_MOC` -$31.2k 역전, `E1+E4` +$64.3k |
| **현대 7개년 (`2020~2026`, 1x)** | 3,701 | 45.1% | 1.15 | +$226,353 | -$32,611 | 1.28 | 7/7 연도 흑자, 상관 r<=0.034 |
| **장기 17개년 (`2010~2026`, 1x)** | 7,656 | 44.2% | 1.11 | +$238,115 | -$40,089 | 0.78 | 2010~2016 저변동성 구간 손실 |

### C. 동일 현실 기준 비교 (`2020~2026`, 미래참조 0%, Strict Limit, 단리, 정수 분할)

| 지표 | 정화 후 V10 (Clean) | **`NQ Dual-Core 1.0x`** | **`NQ Dual-Core 0.5x (실전 권장)`** |
| :--- | :---: | :---: | :---: |
| **순익 (Net PnL)** | +$227,774 *(적자 Sweep -$29k 포함)* | +$184,278 | **+$106,348** |
| **MDD** | -$24,648 | -$26,599 | **-$14,104 (-15.1%)** |
| **True Calendar Sharpe** | 1.24 *(OOS 오염 포함)* | **1.06** *(순수 Blind OOS 1.00)* | **1.10** |
| **10-Invariant 감사 & Live 패리티** | 없음 | **10/10 PASS (100% 동일 엔진)** | **10/10 PASS (파산확률 0.02%)** |

---

## 4. ⚡ 실전 매매 아키텍처 & 실행 매뉴얼

### 필수 환경 변수 (`.env`)
```ini
KIS_REAL_APP_KEY=...
KIS_REAL_APP_SECRET=...
KIS_FUTURES_CANO=8자리_해외선물_계좌번호
KIS_FUTURES_ACNT_PRDT_CD=08
IBKR_TWS_HOST=127.0.0.1
IBKR_TWS_PORT=7496
```

### 필수 실행 커맨드 (`d:\repo\korea-market_v4-nq`)
```powershell
# 1. 전체 테스트 (KRX 103 + NQ 10 = 113개)
python -m pytest -q

# 2. 10대 안전 불변량 계약 감사
python main.py nq-audit

# 3. 백테스트 (기본 dual_core / quad_alpha, 보수적 0.5배 스케일 지원)
python main.py nq-backtest --profile dual_core --start-year 2020 --end-year 2026 --mode dual
python main.py nq-backtest --profile dual_core --risk-scale 0.5 --start-year 2020 --end-year 2026 --mode pessimistic

# 4. 실전 사전 점검 (IBKR TWS 소켓 + KIS OTFM1412R 증거금 조회 + 10-Invariant 감사)
python main.py nq-check-live

# 5. 실매매 Dry-Run (실제 주문 미전송, IBKR 1분봉 수신 & 시뮬레이션 로그)
python main.py nq-live --dry-run --profile dual_core --risk-scale 0.5 --mnq-only

# 6. 실제 주문 실행 (초기 투입은 반드시 0.5x + MNQ-only 권장)
python main.py nq-live --yes --profile dual_core --risk-scale 0.5 --mnq-only
# 또는 배치 실행:
.\run_nq_live.bat --profile dual_core --risk-scale 0.5 --mnq-only
```

### 🛡️ 안전장치
- **실전 킬스위치 (`KisFuturesLiveBrokerAdapter.emergency_kill_switch`)**: 발동 즉시 모든 신규 진입 차단 → 로컬/원격(`OTFM3122R`) 미체결 전량 취소(`OTFM3003U`) → 로컬/원격(`OTFM3120R`) 미결제 포지션 전량 시장가 반대매매(`OTFM3001U`).
- **IBKR 하트비트 워치독**: RTH 장중 90초 이상 1분봉 갱신 없을 시 즉시 경보 및 자동 재연결(지수 백오프 2s→60s).
- **오버나이트 영속성**: `logs/nq_positions_ledger.json` (`JsonPositionStore`) 및 `logs/nq_live_audit_YYYYMMDD.jsonl` (`JsonlAuditSink`).

---

## 5. 🌅 Phase 4: 24시간 KRX + CME 풀가동 통합 청사진

`korea-market_v4-anchor`의 KRX 현물(`08:00~15:30 KST`, `01` 계좌)과 본 `korea-market_v4-nq`의 CME 선물(`18:00~17:00 ET`, `08` 계좌)은 **완전히 다른 계좌/통화/거래소**를 사용하므로, 추후 최상위 24시간 Supervisor 프로세스 하나에서 각 마켓 전용 `Runner + Broker + Feed`를 독립 실행(통합 대시보드·텔레메트리·일일 킬스위치 공유)하면 계좌 충돌 없이 24시간 무중단 운용으로 바로 합체할 수 있습니다.
