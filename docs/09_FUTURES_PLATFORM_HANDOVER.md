# v4 독립 선물 플랫폼 인수인계 & 설계 방향성 (`feat/v4-futures-platform`)

> **작성 기준일**: 2026-12-07  
> **대상 Worktree**: `D:\repo\korea-market_v4-futures` (브랜치 `feat/v4-futures-platform`, 기반 커밋 `68462ee`)  
> **이 문서의 목적**: 새 세션에서 **설계와 구현**을 시작할 때 방향성을 잃지 않고, 지금까지 검증된 안전장치·격리 원칙을 그대로 계승하면서 아키텍처 리뷰에서 드러난 실제 문제들을 해결하기 위한 인수인계 나침반입니다.  
> **핵심 원칙**: 세부 클래스 설계 및 리팩토링 구현은 새 세션에서 진행합니다. 본 문서는 **방향성·원칙·주의사항·완료 기준**을 명확히 고정합니다.

---

## 1. 현재 기준점 및 확보 자산 (`68462ee`)

이전 세션(`feat/v4-nq-futures` @ `68462ee`)까지 검증·확보된 상태는 다음과 같습니다.

- **검증 상태**:
  - `pytest -q`: **142 passed** (`tests/test_v4_unified_plugins.py` 6종 포함)
  - `python main.py nq-audit`: **ALL 10/10 NQ CONTRACTS PASSED**
  - `python main.py nq-check-live --broker mock --skip-tws`: **PASS** (exit code 0)
  - 독립 오염-차단 콜드 리뷰 (`Cold Code Reviewer Unified Plugins Round 2`): **`NO_REAL_ISSUES_FOUND`**
- **확보된 핵심 자산**:
  1. **한국 현물(`anchor_overnight`) 완전 격리**: [v4/runner.py](file:///d:/repo/korea-market_v4-futures/v4/runner.py), [v4/portfolio_coordinator.py](file:///d:/repo/korea-market_v4-futures/v4/portfolio_coordinator.py), `v4/strategy/*`, `v4/adapters/kis/*`, `v4/adapters/backtest/*`는 단 1줄도 수정되지 않았으며 선물 모듈 import 0건.
  2. **NQ 실전 3종 브로커 스왑 (`IFuturesFeedPort` + `IFuturesBrokerPort`)**: [v4/nq/ports.py](file:///d:/repo/korea-market_v4-futures/v4/nq/ports.py) & [v4/nq/factory.py](file:///d:/repo/korea-market_v4-futures/v4/nq/factory.py) 아래 `Mock`(기본 `--broker mock`), `IBKR`(`--broker ibkr`, Paper `7497` / Live `7496`), `KIS`(`--broker kis --yes`) 전환 가능.
  3. **Fail-Closed 실전 안전망**: 원격 포지션 조회 성공(`query_ok`) 확인 후 STOP 재장착/청산, STOP 취소 실패 시 충돌 시장가 청산 거부, `FILL_UNVERIFIED` 즉시 잠금·킬스위치 평탄화, STOP 주문 전 원장 선저장, 오프라인 거래소 체결 PnL 자동 복구.
  4. **1차 통합 플러그인 & 리플레이 시제품**: [v4/engine_plugin.py](file:///d:/repo/korea-market_v4-futures/v4/engine_plugin.py)(`ITradingEnginePlugin`, `SpotEnginePlugin`, `FuturesEnginePlugin`, `MultiEngineOrchestrator`), [v4/adapters/replay_futures/feed.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/replay_futures/feed.py)(`ParquetReplayFeed`), [v4/nq/models.py](file:///d:/repo/korea-market_v4-futures/v4/nq/models.py)(`FuturesContractSpec`).

---

## 2. 새 Worktree 세션의 2대 목표 (방향성)

### 목표 ①: 한국 현물의 격리/플러그인 구조를 본뜬 **한국·미국 공용 독립 선물 프로세스** 구축

한국 현물 트랙([v4/runner.py](file:///d:/repo/korea-market_v4-futures/v4/runner.py) 286줄 + [v4/portfolio_coordinator.py](file:///d:/repo/korea-market_v4-futures/v4/portfolio_coordinator.py) 214줄 + [v4/strategy/factory.py](file:///d:/repo/korea-market_v4-futures/v4/strategy/factory.py))처럼 가볍고 깔끔한 모듈 경계를 **선물 전용 독립 프로세스**로 재설계합니다.

1. **현물 프로세스 ↔ 선물 프로세스 완전 분리 원칙**:
   - 현물(한국주식 KST 주간 / 향후 미국주식)과 선물(한국 KRX 주간 / 미국 CME 야간)은 **별도 OS 프로세스**로 실행합니다.
   - `MultiEngineOrchestrator`로 현물과 선물을 한 이벤트 루프에 묶어 실매매하지 않습니다(REST TPS 지연·블로킹, 크래시 전파, global 로거 오염, `ib_insync` 루프 충돌 원천 차단). `ITradingEnginePlugin`은 프로세스 독립 실행 위에서 상태/리포트 규약으로만 활용합니다.
2. **God Class([v4/nq/live_runner.py](file:///d:/repo/korea-market_v4-futures/v4/nq/live_runner.py), 1,540줄) 책임 분해**:
   - 현재 1,540줄 단일 파일에 뭉쳐 있는 로직을 최소 3개 책임으로 분리합니다.
     - **계약/만기/세션 정책 리졸버**: CME(3번째 금요일 - 8일, `H/M/U/Z`, 18:00 ET 롤오버) vs KRX(코스피200 `101` 2번째 목요일 분기물, 미니코스피200 `105` 매월 만기, 개별주식선물, KST 주간/야간 세션). 현재 [mock_futures/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/mock_futures/broker.py)가 모든 롤오버를 `resolve_cme_front_month()`로 처리하는 한계를 제거해야 합니다.
     - **다종목·다레그 포지션 코디네이터**: 단일 `self._active_trade` 및 `nq_qty` / `mnq_qty` 2-레그 고정 모델을 버리고, `symbol -> ActivePosition` 맵 기반으로 단일 레그(한국 개별주식선물), 듀얼 레그(NQ+MNQ, 코스피200+미니), 다종목 동시 보유까지 지원하도록 재구성합니다.
     - **거래소 보호 STOP & 원격 정합성 관리기**: 진입·청산·STOP 장착/정정/재장착·크래시 복구·오프라인 체결 동기화·킬스위치 상태 머신을 독립 컴포넌트로 분리합니다.
3. **통화·시장 중립 도메인 계약 정립**:
   - `v4/nq/` 패키지 네이밍과 `NqQuadConfig.daily_loss_limit_usd`, `min_mnq_equiv`, `EngineSignal.risk_usd`, `max_mnq_equiv` 같은 미국/달러/NQ 종속 이름을 통화·시장 중립(예: `v4/futures/`, `risk_budget`, `daily_loss_limit`, `max_contracts`)으로 정리합니다.
   - 전략 로직(NQ Quad-Alpha 등)은 범용 선물 코어 위에 올라가는 **플러그인 전략 모듈**로 배치합니다.
4. **어댑터 경계 명확화 (해외선물 vs 국내선물, IBKR 일반화)**:
   - **KIS 해외선물(`OTFM*`, USD, 상품코드 `08`)**([v4/adapters/kis_futures/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/kis_futures/broker.py))과 향후 **KIS 국내선물(`TTTO*`/`CTFO*`, KRW, 상품코드 `03`)**은 프로토콜과 TR 체계가 완전히 다르므로 별도 어댑터(`v4/adapters/kis_kr_futures/`)로 분리합니다.
   - **IBKR 어댑터**([v4/adapters/ibkr/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/broker.py), [v4/adapters/ibkr/feed.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/feed.py))에 하드코딩된 `("NQ", "MNQ")`, `exchange="CME"`, `currency="USD"`, US RTH(`09:30~16:00 ET`) 워치독을 `FuturesContractSpec`/세션 정책 주입형으로 일반화해 `ES`/`MES` 등도 동일 어댑터로 돌 수 있게 만듭니다.

---

### 목표 ②: 아키텍처 리뷰에서 식별된 구체적 이슈 수정 & 백테스트↔실전 괴리율 0% 확립

1. **백테스트([v4/nq/backtester.py](file:///d:/repo/korea-market_v4-futures/v4/nq/backtester.py)) ↔ 실전 루프([v4/nq/live_runner.py](file:///d:/repo/korea-market_v4-futures/v4/nq/live_runner.py)) 청산 괴리 0% 달성 (최우선)**:
   - 현재 진입 시그널·시각·수량·진입가는 100% 일치하지만, 아래 **3대 청산 괴리**가 존재합니다.
     1. **TP 체결 차이**: `backtester.py`는 `LIMIT_TP`를 지정가(`tp_lvl`, 슬리피지 0)로 체결하는 반면, `live_runner.py`는 거래소 LIMIT TP 주문 없이 `htp` 시 `bar.close` 시장가 + 1틱 슬리피지로 청산합니다.
     2. **EOD 청산 시점 차이**: `backtester.py`는 `t_k >= eod_time` 봉의 시가(`opens[k]`), `live_runner.py`는 직전 경계봉의 종가(`bar.close`)로 청산합니다.
     3. **타임디케이 SL 미동기화**: `live_runner.py`는 `decay_start` 이후 로컬 `sl_lvl`만 축소하고, 거래소에 걸린 보호 `STOP` 주문은 초기 넓은 가격 그대로 두어 봉 내 최대 60초 갭 노출이 발생합니다.
   - **방향**:
     - 우선 동일 로컬 Parquet(2018~2023)으로 `backtester.py` vs `ParquetReplayFeed + live_runner` 간 **실제 Net PnL / Sharpe 차이**를 정량 계측합니다.
     - 거래소 실전 제약(OCO 부재, STOP 정정 가능 여부 등)과 백테스트 가정을 **단일 진실 원천(Single Source of Truth)** 으로 통일합니다.
     - `MockFuturesBrokerAdapter`의 resting STOP/LIMIT 시뮬레이션 및 `set_execution_mode("pessimistic" | "optimistic")`가 실제 백테스트 리플레이에서도 동일하게 작동하도록 연결합니다.
     - 패리티 테스트(`test_backtest_vs_event_replay_entry_parity`)를 **진입 + 청산가 + 청산사유 + Net PnL 완전 일치** 검증으로 격상하고, CLI `--engine event`에도 Sharpe/MDD/연도별/엔진별/CSV 리포트를 연결합니다.

2. **이전 아키텍처 리뷰에서 발견된 구체 버그·기술부채 해소**:
   - **`_rewarm_tracker_after_rollover()` 커스텀 트래커 덮어쓰기 수정**: 롤오버 재워밍업 시 `CausalFeatureTracker()`를 하드코딩 생성하지 않고 주입된 tracker 팩토리/리셋 메서드를 사용하도록 수정.
   - **잔존 `_ET` 및 18:00 ET 하드코딩 완전 제거**: `_reset_session_if_needed`, `_reconcile_bars_held_from_warmup`, `_reconcile_offline_closed_legs`, `_finalize_kill_switch_close`, `_close_active_trade`, `run()` 등에 남은 `_ET` / CME 18:00 가정을 계약별 `_local_tz` / 세션 캘린더 정책으로 이관.
   - **KIS 해외선물 어댑터 회계 중복 & 동기 블로킹 해소**: [v4/adapters/kis_futures/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/kis_futures/broker.py)의 ~120줄 중복 로컬 회계를 [v4/adapters/_futures_ledger.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/_futures_ledger.py)로 통합하고, `async def` 내부의 동기 `limiter.acquire_sync()` + blocking REST 호출을 `asyncio.to_thread()`로 감싸 이벤트 루프 멈춤 방지.
   - **죽은 코드 & 하드코딩 경로 정리**:
     - [v4/nq/broker.py](file:///d:/repo/korea-market_v4-futures/v4/nq/broker.py)(`FuturesBacktestBroker`)와 실제 이벤트 리플레이/Mock 브로커 간 중복을 단일 브로커 시뮬레이터로 통합.
     - 미사용 코드인 `v4/market_rules.py` 내 `FixedTickFuturesMarketRules`/`cme_nq_rules`/`cme_mnq_rules`를 실제 정책 객체로 승격시키거나 정리.
     - `v4/nq/data_loader.py:22`의 머신 종속 기본 경로(`r"d:\repo\nq-trade\data\processed"`) 제거(설정/CLI 인자 명시화).
   - **로거 전역 오염 제거**: `configure_nq_live_logging()`이 루트 로거(`logging.getLogger()`)를 덮어쓰는 대신 패키지/인스턴스 로거를 사용하도록 개선.
   - *(별도 트랙 메모 — 현물 트랙 작업 시 처리 대상)*: 향후 현물 엔진에 미국주식(`US_EQUITY`)을 붙일 때, [v4/order_executor.py](file:///d:/repo/korea-market_v4-futures/v4/order_executor.py#L261-L273) `submit_exit_order()`에 `is_entry=False, reduce_only=True`가 누락되어 [v4/risk.py](file:///d:/repo/korea-market_v4-futures/v4/risk.py#L55) 서킷브레이커가 `US_EQUITY` 매도 청산을 막는 잠재 버그가 있음. (단, **선물 플랫폼 worktree에서는 한국 현물 코어 무수정 원칙을 지킬 것**.)

---

## 3. 반드시 계승해야 할 좋았던 점 (Keep)

1. **Fail-Closed 실전 안전망 철학**:
   - 원격 잔고/미체결 조회 실패(`query_ok=False`) 시 블라인드 STOP·추정 청산 절대 금지
   - 보호 STOP 취소 확인 없이 충돌 시장가 청산 금지 (`uncancelled_symbols` 가드)
   - `FILL_UNVERIFIED` 시 즉시 진입 잠금 + 안전 평탄화
   - 거래소 STOP 전송 **이전**에 로컬 원장(`JsonPositionStore`) 선저장, 재시작 시 오프라인 체결 PnL 자동 복구
2. **Mock-First 안전 기본값**:
   - 기본 실행은 항상 로컬 시뮬레이션(`--broker mock`), IBKR Paper(`--port 7497`)와 Live(`--port 7496 --yes`)·KIS 실거래(`--broker kis --yes`) 게이트 엄격 분리.
3. **엄격한 인과성 & 자동 계약 감사**:
   - `compute_causal_features` ↔ `CausalFeatureTracker` 100% 일치 검증, `<100`-bar 휴장 스텁 제외, 장중 앵커 `NaN` 격리, 10-Invariant 자동 감사(`nq-audit`).
4. **AST 기반 계층 격리 자동 테스트**:
   - 트랙 간(현물↔선물) 및 레이어 간(러너→어댑터, 어댑터↔어댑터) 금지된 import를 테스트가 자동 차단 (`tests/test_v4_unified_plugins.py::test_architectural_isolation_invariants`).
5. **오염 차단 리뷰 루프**:
   - 구현 완료 후 별도 컨텍스트 **Cold Code Reviewer → Skeptical Bug Verifier(실제 버그 교차검증) → 최소 수정**을 `NO_REAL_ISSUES_FOUND`까지 반복.

---

## 4. 반드시 피해야 할 점 (Avoid)

1. ❌ **한국 현물(`anchor_overnight`) 코드 무허가 수정 및 현물·선물 단일 프로세스 통합 금지**:
   - [v4/runner.py](file:///d:/repo/korea-market_v4-futures/v4/runner.py), [v4/portfolio_coordinator.py](file:///d:/repo/korea-market_v4-futures/v4/portfolio_coordinator.py), `v4/strategy/*`, `v4/adapters/kis/*`, `v4/adapters/backtest/*`는 수정하지 않습니다.
2. ❌ **1,540줄 단일 러너(`live_runner.py`)에 `if is_krx:` 분기 덧대기 금지**:
   - 먼저 책임 분해(계약 리졸버 / 포지션 코디네이터 / STOP 관리기)를 설계한 뒤 한국 선물을 플러그인으로 구현합니다.
3. ❌ **"진입만 일치"하는 반쪽 백테스트↔실전 패리티 타협 금지**:
   - 청산(TP/SL/EOD/타임디케이)과 실제 체결 PnL·Sharpe까지 1:1 검증되어야 괴리율 0%로 인정합니다.
4. ❌ **쓰지 않는 추상화(Dead Code) 방치 금지**:
   - 새 인터페이스나 시뮬레이터를 만들면 반드시 프로덕션/테스트 메인 경로에 연결하고, 대체된 구 코드는 즉시 정리합니다.
5. ❌ **이종 시장 만기·프로토콜 혼용 금지**:
   - CME 만기 규칙과 KRX 만기 규칙(2번째 목요일·월물 미니), KIS 해외선물(`OTFM*`)과 KIS 국내선물(`TTTO*`/`CTFO*`)을 같은 어댑터/정규식에 섞지 않습니다.
6. ❌ **운영 제약 위반 금지**:
   - **Databento 유료 API 절대 임의 호출 금지** (반드시 로컬 Parquet만 사용, 다운로드 필요 시 사용자 사전 승인 필수).
   - **Git push 임의 실행 금지**, **리뷰어 지적 무비판 수정 금지** (반드시 회의적 검증자로 실제 버그 여부 먼저 증명).

---

## 5. 실전·모의 연동 사전 체크포인트 (운영 참고)

- **IBKR TWS 연동**: 현재 Python 3.12 환경에 `ib_async`가 미설치되어 있으므로 실연결 전 `pip install ib_async` 설치 및 CME 실시간 마켓데이터 구독·TWS Socket 포트(`7497` Paper / `7496` Live) 설정이 필요합니다.
- **벤더 데이터 괴리 점검**: 코드 패리티가 0%여도 백테스트(Databento)와 실전(IBKR)의 1분봉 경계·거래량 합산 기준 차이로 1~2틱 괴리가 발생할 수 있으므로 모의 1~2주 가동 후 감사 로그(`logs/nq_*_audit_*.jsonl`)와 실차트 대조를 권장합니다.
- **KIS 해외선물 실거래 전환 전**: `--broker kis --yes` 전환 전 실계좌에서 `OTFM1411R`/`1412R`/`3001U`/`3003U`/`3120R`/`3122R` TR 응답을 장외 1계약 지정가·즉시취소 등으로 1회 실검증해야 합니다.

---

## 6. 새 세션 시작 시 참조할 핵심 파일 & 완료 게이트

- **모범 레퍼런스 (한국 현물 격리 구조)**:
  - [v4/runner.py](file:///d:/repo/korea-market_v4-futures/v4/runner.py)
  - [v4/portfolio_coordinator.py](file:///d:/repo/korea-market_v4-futures/v4/portfolio_coordinator.py)
  - [v4/interfaces.py](file:///d:/repo/korea-market_v4-futures/v4/interfaces.py)
  - [v4/strategy/factory.py](file:///d:/repo/korea-market_v4-futures/v4/strategy/factory.py)
- **분해·개선 대상 (선물 코어)**:
  - [v4/nq/live_runner.py](file:///d:/repo/korea-market_v4-futures/v4/nq/live_runner.py)
  - [v4/nq/backtester.py](file:///d:/repo/korea-market_v4-futures/v4/nq/backtester.py)
  - [v4/nq/models.py](file:///d:/repo/korea-market_v4-futures/v4/nq/models.py)
  - [v4/nq/ports.py](file:///d:/repo/korea-market_v4-futures/v4/nq/ports.py)
  - [v4/nq/factory.py](file:///d:/repo/korea-market_v4-futures/v4/nq/factory.py)
  - [v4/adapters/replay_futures/feed.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/replay_futures/feed.py)
  - [v4/adapters/mock_futures/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/mock_futures/broker.py)
  - [v4/adapters/ibkr/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/broker.py) & [feed.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/feed.py)
  - [v4/adapters/kis_futures/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/kis_futures/broker.py)
- **완료 게이트 (Exit Criteria)**:
  1. 한국 현물 핵심 파일(`v4/runner.py`, `v4/portfolio_coordinator.py`, `v4/strategy/*`, `v4/adapters/kis/*`, `v4/adapters/backtest/*`) `git diff` 0줄 & 기존 현물 테스트 100% 통과
  2. 선물 백테스트 ↔ 이벤트 리플레이 **진입·청산·PnL 1:1 패리티** 테스트 통과
  3. 한국 선물(KRX 코스피200/미니/개별주식선물) & 미국 선물(CME NQ/MNQ/ES 등) **다중 계약·다중 전략 독립 실행** 테스트 통과
  4. 전체 `pytest` + 계약 감사 + 독립 콜드 리뷰 → 회의적 검증 루프 `NO_REAL_ISSUES_FOUND` 달성
