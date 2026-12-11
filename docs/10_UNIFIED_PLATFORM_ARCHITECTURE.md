# Korea Market v4 — 통합 멀티-에셋·멀티-브로커·멀티-계정 아키텍처 설계서

> **작성 기준일**: 2026-12-08  
> **대상 Worktree**: `D:\repo\korea-market_v4-futures` (`feat/v4-futures-platform`)  
> **문서 성격**: 코드 변경 전 **공용 코어·현물 표준화·선물 플랫폼·멀티 계정 격리·폴더 구조·전 API 테스트 전략**을 확정하기 위한 설계 규격서 (구현 청사진)

---

## 1. 문서 개요 및 확정 아키텍처 원칙

본 문서는 현재 실전 운용 중인 한국 현물([v4/](file:///d:/repo/korea-market_v4-futures/v4/runner.py))과 독립 선물([v4/nq/](file:///d:/repo/korea-market_v4-futures/v4/nq/live_runner.py))을 **실행 프로세스는 분리하되 공용 코어 추상화는 1벌로 공유**하는 통합 플랫폼으로 재구성하기 위한 기준 설계서입니다.

### 6대 확정 원칙

1. **프로세스 분리 + 공용 코어 공유 (Process Isolation, Shared Core)**
   - **현물 프로세스**(한국주식 / 향후 미국주식)와 **선물 프로세스**(한국 KRX 선물 / 미국 CME 선물)는 **별도 OS 프로세스**로 실행합니다. (REST TPS 간섭, 크래시 전파, 소켓/이벤트 루프 충돌 방지)
   - 대신 바닥의 **공용 코어(`v4/core/`)** — 주문/체결/시세 모델, 순수 포트(`IBrokerPort`, `IRealtimeFeedPort`, `IClock`, `IPositionStore`, `IDailyStateStore`, `IAuditSink`, `IRiskGuard`, `ISpotStrategy`, `IFuturesStrategy`), 계정 프로필(`AccountProfile`), 시장 규칙(`IMarketRules`), 레지스트리(`Registry`) — 는 100% 공유합니다.
2. **전략 무수정 OCP (Open-Closed Principle)**
   - 새로운 전략을 추가하거나 기존 전략을 수정할 때 `v4/strategies/` 아래 전략 모듈 추가 및 레지스트리 등록 1줄만으로 끝나야 하며 (`bootstrap.py` 자동 탐색), **엔진·포트·CLI 코어 코드는 0줄 수정**을 원칙으로 합니다.
3. **증권사·피드 교체성 (Pluggable Broker & Feed)**
   - KIS(국내현물 / 해외선물 / 국내선물), IBKR(미국주식 / 해외선물), 키움(Kiwoom), 메리츠(Meritz), 시뮬레이터(Sim/Replay)를 `IBrokerPort` + `IRealtimeFeedPort` + `BrokerCapabilities` 뒤로 숨겨 초반 조립(`bootstrap`)만으로 자유 교체·교차 조합합니다.
4. **멀티 계정 1급 격리 (`AccountProfile`)**
   - 원장(`positions_ledger`), 일일 상태(`daily_state`), 프로세스 락(`process.lock`), 로그, WS 체결 필터가 전역 싱글톤이 아니라 **`account_id` 단위 인스턴스**로 완전히 분리됩니다.
   - 단, KIS처럼 토큰·20 TPS 한도가 `app_key` 단위로 묶이는 벤더는 **`app_key` 해시 기반 공유 토큰 캐시 + 별도 `.lock` 사이드카 파일**로 `EGW00133`/`EGW00201` 및 Windows `WinError 32` 충돌을 원천 차단합니다.
5. **실행 순서 (선택 A: 현물 먼저 표준화 → 선물 적용)**
   - [09_FUTURES_PLATFORM_HANDOVER.md](file:///d:/repo/korea-market_v4-futures/docs/09_FUTURES_PLATFORM_HANDOVER.md)의 "현물 무수정" 제약은 사용자 명시적 승인에 따라 **Phase 0 골든 백테스트 0% diff 게이트**로 전환합니다.
   - 먼저 한국 현물을 표준 레퍼런스로 정비·검증한 뒤, 확정된 동일 공용 코어 위에 선물 플랫폼(`v4/engines/futures/`)을 올립니다.
   - *(언어 선택 기록)* Rust 전체 이식은 현재 병목(네트워크/REST TPS)과 증권사 API 유지보수 비용·전략 실험 속도 측면에서 비채택하며, 향후 대규모 파라미터 탐색 속도 병목이 실제로 발생할 때만 백테스트 핫패스를 `PyO3`로 부분 이식할 수 있도록 경계를 유지합니다.
6. **전 API 단독 테스트 가능성 & 공용 코어 100% 커버리지 (Testable by Design)**
   - 모든 증권사 REST/WS/소켓 API는 실네트워크·실거래 없이 단독 오프라인 테스트가 가능하도록 Transport/Session DI 경계와 녹화 픽스처를 강제합니다.
   - `v4/core/` 공용 코어의 모든 실행 코드는 외부 의존성(네트워크·실시계·파일 I/O 구현·전역 `os.environ`·전역 싱글톤·`core.*` 구 초기화)을 배제해 **단독 단위 테스트만으로 라인·브랜치 커버리지 100%**를 달성·강제합니다.

---

## 2. 현재 코드베이스 진단 — 해소 대상 결함 및 결합점

### 2.1 멀티 계정·미국주식·선물 감사에서 확인된 구체 결함 7건

| # | 결함 / 버그 | 확인 위치 (파일 · 라인) | 실전·확장 리스크 |
|---|---|---|---|
| **1** | **KIS WS 체결 통보 `account_no` 미필터링** | [feed_parser.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/kis/feed_parser.py#L147-L165), [broker_state.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/kis/broker_state.py#L260-L297) | `H0STCNI0`/`H0STCNI9`에서 10자리(`CANO+PRDT_CD`)를 파싱만 하고 필터링하지 않으며, `<14` 필드 폴백(`L158-L165`)이 `CUST_ID`(`fields[0]`)를 `account_no`로 오인해 멀티 계정 체결이 혼입됨 |
| **2** | **전역 싱글톤 상태 오염** | [settings.py](file:///d:/repo/korea-market_v4-futures/config/settings.py#L228), [rate_limiter.py](file:///d:/repo/korea-market_v4-futures/core/rate_limiter.py#L96), [telemetry.py](file:///d:/repo/korea-market_v4-futures/core/telemetry.py#L282), [live_cli.py](file:///d:/repo/korea-market_v4-futures/v4/live_cli.py#L92), [L109](file:///d:/repo/korea-market_v4-futures/v4/live_cli.py#L109), [L160](file:///d:/repo/korea-market_v4-futures/v4/live_cli.py#L160) | `settings.switch_env()`가 전역 인스턴스를 변조하고, `RateLimiter`가 `env`당 1개로 공유되며, 원장(`positions_ledger.json`)·감사 로그(`v4_audit_live_*.jsonl`) 파일명이 단일 경로로 고정됨 |
| **3** | **IBKR 멀티 계정 미지원 & 포트/ID 하드코딩** | [ibkr/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/broker.py#L101-L115), [L146](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/broker.py#L146), [L244-L385](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/broker.py#L244-L385), [L539-L657](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/broker.py#L539-L657), [ibkr/feed.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/feed.py#L84-L99), [nq/factory.py](file:///d:/repo/korea-market_v4-futures/v4/nq/factory.py#L54), [L192](file:///d:/repo/korea-market_v4-futures/v4/nq/factory.py#L192), [nq/cli.py](file:///d:/repo/korea-market_v4-futures/v4/nq/cli.py#L98) | `account` 파라미터 자체가 없어 주문 계좌 지정 및 포지션/미체결/체결/킬스위치 계좌 필터링 불가. `client_id=11/12` 고정 및 `port == 7497` Paper 판별(IB Gateway `4002`/`4001` 오동작) |
| **4** | **`US_EQUITY` 서킷브레이커 청산 차단 버그 & 자산군 누락** | [order_executor.py](file:///d:/repo/korea-market_v4-futures/v4/order_executor.py#L261-L274), [risk.py](file:///d:/repo/korea-market_v4-futures/v4/risk.py#L52-L57), [market_rules.py](file:///d:/repo/korea-market_v4-futures/v4/market_rules.py#L18-L20) | `submit_exit_order()`에 `is_entry=False, reduce_only=True`가 누락되어 서킷브레이커 발동 시 `KR_EQUITY` 외 자산(`US_EQUITY` 등)의 손절·청산 주문이 거부됨. `AssetClass`에도 `US_EQUITY`/`KR_FUTURE` 미정의 |
| **5** | **`TickEvent` KIS TR-ID 결합 & `is_nxt` 포트 누수** | [market_models.py](file:///d:/repo/korea-market_v4-futures/v4/market_models.py#L167-L203), [interfaces.py](file:///d:/repo/korea-market_v4-futures/v4/interfaces.py#L91) | `TickEvent.day_low`가 `tr_id == "H0STCNT0"`에 의존해 타 증권사 틱이 `0.0`이 될 수 있고, `IRealtimeFeedPort.subscribe()`에 한국 전용 `is_nxt`가 노출되어 있음 |
| **6** | **선물 만기 2030년 버그 & 호가 반올림 방향 충돌** | [nq/live_runner.py](file:///d:/repo/korea-market_v4-futures/v4/nq/live_runner.py#L70), [market_rules.py](file:///d:/repo/korea-market_v4-futures/v4/market_rules.py#L109), [nq/models.py](file:///d:/repo/korea-market_v4-futures/v4/nq/models.py#L37) | `_symbol_to_contract_month`가 `2020 + int(y_str)`로 2030년 이후 깨지며, 미사용 `FixedTickFuturesMarketRules.round_price`는 `BUY->floor`인데 `round_futures_tick`은 `BUY->ceil`로 정반대 |
| **7** | **선물 원장 동일 방향 포지션 덮어쓰기 버그** | [_futures_ledger.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/_futures_ledger.py#L162), [kis_futures/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/kis_futures/broker.py#L593) | 동일 방향 추가 진입 체결 시 평균단가/수량을 합산하지 않고 `positions[symbol] = Position(...)`로 덮어씀 |

### 2.2 현물·선물 엔진의 전략/브로커 결합도 요약

| 구분 | 전략 OCP 결합 지점 | 브로커/피드 스왑 결합 지점 |
|---|---|---|
| **현물 (`v4/`)** | • [main.py](file:///d:/repo/korea-market_v4-futures/main.py#L138-L186), [v4/strategy/factory.py](file:///d:/repo/korea-market_v4-futures/v4/strategy/factory.py#L22-L121): 3개 프로필 하드코딩<br>• [v4/cli.py](file:///d:/repo/korea-market_v4-futures/v4/cli.py#L54-L83), [v4/live_cli.py](file:///d:/repo/korea-market_v4-futures/v4/live_cli.py#L101-L174): `allow_overnight == screener` 이분법 및 `aw.scanner` 속성 직접 참조<br>• [v4/event_handlers.py](file:///d:/repo/korea-market_v4-futures/v4/event_handlers.py#L120-L291), [v4/strategy/composite.py](file:///d:/repo/korea-market_v4-futures/v4/strategy/composite.py#L81-L92): `09:00:15`/`15:30:05`, `HARD_TIMEOUT_1521`, 미선언 덕타이핑(`check_live_tick_mae`, `select_from_screener`, `evaluate_screener_entry`, `apply_fill_targets`, `resolve_slot_notional`), Bar0→Phase2 로직 내장<br>• [v4/order_executor.py](file:///d:/repo/korea-market_v4-futures/v4/order_executor.py#L96-L263), [v4/portfolio_coordinator.py](file:///d:/repo/korea-market_v4-futures/v4/portfolio_coordinator.py#L71-L111), [v4/adapters/backtest/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/backtest/broker.py#L187-L212): `BUY=진입/SELL=청산` 롱온리 고정 (`OrderEvent`에 `is_entry`/`reduce_only` 부재) | • [v4/live_cli.py](file:///d:/repo/korea-market_v4-futures/v4/live_cli.py#L20-L146): KIS 어댑터 6종 직접 import, `broker._positions`/`_pending_orders` 직접 접근, `--broker` 미지원<br>• [v4/runner.py](file:///d:/repo/korea-market_v4-futures/v4/runner.py#L135-L250), [v4/candidate_gate.py](file:///d:/repo/korea-market_v4-futures/v4/candidate_gate.py#L25-L144), [v4/strategy/anchor_exit.py](file:///d:/repo/korea-market_v4-futures/v4/strategy/anchor_exit.py#L92): `is_nxt`/`is_nxt_eligible` 및 HTS `rest_call_count`/`compute_min_cycle_sec` 덕타이핑<br>• [v4/interfaces.py](file:///d:/repo/korea-market_v4-futures/v4/interfaces.py#L121-L169): `IBrokerPort`에 `start/stop/reconcile/kill_switch/capabilities` 부재 |
| **선물 (`v4/nq/`)** | • [v4/nq/ports.py](file:///d:/repo/korea-market_v4-futures/v4/nq/ports.py#L153-L176): `IFuturesStrategy`에 청산/사이징/상태 직렬화 없음<br>• [v4/nq/live_runner.py](file:///d:/repo/korea-market_v4-futures/v4/nq/live_runner.py#L109-L1266): 1,540줄 단일 클래스에 TP/SL/타임디케이/EOD/2-레그(`nq_qty`/`mnq_qty`)/단일 포지션(`_active_trade`) 고정<br>• [v4/nq/backtester.py](file:///d:/repo/korea-market_v4-futures/v4/nq/backtester.py#L44-L199): `evaluate_bar()` 우회 및 청산 규칙 중복 → 실전 루프와 TP/EOD/타임디케이 3대 청산 괴리<br>• [audit/nq_verifier.py](file:///d:/repo/korea-market_v4-futures/audit/nq_verifier.py#L112-L292): `NqQuadAlphaStrategy` 내부 속성 및 `run_nq_backtest` 직접 검증 | • [v4/nq/ports.py](file:///d:/repo/korea-market_v4-futures/v4/nq/ports.py#L35-L151): 동기 원격 조회 메서드, `modify_order`/`capabilities` 부재, IBKR 문법(`duration_str="35 D"`) 및 `contract_month` 변조<br>• [v4/nq/live_runner.py](file:///d:/repo/korea-market_v4-futures/v4/nq/live_runner.py#L48-L1255): `isinstance(..., JsonPositionStore)`(`L307`), 롤오버 시 커스텀 트래커 덮어쓰기(`L736`), `bar.source == "IBKR_BACKFILL"`(`L1164`), `_ET`/18:00 ET 하드코딩(`L48, L420, L1255` 등)<br>• [ibkr/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/ibkr/broker.py#L46) & [kis_futures/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/kis_futures/broker.py#L255) & [mock_futures/broker.py](file:///d:/repo/korea-market_v4-futures/v4/adapters/mock_futures/broker.py#L106): NQ/MNQ/CME/USD 및 CME-only 롤오버 하드코딩<br>• [v4/nq/factory.py](file:///d:/repo/korea-market_v4-futures/v4/nq/factory.py#L39-L91), [v4/nq/cli.py](file:///d:/repo/korea-market_v4-futures/v4/nq/cli.py#L92-L103), [check_nq_live_readiness.py](file:///d:/repo/korea-market_v4-futures/check_nq_live_readiness.py#L16-L106): `if/elif` 분기 및 live 피드 IBKR 고정 |

---

## 3. 타겟 폴더 구조 & AST 의존성 격리 규칙

### 3.1 목표 디렉토리 트리

```text
korea-market_v4-futures/
├── main.py                              # 얇은 엔트리포인트 (기존 CLI 별칭 유지 + v4.app.bootstrap 위임)
├── config/
│   ├── accounts.example.toml            # 멀티 계정 설정 템플릿 (표준 라이브러리 tomllib 사용, 무의존)
│   ├── loader.py                        # AccountProfile 로더 (TOML + 레거시 KIS_* env 폴백)
│   └── settings.py                      # 하위 호환 래퍼 (Phase 3 종료 시 축소/제거)
├── core/                                # 구 유틸/KIS 모듈 (Phase 1~3에서 v4/core 및 adapters로 이관 후 축소)
│   ├── __init__.py                      # Phase 1에서 즉시 eager import 제거 (지연/빈 초기화)
│   ├── krx_ticks.py                     # v4.core.rules.kr_equity로의 단방향 shim (Phase 3 종료 시 정리)
│   ├── krx_symbols.py                   # Phase 2에서 settings.data_dir 제거 & adapters/common 이관 (단방향 shim 후 정리)
│   └── ...                              # auth/rate_limiter/rest_client/telemetry/telemetry_writer는 adapters/kis로 이관
├── audit/                               # 전략/엔진 계약 감사기 (v4/core/ports/strategy.py + Registry 기반)
├── tests/                               # 계층별 단독·계약·골든 패리티·아키텍처 테스트
│   ├── conftest.py                      # tests/unit/core/** 전역 telemetry 격리 보장
│   ├── unit/
│   │   ├── core/                        # v4/core/** 1:1 단독 테스트 (100% line + branch 강제)
│   │   ├── engines/
│   │   │   ├── spot/                    # Fake Port 주입 현물 엔진 단독 테스트
│   │   │   └── futures/                 # Fake Port 주입 선물 엔진 단독 테스트
│   │   ├── strategies/                  # 전략별 신호·청산·인과성 단독 테스트
│   │   └── adapters/                    # 증권사 API 엔드포인트별 단독 테스트 (Fake Transport/Session)
│   │       ├── kis/
│   │       ├── ibkr/
│   │       ├── kiwoom/
│   │       └── meritz/
│   ├── contracts/                       # 범용 포트 계약 테스트 (전 브로커·피드 파라미터라이즈)
│   ├── architecture/                    # AST 계층 격리·단방향 shim·300줄 SRP 검증
│   ├── golden/                          # 현물 골든 0% diff & 선물 백테스트↔리플레이 1:1 패리티
│   └── fixtures/                        # 민감정보 마스킹된 증권사별 실제 REST/WS 응답 픽스처
│       ├── kis/
│       ├── ibkr/
│       ├── kiwoom/
│       └── meritz/
├── runtime/                             # gitignored 런타임 산출물
│   ├── _shared/                         # app_key/계좌/엔드포인트 단위 공유 자원 & OS 락 사이드카
│   │   ├── kis_token_{env}_{keyhash}.json
│   │   ├── kis_token_{env}_{keyhash}.lock
│   │   ├── acct_{hash}.lock             # 교차 프로필 (broker_type, account_no, account_prdt_cd) OS 배타 락
│   │   └── ibkr_{hash}.lock             # 교차 프로필 IBKR (host, port, client_id) / (feed_*) OS 배타 락
│   └── {account_id}/                    # account_id별 완전 격리 (원장·상태·락·로그)
│       ├── process.lock                 # account_id별 OS 배타적 프로세스 락 (중복 실행 차단)
│       ├── positions_ledger.json
│       ├── order_intents.json           # 미체결 주문별 is_entry/reduce_only/strategy_id 영속화
│       ├── daily_state.json
│       └── logs/
└── v4/
    ├── __init__.py                      # Phase 1에서 eager re-export 제거 (PEP 562 지연 조회 후 Phase 3 정리)
    ├── core/                            # [Layer 1] 현물·선물 100% 공용 순수 코어 (파일 I/O·네트워크·시계 0건)
    │   ├── accounts.py                  # AccountProfile, 포트/환경 교차검증, 순수 락 키/경로 파생 (OS 파일락 I/O 없음)
    │   ├── assets.py                    # AssetClass(4종), Currency, RoundingMode(3종), InstrumentSpec
    │   ├── models/
    │   │   ├── market.py                # MinuteBar, TickEvent(중립), BarCloseEvent(is_backfill), MarketEvent
    │   │   ├── order.py                 # OrderRequest(oco_group), OrderEvent(is_entry/reduce_only), ExitSignal(side), Entry/ExitIntent, HoldAction, UpdateStopAction, FuturesContext
    │   │   └── portfolio.py             # Position, TradeGroup(leg_contracts), AccountBalance, TradeRecord, RemotePositionSummary
    │   ├── ports/
    │   │   ├── broker.py                # IBrokerPort (Sync 상태 + Async 원격 I/O), BrokerCapabilities
    │   │   ├── feed.py                  # IRealtimeFeedPort, IContractRollableFeed, IMarketDataPort, IScreenerPort, IConditionSearchPort
    │   │   ├── strategy.py              # ISpotStrategy(reset_for_audit), SpotStrategyBlueprint, IScanner/IEntry/IExitComponent(compute_target_price), IFuturesStrategy, IVectorizedFuturesStrategy(prepare_features/evaluate_vectorized), IFuturesFeatureTracker, IFuturesSizer
    │   │   ├── clock.py                 # IClock
    │   │   ├── risk.py                  # IRiskGuard, DailyRiskGuard (순수 상태머신, 명시적 currency/limit)
    │   │   ├── store.py                 # IPositionStore, IDailyStateStore ABC만 정의 (구현체는 adapters/common/store.py)
    │   │   ├── audit.py                 # IAuditSink ABC + NullAuditSink만 정의 (구현체는 adapters/common/audit.py)
    │   │   └── plugin.py                # ITradingEnginePlugin ABC
    │   ├── rules/
    │   │   ├── base.py                  # IMarketRules, IContractPolicy, SessionSchedule
    │   │   ├── kr_equity.py             # KrxEquityMarketRules, get_krx_tick_size/round_to_krx_tick, shift_from_0900
    │   │   ├── us_equity.py             # UsEquityMarketRules (Rule 612, SEC/FINRA, DST)
    │   │   ├── cme_futures.py           # CmeFuturesPolicy (NQ/MNQ/ES/MES)
    │   │   └── kr_futures.py            # KrxIndexFuturesPolicy (101/105), KrxStockFuturesPolicy
    │   └── registry.py                  # StrategyRegistry, BrokerRegistry, FeedRegistry
    ├── engines/                         # [Layer 2] 도메인 실행 엔진 (상호 import 금지, strategies/adapters 금지)
    │   ├── spot/                        # 현물 프로세스 엔진 (KR_EQUITY / US_EQUITY 공용)
    │   │   ├── composite.py             # CompositeSpotStrategy (SpotStrategyBlueprint -> ISpotStrategy 조립)
    │   │   ├── runner.py                # SpotTradingRunner (통합 이벤트 루프)
    │   │   ├── coordinator.py           # SpotPortfolioCoordinator, ScopedBrokerAdapter
    │   │   ├── order_executor.py        # 양방향/멀티에셋 안전 OrderExecutor (OrderEvent.is_entry/reduce_only 기반)
    │   │   ├── event_handlers.py        # 스케줄·라이프사이클 훅 기반 이벤트 처리
    │   │   ├── candidate_gate.py
    │   │   └── forming_bar.py
    │   └── futures/                     # 선물 프로세스 엔진 (KR_FUTURE / US_FUTURE 공용)
    │       ├── runner.py                # FuturesTradingRunner (on_execution_event 큐 드레인 + --engine event 단일 루프)
    │       ├── fast_backtester.py       # 선택적 고속 배치 백테스터 (--engine fast, BrokerCapabilities 공유 & event 1:1 패리티 게이트)
    │       ├── coordinator.py           # FuturesPositionCoordinator (TradeGroup 다레그 + 동일종목 단일전략 락)
    │       ├── execution_guard.py       # Fail-Closed 거래소 STOP·정정·재장착·원격정합·킬스위치
    │       ├── contract_resolver.py     # 정책 주입형 만기·롤오버·세션·계약 고정 리졸버
    │       └── sizers.py                # RiskBasedSizer, MultiLegSizer, FixedQtySizer
    ├── strategies/                      # [Layer 3-A] 전략 플러그인 (engines/adapters/app import 절대 금지)
    │   ├── spot/
    │   │   ├── kr_all_weather/          # scanner.py, entry.py, exit.py, __init__.py(@register_strategy -> SpotStrategyBlueprint)
    │   │   ├── kr_anchor_overnight/     # scanner.py, entry.py, exit.py, __init__.py(@register_strategy -> SpotStrategyBlueprint)
    │   │   └── us_.../                   # 향후 미국주식 전략 추가 위치
    │   └── futures/
    │       ├── nq_quad_alpha/           # features.py(순수 CausalFeatureTracker), quad_alpha.py, am_orb.py, ...
    │       └── kr_.../                   # 향후 한국선물 전략 추가 위치
    ├── adapters/                        # [Layer 3-B] 증권사/시뮬레이터/영속화 어댑터 (벤더 간 상호 import 금지)
    │   ├── common/                      # _broker_common.py, _futures_ledger.py, _symbol_filter.py, transport.py, store.py(JsonPositionStore/JsonDailyStateStore), audit.py(JsonlAuditSink), atomic_io.py
    │   ├── sim/
    │   │   ├── spot/                    # 기존 v4/adapters/backtest/* (parquet, clock, broker, feed, screener)
    │   │   └── futures/                 # ParquetReplayFeed, data_loader(Parquet I/O), MockFuturesBroker (on_bar STOP/LIMIT + BrokerCapabilities)
    │   ├── kis/
    │   │   ├── transport.py             # app_key 격리 async TokenManager(.lock 사이드카) / RateLimiter, thread-local RequestsHttpTransport(async)
    │   │   ├── kr_spot/                 # 국내현물 REST/WS (H0UNCNT0/H0STCNT0/H0STCNI0, condition_search, venue)
    │   │   ├── us_futures/              # 해외선물 (OTFM*, USD, 08)
    │   │   └── kr_futures/              # 향후 국내선물 (TTTO*/CTFO*, KRW, 03)
    │   ├── ibkr/
    │   │   ├── session.py               # IIbClient DI + 참조 카운팅 공유 IbkrSession (account/client_id 격리)
    │   │   ├── futures.py               # InstrumentSpec 주입형 범용 IBKR 선물 브로커/피드
    │   │   └── us_spot.py               # 향후 IBKR 미국주식 브로커/피드
    │   ├── kiwoom/                      # 향후 키움 증권사 어댑터
    │   └── meritz/                      # 향후 메리츠 증권사 어댑터
    └── app/                             # [Layer 4] Composition Root & CLI (유일하게 전 계층 조립)
        ├── bootstrap.py                 # pkgutil 자동 탐색 + AccountProfile 로드 + OS process.lock 획득 + 레지스트리 조립
        ├── cli_spot.py                  # 현물 프로세스 CLI (backtest, live, audit, check-live, pack-data)
        ├── cli_futures.py               # 선물 프로세스 CLI (nq-backtest/futures-backtest 등)
        ├── plugins.py                   # SpotEnginePlugin, FuturesEnginePlugin, MultiEngineOrchestrator
        ├── preflight.py                 # 통합 check-live / nq-check-live 사전 점검 & --probe-order
        └── reporting.py                 # 공용 리포트·Sharpe·CSV 출력 (engine/metrics.py, trade_reporter.py 통합)
```

### 3.2 설계 의도 및 전환기 Shim / `core/` 이관 규칙

- **왜 `JsonPositionStore`/`JsonDailyStateStore`/`JsonlAuditSink`를 `adapters/common/`으로 내리는가**:
  - `v4/core/`는 파일 핸들·`os.replace`·예외 방어 분기 없는 **순수 도메인/포트 계층**으로 남겨야 레이어 순수성과 **라인·브랜치 100% 커버리지**가 억지 monkeypatch 없이 자연스럽게 달성됩니다.
- **왜 전략 ABC + `SpotStrategyBlueprint`를 `v4/core/ports/strategy.py`에 두는가**:
  - 전략 패키지는 `v4/strategies/`에서 `SpotStrategyBlueprint` 또는 `IFuturesStrategy`를 반환해 `@StrategyRegistry.register`에 등록만 하고, 실제 `CompositeSpotStrategy` 조립은 `v4/engines/spot/composite.py`가 수행합니다. 덕분에 **`v4/strategies/**`는 `v4/engines/**`를 단 1줄도 import하지 않는 엄격한 DAG**를 유지합니다.
- **기존 `core/__init__.py`, `v4/__init__.py` & 순수 틱 유틸 이관**:
  - 현재 `core/__init__.py`가 `auth`/`rest_client`/`krx_symbols`/`telemetry`(`async_writer` 스레드 생성)를 즉시 import하고 `v4/__init__.py`가 구 모델을 즉시 import하므로, Phase 1에서 **두 `__init__.py`의 eager import를 제거(PEP 562 `__getattr__` 또는 빈 init)** 하고 순수 KRX 틱 계산(`get_krx_tick_size`, `round_to_krx_tick`)은 `v4/core/rules/kr_equity.py`로 내재화합니다.
- **전환기 단방향 Shim 및 레거시 호환 래퍼 규칙**:
  - `v4/interfaces.py`, `v4/risk.py`, `v4/market_models.py`, `v4/models.py`, `core/auth.py`, `core/krx_ticks.py` 등 구 경로는 **구 경로 → 신규 `v4/core/**` 방향 단방향만 허용**합니다.
  - 특히 Phase 1에서 `v4/core/ports/*`와 `v4/core/ports/risk.py`를 엄격한 신규 계약으로 신설할 때, 기존 현물 5개 브로커·선물 3개 브로커·14개 `DailyRiskGuard()` 호출부와 `feed.subscribe(..., is_nxt=...)` 호출부가 Phase 2/3 이관 전까지 깨지지 않도록 **`v4/interfaces.py`, `v4/risk.py`, `v4/market_models.py`는 Phase 1~2/3 동안 레거시 호환 래퍼(구 `@abstractmethod`/기본 `500_000`/`is_nxt=None` 유지)로 존치**하고, Phase 2(현물)와 Phase 3(선물) 이관 완료 시 각 트랙을 `v4/core/ports/*`로 전환한 뒤 Phase 3 완료 게이트에서 모든 레거시 래퍼·shim을 일괄 삭제합니다.

### 3.3 기존 파일 → 신규 경로 마이그레이션 매핑표

| 현재 경로 | 목표 경로 | 마이그레이션 Phase | 비고 |
|---|---|---|---|
| `v4/__init__.py`, `core/__init__.py` | 지연/빈 `__init__.py` (eager side-effect 제거) | Phase 1 | `v4/core/**` 순수성 보장 |
| `v4/interfaces.py`, `v4/ports_ext.py` | `v4/core/ports/*.py` | Phase 1 (코어 신설) / Phase 2~3 (래퍼 전환·삭제) | 구 `v4/interfaces.py`는 Phase 2(현물)·Phase 3(선물) 이관 전까지 레거시 호환 래퍼 유지 후 Phase 3 종료 시 삭제 |
| `v4/models.py`, `v4/market_models.py`, `v4/order_models.py` | `v4/core/models/*.py` | Phase 1 (코어) / Phase 2 (래퍼 정리) | 코어는 Phase 1부터 중립; `v4/market_models.py` 레거시 래퍼는 Phase 2까지 호환 유지 |
| `v4/market_rules.py`, `core/krx_ticks.py` | `v4/core/rules/*.py`, `v4/core/assets.py` | Phase 1 | `AssetClass` 4종, `RoundingMode` 3종, 순수 틱 수학 내재화 |
| `v4/risk.py` | `v4/core/ports/risk.py` | Phase 1 (코어 신설) / Phase 2~3 (래퍼 전환·삭제) | `v4/core/ports/risk.py`는 명시적 `currency`/`limit` 필수; 구 `v4/risk.py`는 Phase 2/3 전까지 `500_000`/`for_strategy()` 호환 래퍼 유지 |
| `core/auth.py`, `core/rate_limiter.py`, `core/rest_client.py` | `v4/adapters/kis/transport.py`, `v4/adapters/kis/rest_client.py` | Phase 2~3 | `async TokenManager` + `IHttpTransport` 기반 `KisRestClient` 전환 (`asyncio.to_thread` 래퍼 제거) |
| `core/telemetry.py`, `core/telemetry_writer.py` | `v4/adapters/kis/telemetry.py` + `IAuditSink` 정렬 | Phase 2 | 전역 싱글톤·루트 로거 오염 제거, 지연 시작 writer & `account_id`별 `log_dir` 격리 |
| `core/krx_symbols.py`, `core/dynamic_features.py`, `core/logging.py` | `v4/adapters/common/{krx_symbols,dynamic_features}.py`, `v4/app/logging.py` (Phase 2~3 `core/` shim 유지 후 정리) | Phase 2 | `krx_symbols.py`의 `from config.settings import settings` 제거(명시적 `data_dir: Optional[Path] = None`), `dynamic_features`/`logging` 이관 |
| `v4/position_store.py`, `v4/audit_sink.py` | `v4/core/ports/{store,audit}.py`(ABC) + `v4/adapters/common/{store,audit,atomic_io}.py` | Phase 1 | `IDailyStateStore` 추가, `JsonPositionStore(default_tz: Optional[ZoneInfo] = None)` opt-in, `PID+ns` + `fsync` 원자적 저장 |
| `v4/adapters/_broker_common.py`, `_futures_ledger.py`, `_symbol_filter.py` | `v4/adapters/common/` | Phase 1~2 | `_futures_ledger.py:162` 피라미딩 버그 수정 및 `price_group` 기반 MTM 전파(`("NQ", "MNQ")` 하드코딩 제거) |
| `v4/runner.py`, `v4/portfolio_coordinator.py`, `v4/order_executor.py`, `v4/event_handlers.py`, `v4/candidate_gate.py`, `v4/forming_bar.py` | `v4/engines/spot/*.py` | Phase 2 | KIS/All-Weather/롱온리 하드코딩 제거 (`OrderEvent.is_entry`) |
| `v4/strategy/{composite,scanner,entry,exit,anchor_*}.py` | `v4/engines/spot/composite.py` + `v4/strategies/spot/*` | Phase 2 | `SpotStrategyBlueprint` + `@StrategyRegistry.register` |
| `v4/adapters/kis/*`, `v4/adapters/backtest/*` | `v4/adapters/kis/kr_spot/*`, `v4/adapters/sim/spot/*` | Phase 2 | WS 10자리 `account_no` 필터링 & `<14` 드롭 |
| `v4/cli.py`, `v4/live_cli.py`, `v4/cli_report.py`, `engine/metrics.py`, `engine/trade_reporter.py` | `v4/app/{cli_spot,bootstrap,reporting}.py` | Phase 2 | `--account`, `--broker`, 기존 CLI 별칭 유지; `metrics.py`/`trade_reporter.py`의 `KRW`·`v4.models`·`core.krx_symbols` 의존을 `Currency`·`v4/core/models`·`v4/adapters/common/krx_symbols.py`로 통합 |
| `check_live_readiness.py`, `check_nq_live_readiness.py` | `v4/app/preflight.py` (`async`) | Phase 2~3 | 읽기 전용 6단계 + `--probe-order` 안전 가드; `check_live_readiness.bat:18` `--account` 충돌 수정 포함 |
| `v4/engine_plugin.py` | `v4/core/ports/plugin.py`(ABC) + `v4/app/plugins.py`(구현체) | Phase 2~3 | `SpotEnginePlugin.emergency_stop` 중복 `cancel_pending()` 제거(`root_broker.emergency_kill_switch()` 호출), `FuturesEnginePlugin.run(start_date, end_date)`에서 `set_date_range` 덕타이핑 제거 후 `FuturesTradingRunner.run(start_date=..., end_date=...)` 직접 전달, `symbols`/`profile` 일반화 속성 사용 |
| `v4/nq/live_runner.py`, `v4/nq/backtester.py`, `v4/nq/ports.py`, `v4/nq/models.py`, `v4/nq/broker.py` | `v4/engines/futures/*.py` (`broker.py` 폐기) | Phase 3 | 3분해 + `--engine event`/`fast` 1:1 패리티 |
| `v4/nq/data_loader.py` | `v4/adapters/sim/futures/data_loader.py` (Parquet I/O) + `v4/strategies/futures/nq_quad_alpha/features.py` (순수 피처) | Phase 3 | 전략 계층 디스크 I/O 완전 제거 |
| `v4/nq/strategies/*` | `v4/strategies/futures/nq_quad_alpha/*` | Phase 3 | `@StrategyRegistry.register` 전환 |
| `v4/adapters/ibkr/*`, `kis_futures/*`, `mock_futures/*`, `replay_futures/*` | `v4/adapters/ibkr/*`, `kis/us_futures/*`, `sim/futures/*` | Phase 3 | 다중 루트(`symbol_roots`) `IbkrFuturesFeed`/`ParquetReplayFeed`, `IbkrSession`, `InstrumentSpec`, `async` + `IClock` 전환 |
| `v4/nq/factory.py`, `v4/nq/cli.py` | `v4/app/{bootstrap,cli_futures}.py` | Phase 3 | `run_nq_live.bat` `--account` 충돌 및 `{7497, 4002}`/`{7496, 4001}` 포트 판별 해소 포함 |
| `audit/overnight_verifier.py`, `audit/scanner_verifier.py`, `audit/entry_verifier.py`, `audit/exit_verifier.py`, `audit/_audit_context.py`, `audit/universal_auditor.py`, `audit/nq_verifier.py` | `audit/*.py` (`v4/core/ports/strategy.py` 공개 훅 + `v4/app/` 주입 방식) | Phase 2(`overnight`/`scanner`/`entry`/`exit`/`_audit_context`/`universal`), Phase 3(`nq`) | `CompositeStrategyV4`·사설 속성(`_day_prev_closes` 등)·하드코딩 경로 제거, `scanner`/`overnight`/`entry`/`exit`/`_audit_context`의 구 `v4.models`·`v4.interfaces`·`core.krx_ticks` 및 naive `datetime`을 `v4/core/*`·aware `ZoneInfo("Asia/Seoul")`로 전환, `SpotStrategyBlueprint` \| `ISpotStrategy` 정렬, `nq_verifier.py`는 범용 `IVectorizedFuturesStrategy.prepare_features()` 사용 및 NQ 전용 컬럼/서브엔진(`e1`/`e4`/`open15_*`/`p_1429`) 단언은 `tests/unit/strategies/nq_quad_alpha/`로 이동, 엔진 라이프사이클/패리티 감사는 `tests/unit/engines/`·`tests/golden/`으로 분리 |
| `tests/test_v4_unified_plugins.py` | `tests/architecture/test_layer_isolation.py` | Phase 1~3 | 신규 4계층 + `audit/**` + 단방향 shim AST 강제 |
| `tests/test_{core_api,tick_rules,audit_telemetry,trade_reporter,dynamic_features}.py` (+ 구 `test_v4_*.py` 레거시 import) | `tests/unit/{core,adapters/kis}/` 이관 또는 대체 | Phase 2~3 | Phase 3 `config/settings.py`, `engine/`, `core/*` 및 레거시 래퍼/shim 삭제 전 구 모듈 직접 import 정리 |

### 3.4 AST 기반 계층 격리 규칙 (자동 테스트 강제)

```mermaid
flowchart TD
    APP["v4/app (Bootstrap & CLI)"] --> CORE["v4/core (Pure Models, Ports, Accounts, Rules, Registry)"]
    APP --> ENG_S["v4/engines/spot"]
    APP --> ENG_F["v4/engines/futures"]
    APP --> STRAT["v4/strategies/*"]
    APP --> ADP["v4/adapters/*"]

    ENG_S --> CORE
    ENG_F --> CORE
    STRAT --> CORE
    ADP --> CORE
    AUD["audit/*"] --> CORE
```

| 출발 레이어 | 절대 import 금지 대상 | 검증 방식 |
|---|---|---|
| `v4/core/**` | `v4/engines/**`, `v4/strategies/**`, `v4/adapters/**`, `v4/app/**`, `audit/**`, `config.*`, `core.*`, 네트워크/소켓 라이브러리, 구 shim 경로 | AST 테스트 |
| `v4/engines/spot/**` | `v4/engines/futures/**`, `v4/strategies/**`, `v4/adapters/**`, `v4/app/**`, 구 shim 경로 | AST 테스트 |
| `v4/engines/futures/**` | `v4/engines/spot/**`, `v4/strategies/**`, `v4/adapters/**`, `v4/app/**`, 구 shim 경로 | AST 테스트 |
| `v4/strategies/**` | `v4/engines/**`, `v4/adapters/**`, `v4/app/**`, 타 전략 패키지, 디스크/네트워크 I/O, 구 shim 경로 | AST 테스트 |
| `v4/adapters/{vendorA}/**` | `v4/engines/**`, `v4/strategies/**`, `v4/adapters/{vendorB}/**`, `v4/app/**`, 구 shim 경로 | AST 테스트 |
| `audit/**` | `v4/engines/**`, `v4/adapters/**`, `v4/app/**`, 구체 `v4/strategies/**` 직접 import, 구 shim 경로 (`v4/app/`가 `StrategyRegistry`·백테스트 콜백 주입) | AST 테스트 |

---

## 4. Layer 1: 공용 코어 인터페이스 & 계약 명세 (`v4/core/`)

### 4.1 `AccountProfile` & 멀티 계정 구성

전역 `settings`와 고정 파일명을 없애고, 모든 실전/모의 실행은 하나의 `AccountProfile`을 주입받아 동작합니다.

```python
@dataclass(frozen=True)
class AccountProfile:
    account_id: str                  # 예: "kis_kr_main", "kis_kr_sub", "ibkr_us_paper", "kiwoom_main"
    broker_type: str                 # 시장별 정규 키: "kis_kr_spot", "kis_us_futures", "kis_kr_futures", "ibkr_us_futures", "ibkr_us_spot", "kiwoom_kr_spot", "kiwoom_kr_futures", "meritz_kr_spot", "meritz_us_spot", "sim_spot", "sim_futures"
    env: Literal["sim", "paper", "live"]
    currency: Currency               # "KRW" | "USD" (명시 필수, 기본값 없음)
    account_no: str = ""             # 계좌번호 (sim은 빈 문자열 허용; paper/live는 검증기에서 비어있지 않음 강제)
    account_prdt_cd: str = ""        # 상품코드 (KIS 국내주식 "01", 국내선물 "03", 해외선물 "08")
    host: Optional[str] = None       # 소켓 브로커 호스트 (예: IBKR "127.0.0.1")
    port: Optional[int] = None       # 소켓 브로커 포트 (예: IBKR Paper 7497/4002, Live 7496/4001)
    client_id: Optional[int] = None  # 프로세스 공유 세션 ID (IBKR IbkrSession 단일 연결)
    feed_type: Optional[str] = None  # 브로커와 피드 벤더 분리 시 시장별 정규 키 사용 (예: broker="kis_us_futures", feed="ibkr_us_futures")
    feed_host: Optional[str] = None
    feed_port: Optional[int] = None
    feed_client_id: Optional[int] = None
    rate_limit_tps: Optional[float] = None  # 동일 app_key 멀티 프로세스 운용 시 TPS 예산 분할용
    credentials_ref: Dict[str, str] = field(default_factory=dict)  # env var 이름 매핑 (평문 비밀키 금지)
    extra: Dict[str, Any] = field(default_factory=dict)            # 벤더 확장 옵션
    runtime_root: Path = Path("runtime")
    max_daily_loss: Optional[float] = None
    max_consecutive_losses: int = 999

    @property
    def normalized_account_no(self) -> str:
        """KIS 10자리 CANO+ACNT_PRDT_CD 등 정규화된 계좌 식별자."""
        return f"{self.account_no}{self.account_prdt_cd}"

    @property
    def state_dir(self) -> Path:
        return self.runtime_root / self.account_id

    @property
    def lock_path(self) -> Path:
        return self.state_dir / "process.lock"

    @property
    def ledger_path(self) -> Path:
        return self.state_dir / "positions_ledger.json"

    @property
    def intents_path(self) -> Path:
        return self.state_dir / "order_intents.json"

    @property
    def daily_state_path(self) -> Path:
        return self.state_dir / "daily_state.json"

    @property
    def log_dir(self) -> Path:
        return self.state_dir / "logs"
```

- **안전·자원 격리 규칙**:
  1. **OS 중복 프로세스 락**: `v4/core/accounts.py`는 순수 키/경로 파생(`account_lock_key()`, `endpoint_lock_keys()`)과 교차 프로필 검증(`validate_profiles_disjoint()`)만 담당하고(OS 파일 I/O 0건), 실제 OS 배타적 락(`msvcrt.locking` / `fcntl.flock`, `v4/adapters/common/atomic_io.py` 위치)은 `bootstrap.py`가 `paper`/`live` 연결 전 `profile.lock_path`, `runtime/_shared/acct_{hash}.lock` (정규화된 `(broker_type, account_no, account_prdt_cd)`), 그리고 IBKR `runtime/_shared/ibkr_{hash}.lock` (`broker_type.startswith("ibkr_")`일 때 `(host, port, client_id)` 및 `feed_type.startswith("ibkr_")`일 때 `(feed_host, feed_port, feed_client_id)`, 동일 프로세스 내 `IbkrSession` 공유 시 중복 제거)에 대해 획득해 동일 계좌/엔드포인트 2중 기동을 원천 차단합니다.
  2. **KIS `app_key` 공유 자원 · 사이드카 `.lock` · `hts_id`/`rate_limit_tps` 검증**:
     - KIS OAuth 토큰 캐시는 `runtime/_shared/kis_token_{env}_{sha256(app_key)[:12]}.json`에 저장하되, Windows `os.replace()` `PermissionError`(`WinError 32`)를 막기 위해 파일 락은 반드시 **전용 사이드카 파일(`kis_token_{env}_{keyhash}.lock`)** 에 걸고 내부에서 원자적 교체를 수행합니다.
     - `broker_type == "kis_kr_spot"`이고 `env in ("paper", "live")`인 경우 WS 체결통보(`H0STCNI0`/`H0STCNI9`) 구독을 위해 `credentials_ref.get("hts_id_env")` 설정 및 `env: Mapping[str, str]`로 해석된 **`hts_id` 값이 비어있지 않음**을 검증기에서 강제합니다.
     - `rate_limit_tps`는 `None`이거나 **`math.isfinite(tps) and tps > 0.0`** 이어야 하며 KIS 환경 상한(`paper`/`vts` ≤ `2.0`, `live`/`real` ≤ `20.0`)을 초과하면 즉시 거부합니다. `adapters/kis/transport.py`에서 `RateLimiter(rate=min(tps, env_cap), capacity=min(2.0, max(1.0, tps/6.0)), min_interval_sec=0.0 if tps <= 2.0 else max(0.05, 1.0/tps))`로 파생 생성합니다. 동일 `app_key`를 여러 활성 프로필이 공유할 경우 `preflight`에서 경고를 출력합니다.
  3. **대칭적 환경/포트·벤더 교차 검증 (실행 브로커 기준)**:
     - `AccountProfile` 검증기는 **`(env == "sim") == broker_type.startswith("sim_")`** 배타 규칙을 강제하며(시뮬레이터는 `sim` 전용, 실/모의 브로커는 `sim` 불가), **`broker_type == "kis_us_futures"`의 `env == "paper"`를 거부**합니다(KIS OpenAPI 해외선물 `OTFM*`는 실거래 전용으로 VTS TR 미제공).
     - `env in ("paper", "live")`에서 `broker_type.startswith("ibkr_")`이면 **비어있지 않은 `host`, `port > 0`, `client_id >= 0`** 을 필수 강제하고, `(feed_type or "").startswith("ibkr_")`이면 **비어있지 않은 `feed_host`, `feed_port > 0`, `feed_client_id >= 0`** 을 필수 강제합니다(동일 `ibkr_*` 브로커/피드 공유 시 `host`/`port`/`client_id` 상속 허용). 또한 **`broker_type.startswith("ibkr_")`인 실행 포트(`port`)** 에 대해 `env == "paper"`인데 실거래 포트(`7496`, `4001`)가 지정되거나 역방향으로 `env == "live"`인데 모의 포트(`7497`, `4002`)가 지정되면 즉시 거부합니다 (`kis_*` + `feed_type="ibkr_us_futures"` 분할 모드에서는 `feed_port=7497/4002` 허용). KIS 역시 `env`와 VTS/REAL 엔드포인트 불일치를 차단하며, `env == "live"`는 `--yes` 게이트 없이는 실행하지 않습니다.
- **설정 스키마 (`config/accounts.example.toml` — Python 3.12 표준 `tomllib` 사용, 추가 패키지 불필요)**:
  ```toml
  [accounts.kis_kr_main]
  broker_type = "kis_kr_spot"
  env = "live"
  currency = "KRW"
  account_no_env = "KIS_MAIN_CANO"
  account_prdt_cd = "01"
  rate_limit_tps = 12.0

  [accounts.kis_kr_main.credentials_ref]
  app_key_env = "KIS_MAIN_APP_KEY"
  app_secret_env = "KIS_MAIN_APP_SECRET"
  hts_id_env = "KIS_MAIN_HTS_ID"

  [accounts.kis_us_futures_main]
  broker_type = "kis_us_futures"
  env = "live"
  currency = "USD"
  account_no_env = "KIS_FUTURES_CANO"
  account_prdt_cd = "08"
  feed_type = "ibkr_us_futures"
  feed_host = "127.0.0.1"
  feed_port = 7496
  feed_client_id = 11

  [accounts.kis_us_futures_main.credentials_ref]
  app_key_env = "KIS_FUTURES_APP_KEY"
  app_secret_env = "KIS_FUTURES_APP_SECRET"

  [accounts.ibkr_us_paper]
  broker_type = "ibkr_us_futures"
  feed_type = "ibkr_us_futures"
  env = "paper"
  currency = "USD"
  account_no_env = "IBKR_PAPER_ACCOUNT"
  host = "127.0.0.1"
  port = 7497
  client_id = 21
  ```
- **하위 호환**: `--account` 미지정 시 레거시 `KIS_REAL_*` / `KIS_VTS_*` 환경변수로 기본 `AccountProfile`을 자동 합성합니다.

### 4.2 자산군 & 시장규칙 (`AssetClass`, `RoundingMode`, `InstrumentSpec`)

```python
class AssetClass(str, Enum):
    KR_EQUITY = "KR_EQUITY"
    US_EQUITY = "US_EQUITY"
    KR_FUTURE = "KR_FUTURE"
    US_FUTURE = "US_FUTURE"

class RoundingMode(str, Enum):
    PASSIVE = "PASSIVE"  # 지정가 유리 호가 (매수: Floor, 매도: Ceil)
    ADVERSE = "ADVERSE"  # 시장가/손절 불리 호가 (매수: Ceil, 매도: Floor)
    NEAREST = "NEAREST"  # 다레그 가중평균 체결가 등 최근접 호가 반올림
```

- `InstrumentSpec`: `symbol_root`, `asset_class`, `currency`, `exchange`, `tick_size`, `point_value`, `commission_per_side`, `initial_margin: float = 0.0` (증거금 검증 및 다레그 사이징용), `price_group: Optional[str] = None` (예: `NQ`/`MNQ`의 `"CME_NDX"`, `101`/`105`의 `"KRX_K200"` — 주 종목 봉으로 미니/계약월 레그 MTM 및 시뮬레이션 주문을 연동하는 중립 그룹 키), `min_qty`, `qty_step`, `session_schedule`, `rollover_policy`(선물 전용 옵션)를 단일 불변 데이터로 통합합니다.
- `IMarketRules.round_price(price, side, mode: RoundingMode = RoundingMode.PASSIVE) -> float` 로 기존 `market_rules.py`와 `nq/models.py` 간의 호가 반올림 방향 충돌을 명시적으로 해소합니다.
- `UsEquityMarketRules`: SEC Rule 612 호가 단위(`$1.00` 이상 `$0.01`, `$1.00` 미만 `$0.0001`), 주당+최소/최대 상한 수수료 및 SEC/FINRA 매도 제비용, 미국 EST/EDT 서머타임 및 반장일(`13:00 ET`) `SessionSchedule`을 캡슐화합니다.
- **표준 시간대 불변량 & Phase 1~2 전환 경계**: `v4/core`의 모든 이벤트·포트 타임스탬프는 **timezone-aware `datetime`** 을 원칙으로 하며, `SessionSchedule`에 `timezone: str = "Asia/Seoul"`, **`crosses_midnight: bool = False` (또는 `close <= open` 시 +24h 보정) 및 `bars_per_session() -> int`** 를 정식 추가해 CME 야간(`18:00`–`17:00` ET) 포함 로컬 세션·일당 봉 수를 정확히 계산합니다. 전환기 패리티를 위해 **Phase 1~2 동안 레거시 현물 어댑터(`KisLiveClock`, `BacktestClock`, `DayBarIndex`)는 Phase 2에서 `ZoneInfo("Asia/Seoul")` aware `datetime`을 방출하도록 전환**하되 Phase 0↔2 골든 스냅샷 비교 경계에서만 `.replace(tzinfo=None)` 정규화로 0% diff를 검증하며, `JsonPositionStore`는 **`default_tz: Optional[ZoneInfo] = None` opt-in 파라미터**를 두어 Phase 1 레거시 naive 호출부/테스트에서는 `None`(naive 유지)을 사용하고 aware 전환이 완료된 트랙(Phase 2 현물·Phase 3 선물)에서만 `default_tz=ZoneInfo(schedule.timezone)`을 주입해 naive/aware `TypeError`를 방지합니다.

### 4.3 공용 포트 계약 (`IBrokerPort`, `IRealtimeFeedPort`)

#### `IBrokerPort` & `BrokerCapabilities` (`v4/core/ports/broker.py`)

```python
@dataclass(frozen=True)
class BrokerCapabilities:
    supports_native_stop: bool = False       # 거래소 상주 STOP 주문 지원 여부
    supports_modify_stop: bool = False       # 기존 STOP 가격 정정 가능 여부
    supports_oco: bool = False               # TP+SL OCO/브래킷 주문 지원 여부
    supports_limit_tp: bool = True           # 별도 LIMIT TP 주문 가능 여부
    supports_shorting: bool = False          # 공매도/신규 매도 포지션 진입 가능 여부
    supports_extended_hours: bool = False    # 장전/애프터마켓(NXT, US Pre/Post) 지원
```

*(참고: v4 주문·포지션 수량 모델은 정수 주식/계약 `int`를 유지하므로 `supports_fractional_qty`는 제외합니다. 또한 양방향 청산/진입 판별을 위해 `OrderEvent`에는 `is_entry: bool = True`, `reduce_only: bool = False`, `OrderRequest`에는 OCO 페어링용 `oco_group: Optional[str] = None` 필드를 추가하고 `ExitSignal`에는 `side: Optional[OrderSide] = None`을 추가합니다.)*

`IBrokerPort`는 현물 동기 콜백/핫패스와 선물 원격 안전망 모두를 깨지 않도록 **로컬 인메모리 상태(Sync)** 와 **원격 네트워크 I/O(Async)** 를 명확히 분리하고, **필수 추상 메서드(`@abstractmethod`)** 와 **Capability 기반 기본 구현 메서드**를 구분합니다:

- **Sync 메서드/프로퍼티 (네트워크 I/O 금지, 로컬 상태/시뮬레이션 전용)**:
  - *필수 `@abstractmethod`*: `broker_name`, `account_id`, `is_simulated`, `capabilities() -> BrokerCapabilities`, `get_balance() -> AccountBalance`, `get_positions() -> Dict[str, Position]`, `get_position(symbol: str) -> Optional[Position]`, `get_pending_orders() -> List[OrderEvent]`, `get_completed_trades() -> List[TradeRecord]`, `on_execution_event(cb: ExecutionCallback)`, `on_bar(bar: MinuteBar)`, `on_tick(tick: TickEvent)`
  - *기본 구현 제공 (Capability/오버라이드 선택)*: `last_reconcile_ok: bool = True`, `last_sync_orders_ok: bool = True`, `realized_pnl: float = 0.0`, `set_execution_mode(mode: ExecutionMode)` (no-op), `set_sim_tp_hint(symbol: str, tp_price: Optional[float]) -> None` *(실전 브로커 기본 no-op; 시뮬레이터 `MockFuturesBroker`만 내부 비-OCO `optimistic` TP 모호봉 해소용 힌트로 로컬 보관)*, `resolve_contract(symbol_root: str, as_of: Optional[Union[date, datetime]] = None) -> Tuple[str, str]` (기본 `(symbol_root, "")` 반환 — 현물은 빈 계약월, 선물은 `(브로커심볼, YYYYMM)` 반환), `record_external_fill(order_id: str, req: OrderRequest, fill_px: float, dt: datetime, fill_qty: Optional[int] = None) -> OrderEvent` (기존 `v4/nq/ports.py:130-137` 계약 유지)
- **Async 메서드 (`async def`, 원격 API/소켓 I/O 전용)**:
  - *필수 `@abstractmethod`*: `start()`, `stop()` *(각 어댑터 인스턴스는 `_started` 플래그로 멱등성을 보장해 사전 정합 호출 + 러너 `run()` 중복 호출 시에도 `IbkrSession` 참조 카운트가 2중 증가하지 않음)*, `check_connectivity() -> Tuple[bool, str]`, `submit_order(req: OrderRequest) -> OrderEvent`, `cancel_order(order_id: str, symbol: str = "", qty: Optional[int] = None) -> bool`, `cancel_pending(symbol: Optional[str] = None) -> List[str]` *(기존 0-인자 호출 및 `List[str]` 반환 100% 호환)*
  - *기본 구현 / Capability 가드 제공*:
    - `submit_oco_orders(orders: Sequence[OrderRequest]) -> List[OrderEvent]` *(OCO 지원 시 `oco_group` 공유 주문을 원자적/브래킷 전송, 미지원 시 `NotImplementedError`)*
    - `modify_order(order_id: str, symbol: str = "", new_price: Optional[float] = None, new_stop_price: Optional[float] = None, new_qty: Optional[int] = None) -> OrderEvent` *(지원 시 구현, 미지원 시 `NotImplementedError`; `cancel_order`와 동일하게 `symbol` 라우팅 지원)*
    - `sync_open_orders() -> List[OrderEvent]`, `query_remote_positions() -> RemotePositionSummary`, `reconcile_positions(position_store: Optional[IPositionStore] = None) -> Dict[str, Position]` *(기존 `= None` 및 `Dict[str, Position]` 반환 유지)*
    - `is_order_still_open(order_id: str, symbol: str = "") -> Tuple[bool, bool]`
    - `lookup_order_fill(order_id: str, symbol: str = "") -> Optional[OrderEvent]` *(선물 `live_runner`의 기존 튜플 인덱싱을 `OrderEvent` 필드 조회로 Phase 3에서 정비)*
    - `settle_delay(seconds: float)` *(기본 `asyncio.sleep(seconds)`)*, `emergency_kill_switch(reason: str = "EMERGENCY_KILL_SWITCH") -> Dict[str, Any]` *(기본 Fail-Closed 구현: 진입 잠금 후 `sync_open_orders()` + `cancel_pending()` + `is_order_still_open()` 호출 → `not last_sync_orders_ok` 시 시장가 평탄화 중단, `uncancelled_symbols` 종목 평탄화 건너뜀, 잔여 `get_positions()`만 `OrderSide.SELL if pos.direction > 0 else OrderSide.BUY` + `is_entry=False, reduce_only=True`로 시장가 청산)*

#### `IRealtimeFeedPort` · `IContractRollableFeed` & 중립 시세 모델 (`v4/core/ports/feed.py`, `models/market.py`)

- **필수 `@abstractmethod` (Sync/Async 구분)**:
  - `async def start() -> None`, `async def stop() -> None`
  - `async def subscribe(symbol: str, venue_hint: Optional[Mapping[str, Any]] = None) -> bool` *(Phase 2에서 `v4/candidate_gate.py:187` 등의 `is_nxt=is_nxt`를 벤더 중립 `venue_hint=...`로 전환해 `if not await feed.subscribe(...):` 불리언 반환 호환 유지)*
  - `async def unsubscribe(symbol: str) -> None`
  - `def active_symbols() -> List[str]`
  - `def stream_events(start_date: Optional[date] = None, end_date: Optional[date] = None) -> AsyncIterator[MarketEvent]` *(현물 1-Pass 일별 듀얼 백테스트 `run_v4_dual_backtest_async` 및 선물 리플레이 날짜 범위 지원; 기존 `set_date_range` 덕타이핑 대체)*
- **선택적/기본 구현 메서드 (`IRealtimeFeedPort`)**:
  - `def request_stop() -> None` *(기본 no-op)*
  - `async def subscribe_many(symbols: Sequence[str], venue_hints: Optional[Mapping[str, Mapping[str, Any]]] = None) -> Dict[str, bool]` *(기본 순차 `subscribe` 호출)*
  - `async def fetch_history(symbol: str, lookback_bars: int, bar_interval: str = "1m", as_of: Optional[Union[date, datetime]] = None) -> List[MinuteBar]` *(스트리밍 전용 현물 피드 기본 구현은 `NotImplementedError`; `FuturesTradingRunner.run(start_date=d1, end_date=d2)`는 초기 워밍업 시 `as_of=d1`, 롤오버 재워밍업 시 `as_of=clock.now()`를 전달하고, 다중 루트 `ParquetReplayFeed`는 `as_of`가 지정된 경우 `as_of` 직전 구간을 슬라이싱하며 **`Dict[str, pd.Timestamp]` 루트별 워밍업/리플레이 커서**를 `as_of`로 초기화하고, `as_of is None`(예: `nq-backtest --engine event`, 전체 구간 패리티 테스트)일 때는 `self.warmup_bars_count > 0`이면 선두 `min(self.warmup_bars_count, lookback_bars)`개만 반환·전진하고 `warmup_bars_count == 0`이면 `[]` 반환 및 커서를 데이터셋 시작(`0`)에 유지해 전 구간 생략·밀림을 차단; `IbkrFuturesFeed`는 `as_of=None`을 `endDateTime=""`로 처리하고 `SessionSchedule.bars_per_session()` + 휴장 버퍼로 `lookback_bars`를 TWS 일수 청크로 환산 조회 후 `lookback_bars` 길이로 절단)*
- **`IConditionSearchPort` 선택적 페이싱 기본 훅 (`v4/core/ports/feed.py`)**:
  - `@property def rest_call_count(self) -> int: return 0`, `def compute_min_cycle_sec(self, calls_in_cycle: int) -> float: return 0.0` 을 공식 선택 훅으로 승격해 `SpotTradingRunner`의 `getattr`/`callable` 덕타이핑 제거.
- **선물 롤오버 계약 고정 확장 (`IContractRollableFeed`, 다중 루트 맵 지원)**:
  - `def pin_contract(symbol_root: str, contract_month: str) -> None` *(루트별 고정 맵 관리)*
  - `def unpin_contract(symbol_root: str) -> None`
  - `async def refresh_contract_if_rolled(as_of: Optional[date] = None) -> List[str]` *(기존 `v4/nq/ports.py:47` 비동기 및 `as_of` 보존; 다중 루트 피드에서 실제로 롤오버된 `symbol_root` 목록 반환)*
  - `def supports_rollover_rewarm() -> bool` *(기존 `v4/nq/ports.py:54` 계약 유지)*
- **KRX/벤더 누수 제거**:
  - `subscribe()`에서 `is_nxt` 제거 — 대신 스레드 안전한 가변 메서드 **`KisVenueResolver.update_nxt(symbol: str, is_nxt: bool)`** (`Dict[str, bool]` 명시적 저장으로 `False` 해소 시 `is_nxt_or_none()`이 `None`이 아닌 `False` 반환)를 `v4/adapters/kis/` **내부**(`KisMarketDataAdapter.get_symbol_features()`, `KisConditionSearchAdapter`/`KisScreenerAdapter`, `KisLiveBrokerAdapter.reconcile_positions(position_store)`, `KisRealtimeFeed.subscribe(symbol, venue_hint)`)에서만 공유·갱신합니다. `SpotTradingRunner`는 `KisVenueResolver`를 전혀 알지 못한 채 `pos.metadata`/`SymbolFeatures.venue_metadata`/`Candidate.venue_metadata`를 중립 `venue_hint` 인자로만 전달하며, `KisRealtimeFeed.subscribe()`가 `venue_hint.get("is_nxt_eligible")`를 읽어 내부 라우팅에 반영합니다.
  - `BarCloseEvent`에 `is_backfill: bool = False` 표준 필드 추가 (`bar.source == "IBKR_BACKFILL"` 문자열 하드코딩 제거).
  - `TickEvent`, `SymbolFeatures`, `ScreenerCandidate`, `ConditionCandidate`, `IntradaySnapshot`에서 `tr_id == "H0STCNT0"`, `krx_day_low`, `is_nxt_eligible` 등 KRX/KIS 전용 필드를 코어 모델에서 제거하고 중립 필드(`regular_day_low`, `venue_metadata: Dict[str, Any]`)로 대체, `shift_from_0900()`은 `v4/core/rules/kr_equity.py`로 이관합니다.

### 4.4 공용 레지스트리 & Composition Root (`v4/core/registry.py`, `v4/app/bootstrap.py`)

```python
StrategyRegistry.register("kr_all_weather", build_kr_all_weather)
StrategyRegistry.register("nq_quad_alpha", build_nq_quad_alpha)
BrokerRegistry.register("kis_kr_spot", build_kis_kr_spot_broker)
BrokerRegistry.register("ibkr_us_futures", build_ibkr_us_futures_broker)
BrokerRegistry.register("kiwoom_kr_spot", build_kiwoom_kr_spot_broker)
FeedRegistry.register("kis_kr_spot", build_kis_kr_spot_feed)
FeedRegistry.register("ibkr_us_futures", build_ibkr_us_futures_feed)
```

- **결정론적 자동 탐색 (`bootstrap.py`)**:
  - `bootstrap.py` 기동 시 `pkgutil.iter_modules`로 `v4.strategies.spot`, `v4.strategies.futures`, `v4.adapters` 하위 패키지를 자동 import해 `@Registry.register` 데코레이터를 실행합니다. 모든 브로커/피드는 **시장별 정규 키**(`kis_kr_spot`, `ibkr_us_futures`, `ibkr_us_spot`, `kiwoom_kr_spot`, `sim_spot`, `sim_futures` 등)로 등록해 동일 벤더의 현물/선물 모듈 간 키 충돌을 방지하며, 선택 벤더 패키지(`ib_async` 미설치 등)는 미선택 시 `ImportError`를 건너뜁니다.
  - 덕분에 **새 전략·증권사 폴더 추가 시 `v4/app/` 수정은 0줄**입니다.
- **기존 CLI 및 `.bat` 스크립트 100% 하위 호환**:
  - `main.py`의 기존 서브커맨드(`backtest`, `live`, `audit`, `check-live`, `pack-data`, `nq-backtest`, `nq-audit`, `nq-check-live`, `nq-live`)를 1급 별칭으로 그대로 유지해 `run_live.bat`·`run_nq_live.bat`가 무중단 동작하며, 기존 `--broker mock`/`--broker ibkr`/`--broker kis` CLI 축약 인자는 트랙 문맥에 따라 정규 레지스트리 키(`sim_futures`, `ibkr_us_futures`, `kis_us_futures` 등)로 매핑합니다. 또한 **`main.py` 및 `v4/app/cli_{spot,futures}.py`의 `--env`, `--broker`, `--host`, `--port` 옵션은 모두 `default=None`으로 선언**해, `--account` 지정 시 `argparse` 기본값(`"vts"`, `"mock"`, `"127.0.0.1"`, `7496`)이 `AccountProfile` 값을 덮어쓰지 않고 `--account` 미지정 시에만 폴백 기본값을 적용하도록 합니다.
  - 단, `run_nq_live.bat:21-67`은 Phase 3에서 `--account` 인자가 전달된 경우 `nq-check-live`(`L61`)와 `nq-live`(`L67`) **모두에서** `--account`를 전달하고 기본 `--broker %NQ_BROKER_TYPE%`/`--broker mock` 주입을 생략하며, **`check_live_readiness.bat:18`** 역시 `--account` 전달 시 기본 `--env vts` 강제 주입을 생략하도록 수정해 `AccountProfile` 설정이 무시되는 문제를 방지합니다.

---

## 5. Layer 2: 도메인 엔진 설계 (`v4/engines/spot/` & `v4/engines/futures/`)

### 5.1 현물 엔진 (`v4/engines/spot/`) — 한국·미국 주식 공용화

1. **유니버스 탐색 모드 선언 (`DiscoveryMode`)**: 전략이 `"condition_search"` / `"screener"` / `"watchlist"`를 선언하면 `bootstrap`이 해당 포트만 연결 (`allow_overnight == screener` 이분법 제거).
2. **하드코딩 시간 → `SessionSchedule` + 전략 스케줄 훅**: `09:00:15`, `15:30:05`, `15:30:15`, `"HARD_TIMEOUT_1521"`, `15:20` 예외를 `SessionSchedule` 오프셋과 전략 `ExitPolicy` 사유로 이관.
3. **미선언 덕타이핑 제거 & 감사 훅 정리**: `check_live_tick_mae`, `get_reject_reason`, `select_from_screener`, `evaluate_screener_entry`, `start_time`/`end_time`, `elevate_to_phase2` 및 `audit/`용 `reset_for_audit()` / `compute_target_price(pos)`를 `v4/core/ports/strategy.py`의 공식 선택 훅으로 승격합니다.
4. **전면 양방향·다자산 안전화 & 브로커 생명주기**:
   - `SpotTradingRunner.run()`과 `SpotPortfolioCoordinator.run()` 시작/종료 시 `await self.broker.start()` 및 `try...finally: await self.broker.stop()`을 호출해(어댑터 `_started` 멱등 가드 포함) Phase 4 `IbkrSession` 등 연결형 현물 브로커를 일관되게 구동합니다.
   - `ScopedBrokerAdapter` (`v4/engines/spot/coordinator.py`)는 `IBrokerPort`의 모든 위임/상태 멤버(`broker_name`, `account_id`, `is_simulated`, `capabilities()`, `check_connectivity()`, `last_sync_orders_ok`, `last_reconcile_ok`, `realized_pnl`, `is_order_still_open`, `cancel_order(..., qty=...)`, `reconcile_positions`[전체 원장 갱신 후 `_owns_position` 필터 반환], `query_remote_positions`, `lookup_order_fill`[소유 필터], `modify_order`[소유 검증], `resolve_contract`, `record_external_fill`, `set_sim_tp_hint`, `settle_delay`)를 `inner`로 전달합니다. 단, **`SpotPortfolioCoordinator`가 조립할 때는 `owns_lifecycle=False`로 생성해 `ScopedBrokerAdapter.start()`/`stop()`을 no-op으로 두어** 한 스코프 러너의 종료가 형제 러너들의 공유 `inner` 연결을 끊지 않도록 코디네이터가 단일 `inner.start()`/`stop()` 수명주기를 소유합니다. 또한 `SpotEnginePlugin.emergency_stop`은 중복 `cancel_pending()`을 제거하고 **계좌 전체 비상 정지 시 미귀속/원격 보유 포지션(`pos.strategy_id == ""`)까지 누락 없이 청산하도록 `root_broker.emergency_kill_switch(reason)`를 호출**하며, 단일 전략 격리 `ScopedBrokerAdapter.emergency_kill_switch()`는 `_owns_event`/`_owns_position` 범위(및 `default_owner=True`일 때 미귀속 보유분 포함)를 취소·평탄화합니다.
   - `OrderEvent.is_entry`/`reduce_only`와 `ExitSignal.side: Optional[OrderSide]`를 기반으로 `OrderExecutor` (`submit_exit_order()`의 `side` 지원 및 `is_entry=False, reduce_only=True` 강제, `cancel_stale_buy_orders`→`cancel_stale_entry_orders`, `cancel_pending_sells_for_transition`→`cancel_pending_exits_for_transition`), `CompositeSpotStrategy`, `ScopedBrokerAdapter`, `candidate_gate.py`/`event_handlers.py`(`_pending_buy_symbols`/`_pending_sell_symbols` → `_pending_entry_symbols`/`_pending_exit_symbols`), **`BacktestBrokerAdapter` (`v4/adapters/sim/spot/broker.py` — `time(15, 30)` 하드코딩 제거 후 `SessionSchedule.regular_close` 사용, 양방향 `is_auction` 주문 지원, `REJECTED_NO_POSITION` 대신 `req.is_entry`/`reduce_only` + `supports_shorting` 분기, `get_balance()`의 `p.direction * p.current_price * p.quantity * p.contract_multiplier` 방향 가중 자산 계산)**, `v4/adapters/common/_broker_common.py`(`compute_sell_net_pnl`/`apply_buy_position`/`build_sell_trade_record`의 `pos.direction` 기반 방향 중립화), `SpotTradingRunner` 전반에서 `BUY=진입/SELL=청산` 롱온리 가정을 제거합니다.
   - 실전 브로커 어댑터(`KisLiveBrokerAdapter`, `IbkrBrokerAdapter` 등)는 `submit_order()` 시 **`profile.intents_path` (`runtime/{account_id}/order_intents.json`)에 `(order_id, is_entry, reduce_only, strategy_id, tag)`를 원자적으로 영속화**하고 크래시 재시작 후 `sync_open_orders()` 시 원장 포지션 방향과 대조 복구해, `H0STCNI0` WS 체결 통보 및 재시작 미체결 복구 모두에서 `OrderEvent.is_entry`/`reduce_only`가 유실되지 않게 합니다.

### 5.2 선물 엔진 (`v4/engines/futures/`) — 책임 3분해 & 6대 Fail-Closed 안전망 & 괴리 0%

1. **1,540줄 `NqLiveTradingRunner` 책임 분해**:
   - `FuturesTradingRunner` (`runner.py`): 이벤트 루프, 워밍업, 전략 훅 호출, 리스크 가드 연동. **`broker.on_execution_event(...)`를 등록해 매 봉/주문 단계마다 `asyncio.Queue[OrderEvent]`를 비워(`drain`)**, `MockFuturesBroker.on_bar()` 또는 WS 비동기 체결이 `TradeGroup` 상태와 실계좌 PnL에 중복·누락 없이 즉시 반영되게 합니다. 또한 `FuturesEnginePlugin`용 일반화 속성(`symbols`, `profile`)을 제공합니다.
   - `FuturesPositionCoordinator` (`coordinator.py`):
     - **한 계좌 내 동일 종목/루트 단일 전략 배타 락**을 강제해 거래소 포지션 상쇄 및 STOP 충돌을 원천 차단(동일 계약 다전략 동시 운용 시 별도 `account_id` 분리).
     - **`TradeGroup` 모델 (다중 루트 계약월 지원)**: `NQ+MNQ`, `101+105` 같은 다레그 트레이드를 `group_id`로 묶어 공통 `entry_price`(가중평균)·`tp_price`·`sl_dist`·`bars_held`·동기 청산·주 봉 기준 MTM 전파를 단일 그룹으로 관리합니다. 특히 `101`(분기물) vs `105`(월물)처럼 레그별 만기 주기가 다른 경우를 지원하기 위해 단일 `contract_month` 대신 **`leg_contracts: Dict[str, str]` (`{symbol_root: contract_month_yyyymm}`)** 를 유지합니다. `JsonPositionStore.reconcile_with_broker_positions()`도 `TradeGroup`/전략 키를 보존하거나 모호성 시 Fail-Closed 처리합니다.
   - `ExecutionGuard` (`execution_guard.py`) — **6대 Fail-Closed 불변량 강제**:
     1. `query_ok == False` 시 블라인드 STOP 장착·추정 청산 금지 (즉시 지연/에스컬레이션)
     2. `last_sync_orders_ok == False` 시 STOP 재장착 차단
     3. `cancel_order()` 실패 시 `is_order_still_open()` 재확인 + `uncancelled_symbols` 가드로 충돌 시장가 청산 차단
     4. `FILL_UNVERIFIED` 발생 시 즉시 진입 잠금 + `settle_delay()` + 킬스위치 평탄화
     5. 반대 방향 또는 미관리 외부 포지션 감지 시 `_external_position_block` 진입 잠금
     6. 거래소 STOP 주문 **전송 전** `atomic_write_json()`(`f".tmp.{pid}_{ns}"` + `fsync` + `os.replace`)로 원장 선저장 + 재시작 시 오프라인 체결 PnL 복구(**`reconcile_positions()`가 `_positions`에서 청산 종목을 지우기 전에 기록하거나 `InstrumentSpec` + `prior_positions` 진입 메타(`avg_price`, `direction`, `entry_dt`) 기반 `record_offline_close(...)` 경로로 실현 손익을 계산해 `_futures_ledger.py:146`의 `pos is None` → `-exit_comm` 왜곡 방지**).
     *(참고: `broker.capabilities().supports_native_stop == False`인 경우 `ExecutionGuard`는 거래소 STOP 제출·정정·누락 재장착을 건너뛰고 로컬 `init_sl`/`local_sl` 감시로 안전 위임합니다.)*
   - `ContractResolver` (`contract_resolver.py`): 루트별 `IContractPolicy` 맵(CME 3번째 금요일 / KRX `101` 2번째 목요일 분기물 / KRX `105` 2번째 목요일 월물)을 주입받아 각 레그를 독립 해석·롤오버하며(2030년 2자리 연도 버그 해결), **`IContractRollableFeed.pin_contract`/`unpin_contract`** 와 연동해 `TradeGroup` 보유 중에는 모든 오픈 레그 계약을 고정하고 청산 완료 후 언핀·개별 재해석·재워밍업합니다.
2. **`IFuturesStrategy` 확장 (`v4/core/ports/strategy.py`)**:
   - `create_tracker() -> IFuturesFeatureTracker` & `warmup_bars: int` (롤오버 시 하드코딩된 `CausalFeatureTracker()` 덮어쓰기 제거).
   - `on_bar_flat(bar, snapshot, ctx) -> Optional[EntryIntent]` + `on_bar_position(bar, snapshot, position, ctx) -> HoldAction | UpdateStopAction | ExitIntent` + JSON `strategy_state: dict` 영속화.
   - 선택적 고속 배치 프로토콜 `IVectorizedFuturesStrategy` (`prepare_features(df) -> DataFrame`, `evaluate_vectorized(feat_df) -> VectorizedSignalBatch` — 후보 인덱스/마스크와 건별 `EntryIntent`·SL/TP·청산·사이징 파라미터를 전략 비의존 형식으로 반환) 지원.
   - `IFuturesSizer`: `RiskBasedMultiLegSizer`, `FixedContractSizer`, `VolatilitySizer` 교체 부품화.
3. **2단 선물 백테스트 구조 (성능 + 괴리율 0% 양립)**:
   - **정규 오라클 (`--engine event`)**: `FuturesTradingRunner`가 실전과 100% 동일한 루프로 실행하며, `IbkrFuturesFeed`/`ParquetReplayFeed`는 다중 루트(`symbol_roots` + 루트별 계약/스트림 맵)를 지원합니다. `MockFuturesBroker.on_bar()`와 `_futures_ledger.update_futures_mtm()`은 **`("NQ", "MNQ")` 문자열 하드코딩 대신 `exact symbol OR 동일 비어있지 않은 InstrumentSpec.price_group`** 으로 MTM 전파·상주 주문·`sim_tp_hint`를 매칭하며, 주입된 타겟 브로커의 `BrokerCapabilities` 프로필(예: `kis_us_futures`면 `supports_oco=False`이므로 시장가 TP 체결)과 resting `STOP`/`LIMIT`/`OCO` + **STOP 갭 관통 체결(`min(stop_px, bar.open)` / `max(stop_px, bar.open)` + 슬리피지)** + `pessimistic`/`optimistic` 모호봉 체결을 그대로 에뮬레이션해 `on_execution_event` 큐로 전달합니다.
   - **고속 배치 백테스터 (`--engine fast`, 선택적)**: 수백만 봉(2018~2023 ~210만 봉, 17년 ~590만 봉) 연구 속도를 위해 `IVectorizedFuturesStrategy.prepare_features()`/`evaluate_vectorized()` + 순수 청산/체결 규칙 함수를 공유(전략 전용 `features.py`/`BarFeatureSnapshot`/`.engines` 직접 import 0건)하되, **동일하게 타겟 `BrokerCapabilities`/청산 체결 정책을 주입받아 `--engine event`와 1:1 자동 패리티 테스트를 통과**하도록 강제합니다.
   - **단일 진실 청산/타임디케이 규칙 (EOD·`UpdateStopAction`·동일봉 재진입 방지 괴리 0% 보장)**:
     - *표준 봉 처리 순서 및 EOD·동일봉 재진입 차단*: `FuturesTradingRunner`는 매 봉 `bar_k` 수신 시 **`tracker.update(bar_k)`(세션일·시각 해석) → 갭/결측 EOD 검사(필요 시 미체결 보호 주문 취소 및 `bar_k.open` + 슬리피지 청산) → `MockFuturesBroker.on_bar(bar_k)`(장중 STOP/LIMIT 매칭) → `on_execution_event` 큐 드레인 → `on_bar_position`/`on_bar_flat`** 순서를 엄격히 따릅니다. 이때 **Step 2(갭 EOD) 또는 Step 3~4(`MockFuturesBroker.on_bar` + 큐 드레인)에서 `TradeGroup`이 청산되면 `exited_on_bar = True`를 설정하고 `bars_since_exit = 0`으로 리셋한 뒤 `bar_k`에서는 `on_bar_flat(bar_k)` 호출을 건너뛰어 동일 봉 재진입을 원천 차단**합니다. 두 엔진 모두 단일 순수 헬퍼를 통해 **봉 `k-1` 종료 시점(`bar_end_time >= eod_time`)에 `MARKET` 청산(`bar_{k-1}.close` + 불리 슬리피지, 미래 `opens[k]` 미참조)** 을 우선 적용합니다.
     - *`UpdateStopAction` 및 `supports_native_stop`/`supports_oco` 브로커별 동기화 정책*:
       - `supports_native_stop == False`: 거래소 STOP을 걸지 않고 `FuturesTradingRunner`와 `fast_backtester` 모두 `init_sl` 및 축소된 `local_sl`과 `tp_price`를 로컬에서 감시해 `execution_mode`(`pessimistic`/`optimistic`)에 따라 `MARKET` 청산합니다.
       - `supports_native_stop == True, supports_modify_stop == True` (`ibkr_*`): `ExecutionGuard`가 진입 직후 `submit_oco_orders`로 `oco_group` 공유 `LIMIT` TP + 보호 `STOP` 페어를 장착(`ibkr_*`는 `ocaGroup=req.oco_group`, `ocaType=1`, `sim_futures`는 `(symbol, oco_group)` 피어 자동 취소 및 `execution_mode` 모호봉 판정)하고, `abs(new_sl - armed_sl) >= tick_size`일 때 `modify_order()`로 거래소 STOP을 정정하며, `--engine event`와 `--engine fast` 모두 봉 `k` 종가 갱신 → 봉 `k+1`부터 반영합니다.
       - `supports_native_stop == True, supports_modify_stop == False` (`kis_us_futures`): 매 분봉 취소+재장착 중 무방비 갭 노출을 피하기 위해 거래소 보호 STOP은 초기 비상 SL에 유지하고, `FuturesTradingRunner`가 축소된 `local_sl` 도달 시 봉 종가(`bar.close` + 슬리피지) `MARKET` 청산을 집행합니다. 특히 시뮬레이션(`is_simulated=True`)에서 `supports_oco == False`이고 `execution_mode == "optimistic"`일 때 **`FuturesTradingRunner`가 `TradeGroup` 진입·갱신 시 `IBrokerPort.set_sim_tp_hint(symbol, tp_price)`로 중립 힌트를 전달하고, `MockFuturesBroker.on_bar(bar_k)`가 Layer 2 `TradeGroup`을 직접 참조하지 않고도 로컬 보관된 `tp_price`와 상주 비상 `STOP` 동시 도달 여부를 검사(동시 터치 시 `TP_AMBIGUOUS`로 상주 `STOP` 취소)** 해 `fast_backtester`와 Dual-Bounds 1:1 패리티를 유지합니다.
     - *`BrokerCapabilities`별 청산 체결가 단일 진실 규칙 (`--engine event` ↔ `--engine fast` 100% 동일)*:
       - `supports_oco == True` (`ibkr`, `supports_limit_tp=True`): `LIMIT_TP` / `TP_AMBIGUOUS`는 **`tp_lvl` 지정가(슬리피지 0)**, 상주/정정 `STOP`은 **갭 관통 반영(`min(stop_px, bar.open)` / `max(stop_px, bar.open)` ± `slip_sl`)** 체결.
       - `supports_oco == False, supports_native_stop == True, supports_modify_stop == False` (`kis_us_futures`): 상주 초기 비상 `STOP`은 **갭 관통 반영(`init_sl` ± `slip_sl`)**, 축소된 `local_sl` · `TP` · `TP_AMBIGUOUS`(`optimistic`에서 `STOP` 취소 시)는 양쪽 엔진 모두 **시장가(`bar.close` ± `slip_mkt`)** 로 체결.
       - `supports_native_stop == False`: `init_sl` · `local_sl` · `TP` · `TP_AMBIGUOUS` 모두 양쪽 엔진에서 **로컬 시장가(`bar.close` ± `slip_mkt`)** 로 체결.

---

## 6. Layer 3: 증권사별 매핑 & 플러그인 추가 체크리스트

### 6.1 증권사 × 시장 × Capability 매트릭스 (설계 기준)

| 어댑터 키 (`broker_type`) | 대상 시장 (`AssetClass`) | 전용 피드 제공 | `native_stop` | `modify_stop` | `oco` | `shorting` | 비고 / 구현 상태 |
|---|---|---|---|---|---|---|---|
| `kis_kr_spot` | `KR_EQUITY` | O (`H0UNCNT0`/`H0STCNT0`) | X | X | X | X (현금) | `transport.py` & 10자리 `account_no` 필터링 (`<14` 드롭) |
| `kis_us_futures` | `US_FUTURE` | X (`feed_type="ibkr_us_futures"` 조합) | O (`OTFM3001U`) | X *(아래 주석)* | X | O | `async` + `IClock` + `AccountProfile` + 공용 원장 (`env="live"` 전용); `OTFM3002U` 실검증 전까지 취소+재장착 폴백 |
| `kis_kr_futures` | `KR_FUTURE` | O (계획) | 검토(조건부) | 검토 | X | O | `TTTO*`/`CTFO*`, KRW, 상품코드 `03` 별도 어댑터 |
| `ibkr_us_futures` / `ibkr_us_spot` | `US_FUTURE` / `US_EQUITY` | O (TWS/Gateway) | O | O | O | O | `IbkrSession` 단일 연결 + `account`/`InstrumentSpec` 주입 |
| `kiwoom_kr_spot` / `kiwoom_kr_futures` | `KR_EQUITY` / `KR_FUTURE` | O (계획) | 시장별 상이 | 시장별 상이 | X | 시장별 상이 | Phase 4 추가 (코어 무수정) |
| `meritz_kr_spot` / `meritz_us_spot` | `KR_EQUITY` / `US_EQUITY` | O (계획) | 시장별 상이 | 시장별 상이 | X | 시장별 상이 | Phase 4 추가 (코어 무수정) |
| `sim_spot` / `sim_futures` | 4종 전부 | O (Parquet Replay) | 프로필 따름 | 프로필 따름 | 프로필 따름 | 자산별 | 타겟 브로커 `BrokerCapabilities` 에뮬레이션 |

> **참고**: `kis_us_futures`는 현재 `orders.py:97`이 `"FM_STOP_ORD_PRIC": ""`로 비어 있고 `OTFM3002U` STOP 정정이 실계좌 검증되지 않았으므로 **`supports_modify_stop=False`(안전한 취소 확인 후 재장착)** 를 기본값으로 둡니다.

### 6.2 확장 작업 체크리스트 (엔진 무수정 검증 기준)

- **새 전략 추가 시 (3단계)**:
  1. `v4/strategies/{spot|futures}/<strategy_name>/` 폴더 생성 및 `v4/core/ports/strategy.py` 계약 구현 (`SpotStrategyBlueprint` 또는 `IFuturesStrategy`)
  2. 해당 패키지 `__init__.py`에서 `@StrategyRegistry.register("<strategy_name>")` 선언 (`bootstrap.py` 자동 탐색)
  3. 전략 단위 계약 감사(`audit`) + 시뮬레이션 백테스트 실행 → **`v4/core/`, `v4/engines/`, `v4/app/` diff 0줄**
- **새 증권사 / API 추가 시 (4단계)**:
  1. `v4/adapters/<broker_name>/`에 `IBrokerPort` (및 `IRealtimeFeedPort`) 구현 — HTTP/WS 계열은 `v4/adapters/common/transport.py`의 `IHttpTransport`(`async`)/`IWsTransport` 주입, 소켓 계열은 `IIbClient` 래퍼 주입 + 정확한 `BrokerCapabilities` 및 `account_no` 필터링 구현
  2. `@BrokerRegistry.register("<broker_name>")` (및 `FeedRegistry`) 등록 + `AccountProfile` 설정 추가
  3. `tests/fixtures/<broker_name>/`에 엔드포인트(TR)별 마스킹 응답 픽스처 추가 + `tests/unit/adapters/<broker_name>/`에서 6대 케이스 오프라인 단독 테스트 작성
  4. `tests/contracts/` 파라미터라이즈 계약 테스트 편입 통과 + `check-live` 실행 → **`v4/core/`, `v4/engines/`, `v4/strategies/`, `v4/app/` diff 0줄**

---

## 7. API 테스트 아키텍처 & 공용 코어 100% 커버리지 전략

### 7.1 `v4/core/` 라인·브랜치 커버리지 100% 설계 규칙 (Design for Testability)

공용 코어(`v4/core/`)는 순수 도메인 모델·포트 ABC·규칙·레지스트리만 포함해 **억지 패치 없이 100% 단독 테스트가 가능**하도록 설계합니다.

1. **코어 순수성 4원칙**:
   - **외부 I/O 0건**: 네트워크/소켓 라이브러리, `core.*` 초기화 사이드이펙트, 구체 파일 I/O 구현(`JsonPositionStore`, `JsonDailyStateStore`, `JsonlAuditSink`)을 절대 포함하지 않습니다.
   - **실시계 직접 호출 금지**: `datetime.now()` / `time.time()` 대신 항상 `IClock` 또는 명시적 `as_of: datetime` 인자를 받습니다.
   - **전역 `os.environ` 직접 조회 금지**: 환경변수는 `env: Mapping[str, str]` 딕셔너리 인자로만 받습니다.
   - **전역 싱글톤 금지**: `Registry`도 테스트 간 스냅샷/복원 또는 독립 인스턴스 생성을 지원하며, `tests/conftest.py`의 레거시 `core.telemetry` `autouse` 픽스처/import는 **수집된 테스트 경로(node path)로 게이트해 `tests/unit/core/**` 실행 시 `core.telemetry` 자체를 import하지 않도록** 격리합니다.

2. **실행 및 CI/게이트 강제 명령어** *(현재 `py -3.12` 환경에 `pytest 9.1.1`, `coverage`, `pytest-cov` 설치 확인됨; 비동기 테스트는 기존 `asyncio.run()` 규약 유지, `pytest-cov>=5.0`은 `requirements.txt`에 명시)*:
   ```bash
   py -3.12 -m pytest tests/unit/core --cov=v4/core --cov-branch --cov-report=term-missing --cov-fail-under=100
   ```

3. **`.coveragerc` 표준 제외 규칙 (선언부만 제외, 실행 코드 100% 강제)**:
   - `[report] exclude_lines`에 `if TYPE_CHECKING:`, `@abstractmethod`, `raise NotImplementedError`, `^\s*\.\.\.\s*$` 만 등록하고, `v4/core/` 내부의 모든 실행 라인과 분기는 100% 통과를 강제합니다.

4. **`v4/core/` 모듈 ↔ 1:1 단독 테스트 매핑표**:

| 코어 모듈 (`v4/core/`) | 단위 테스트 (`tests/unit/core/`) | 핵심 검증 항목 (100% Line + Branch) |
|---|---|---|
| `accounts.py` | `test_accounts.py` | `AccountProfile` 경로 격리, split broker+feed 필드, env 이름 해석, 양방향 포트/환경 불일치 거부 |
| `assets.py` | `test_assets.py` | `AssetClass` 4종, `RoundingMode` 3종, `InstrumentSpec` 유효성 검증 |
| `models/{market,order,portfolio}.py` | `test_models.py` | `OrderRequest`/`OrderEvent(is_entry/reduce_only)`/`Position`/`TickEvent`/`BarCloseEvent(is_backfill)` 불변량 |
| `ports/{broker,feed,strategy,clock,store,plugin}.py` | `test_ports.py` | `BrokerCapabilities` 기본값, 동기/비동기 포트 계약 및 기본/가드 메서드 동작 |
| `ports/risk.py` | `test_risk_guard.py` | 4대 자산군 서킷브레이커 및 `reduce_only`/`is_entry` 분기, 명시적 통화/한도 검증 |
| `ports/audit.py` | `test_audit_sink.py` | `IAuditSink` 프로토콜 및 `NullAuditSink` |
| `rules/{base,kr_equity,us_equity,cme_futures,kr_futures}.py` | `test_market_rules.py` | 호가 반올림(`PASSIVE`/`ADVERSE`/`NEAREST`), Rule 612, KRX 가격대별 틱, CME/KRX 만기(2030+) |
| `registry.py` | `test_registry.py` | 전략/브로커/피드 등록·조회·중복등록 예외·미등록 키 예외 |

### 7.2 모든 증권사 API 단독 테스트 구조 (3-Tier Testability)

#### Tier 1 — Transport/Session DI + 녹화 픽스처 오프라인 단위 테스트 (0ms, 네트워크 0)
- **HTTP/WS 증권사 (`KIS`, `키움`, `메리츠`)**:
  - `v4/adapters/common/transport.py`에 **`async def request(method, url, headers=None, params=None, json_body=None, timeout: float = 10.0) -> HttpResponse`** 시그니처의 `IHttpTransport`와 `IWsTransport`를 정의합니다.
  - 실전에서는 **`threading.local()` 스레드별 `requests.Session`** 을 `asyncio.to_thread()`로 감싼 `RequestsHttpTransport`를 주입해 동시성 안전성과 비블로킹을 함께 보장하고, `TokenManager`(`/oauth2/tokenP`, `/oauth2/Approval`)도 `async` + `IHttpTransport` + `.lock` 사이드카 파일 기반으로 전환합니다.
  - 테스트에서는 `FakeHttpTransport`/`FakeWsTransport`를 주입해 **API 엔드포인트 1개 단위로 단독 테스트**합니다.
- **소켓 증권사 (`IBKR`)**:
  - `v4/adapters/ibkr/session.py`에서 `ib_async.IB`를 얇게 감싼 `IIbClient` 래퍼 및 **참조 카운팅 + `asyncio.Lock` 기반 단일 공유 `IbkrSession`(`acquire()` 0→1 연결, `release()` 1→0 해제, `ensure_connected()` 직렬화 및 재접속 후 `reqMarketDataType(1)` 자동 복원)** 을 정의해 `feed.stop()`이 `broker.stop()`보다 먼저 호출되거나 재접속과 주문이 경합해도 안전하게 동작하며, 테스트에서는 `FakeIbClient`를 주입합니다.
- **API 엔드포인트(TR) 1개당 필수 검증 6대 케이스**:
  1. **정상 응답 파싱**: 실 응답 포맷 → 표준 `OrderEvent` / `Position` / `AccountBalance` / `MinuteBar` 변환 정확성
  2. **비즈니스 예외**: 부분체결, 주문거부, 잔고/증거금 부족, 호가 단위 오류, 장외 시간 거부
  3. **전송 장애 복원**: HTTP 429(레이트리밋) / 5xx / 소켓 타임아웃 / 네트워크 예외 시 Fail-Closed 및 재시도 경계
  4. **인증 만료 복구**: 토큰 만료(401 / 만료 코드) 응답 시 `TokenManager` 자동 재발급(`.lock` 사이드카 포함) 후 1회 재시도
  5. **WS 단절·재접속·백필**: 연결 끊김 → 재구독 복구 → 재접속 구간 백필 바에 `is_backfill=True` 태깅
  6. **멀티 계정 격리**: 타 계좌 `account_no`(10자리 정규화 포함) 체결·포지션 프레임 차단 및 `<14` 필드 불량 프레임 드롭
- **녹화 픽스처 저장소 (`tests/fixtures/{vendor}/`)**: 계좌번호·앱키·토큰을 마스킹한 실제 증권사 REST/WS 응답 샘플 보관.

#### Tier 2 — 범용 포트 계약 테스트 (`tests/contracts/`)
- `test_broker_port_contract.py`와 `test_feed_port_contract.py`에 모든 어댑터(`sim_spot`, `sim_futures`, `kis_kr_spot`, `kis_us_futures`, `ibkr_us_futures`, 향후 `ibkr_us_spot`, `kiwoom_kr_spot`, `meritz_kr_spot`, `kis_kr_futures`)를 `parametrize`로 연결해 20+ 공통 불변량(라이프사이클, `capabilities()`, `query_ok=False` Fail-Closed, 서킷브레이커 중 `reduce_only=True` 통과, 타 계좌 필터링, 킬스위치)을 자동 검증합니다.

#### Tier 3 — 안전한 실/모의 API 스모크 프로브 (`check-live`)
- 일반 `pytest` 스위트는 **100% 오프라인**을 유지합니다.
- 실계좌 연결 검증은 `check-live` 명령어에서 수행하며, `--probe-order`에는 다음 **실전 안전 가드**를 강제합니다:
  - **기본 모드 (읽기 전용)**: 토큰 발급 → WS/소켓 연결 → 잔고 → 원격 포지션 → 미체결 주문 → 과거 1분봉 조회 6단계 비파괴 프로브.
  - **주문 스모크 모드 (`--probe-order --yes`, 기본 `paper`/`vts` 전용 · 실계좌는 `--allow-live-probe` 추가 요구)**:
    1. 주문 전 `pre_probe = await broker.query_remote_positions()` 스냅샷을 조회해 **프로브 대상 종목에 이미 보유 포지션이 있으면 즉시 중단**(기존 오버나이트 포지션 보호), 통과 시 `qty=1` 고정 + `IMarketRules`로 거래소 가격 제한폭/Price Banding 내부(KRX 예: 하한가/기준가 대비 `-15%` 안전 구간 내 틱 반올림, CME 예: 실시간 호가 대비 Price Band 내부 패시브 가격)로 지정가 산출
    2. `try/finally` 블록으로 주문 후 미체결 확인 → 즉시 취소 + **`is_order_still_open() == False` 및 프로브 종목의 원격 포지션 변화량(`remote_qty_after - remote_qty_before`) 0 확인** (우발적 체결 발생 시 전체 포지션이 아니라 **오직 초과 체결된 `delta_qty`만** 즉시 반대매매 평탄화 + 비정상 종료코드 반환).

### 7.3 레이어별 커버리지 목표

| 레이어 | 커버리지 목표 | 강제 방식 |
|---|---|---|
| `v4/core/**` | **라인 100% + 브랜치 100%** | `--cov=v4/core --cov-branch --cov-fail-under=100` (CI/완료 게이트 필수) |
| `v4/engines/**` | 라인 **95%+** | Fake Port 주입 단독 테스트 + 골든 패리티 테스트 |
| `v4/adapters/**` | 라인 **95%+** | Fake Transport/Session + 엔드포인트별 6대 케이스 + `tests/contracts/` |
| `v4/strategies/**` | 라인 **95%+** | 단위 테스트 + 계약 감사(`audit`) + 모호봉(Dual-Bounds) 검증 |

---

## 8. 단계별 마이그레이션 로드맵 & 완료 게이트 (Phase 0 ~ Phase 4)

### Phase 0: 한국 현물 골든 기준선 고정 (Safety Net)
- **목표**: 현재 실전 운용 중인 한국 현물 전략(`all_weather`, `anchor_overnight`, `combined`)의 백테스트 결과를 불변 기준선으로 박제.
- **산출물**: `tests/golden/test_spot_golden_baseline.py` (총 거래 수, 종목/진입일시/진입가/청산일시/청산가/청산사유/순익 스냅샷 비교).
- **완료 게이트**: 현행 코드 기준 `py -3.12 -m pytest` 100% 통과 및 골든 스냅샷 확정.

### Phase 1: 공용 코어 구축 (`v4/core/`) + 코어 결함 선해소
- **목표**: `AccountProfile`(시장별 정규 키, `normalized_account_no`, `hts_id_env`/`rate_limit_tps > 0` 유한값 검증, `sim` 배타 및 `kis_us_futures` paper 차단, `ibkr_*` 비어있지 않은 엔드포인트·실행 포트 대칭 검증), `AssetClass(4종)`, `RoundingMode(3종)`, `IMarketRules`(순수 KRX 틱 수학 내재화, `SessionSchedule.timezone`/`crosses_midnight`, `InstrumentSpec.initial_margin`/`price_group`), `IBrokerPort(Sync+Async, submit_oco_orders)`, `OrderRequest(oco_group)`, `IRealtimeFeedPort`, `ISpotStrategy`/`SpotStrategyBlueprint`/`IFuturesStrategy`/`IVectorizedFuturesStrategy`, `Registry`, `v4/adapters/common/{transport,store(default_tz=None),audit,atomic_io}.py`, `.coveragerc`, `requirements.txt`(`pytest-cov>=5.0`), `v4/__init__.py`·`core/__init__.py` eager import 제거, `tests/conftest.py` 격리 및 AST 계층 격리 테스트 구축 (`v4/interfaces.py`, `v4/risk.py`, `v4/market_models.py`는 Phase 2/3 전까지 레거시 호환 래퍼 유지).
- **완료 게이트**:
  - `OrderEvent(is_entry, reduce_only)` & `ExitSignal(side)` 추가, `US_EQUITY` 서킷브레이커 `reduce_only` 누락 수정, `FixedTickFuturesMarketRules` 반올림 방향 정리, `_futures_ledger.py` & `kis_futures/broker.py:593` 피라미딩 덮어쓰기 버그 수정.
  - **`py -3.12 -m pytest tests/unit/core --cov=v4/core --cov-branch --cov-fail-under=100` 통과** 및 기존 현물/선물 전체 테스트 무결성 유지.

### Phase 2: 한국 현물 표준화 (`v4/engines/spot/`, `v4/adapters/kis/kr_spot/`)
- **목표**: `UnifiedTradingRunner` 계열을 `v4/engines/spot/`으로 정비(`broker.start()/stop()`, `ScopedBrokerAdapter` 전체 `IBrokerPort` 위임·`owns_lifecycle=False`·`SpotEnginePlugin` `root_broker.emergency_kill_switch()` 호출, `candidate_gate`/`event_handlers`/`_broker_common`/`BacktestBrokerAdapter`[`SessionSchedule.regular_close`, 양방향 `is_auction`, `supports_shorting` 기반 `submit_order`, 방향 가중 `get_balance`] 전면 양방향 안전화, `order_intents.json` 재시작 복구, 중립 `venue_hint` 전달 포함), `v4/live_cli.py`의 KIS 직접 의존 제거, KIS `app_key` 공유 `.lock` 사이드카 토큰 캐시 + `async` `TokenManager` + `KisRestClient`(`IHttpTransport`, `asyncio.to_thread` 제거) + 10자리 `normalized_account_no` 필터링(`<14` 드롭) + `v4/adapters/kis/` 내부 `KisVenueResolver.update_nxt()` 공유, `core/{krx_symbols,dynamic_features,logging}.py` 및 `core/telemetry.py`/`telemetry_writer.py` 이관·지연·계좌격리, `TickEvent`/`ScreenerCandidate` 중립화 및 aware KST 경계(`JsonPositionStore(default_tz=...)`) 적용(`v4/market_models.py` 레거시 래퍼 정리), `engine/{metrics,trade_reporter}.py` 및 `audit/{overnight,scanner,entry,exit,_audit_context,universal}_verifier.py` 정렬, `check_live_readiness.bat:18` 및 `main.py` `argparse(default=None)` 기존 CLI 별칭 유지 + `bootstrap.py` `pkgutil` 자동 탐색 적용.
- **완료 게이트**:
  - **Phase 0 골든 스냅샷과 거래·체결가·순익 0% diff (1원·1건 오차 없음)**.
  - KIS 국내현물 전 REST TR(토큰 발급/갱신 포함) / WS 채널 Fake Transport 단위 테스트 + `tests/fixtures/kis/` + `tests/contracts/` 통과.
  - `v4/core/` 100% 커버리지 & AST 격리 테스트(`audit/**` 포함) & 기존 현물/감사 테스트 100% 통과.

### Phase 3: 선물 플랫폼 재구성 (`v4/engines/futures/`, `v4/strategies/futures/`, `ibkr/`, `kis/us_futures/`)
- **목표**: `v4/engines/futures/` 3분해(`tracker.update -> gap_eod -> on_bar -> queue drain`, `TradeGroup` `leg_contracts` 다레그·다중만기, `InstrumentSpec.price_group` 기반 MTM/주문 매칭, `oco_group` 브래킷 연동, 동일 종목 단일 전략 락, 표준 EOD·`UpdateStopAction`·`execution_mode` Dual-Bounds 1:1 규칙) + 6대 Fail-Closed 안전망 + 롤오버 계약 고정(`IContractRollableFeed`), `NqQuadAlpha` 플러그인 분리(`v4/nq/data_loader.py` I/O ↔ 피처 분리), `FuturesEnginePlugin.run(start_date, end_date)` `set_date_range` 제거·직접 전달, `IBKR` `asyncio.Lock` + 참조 카운팅 `IbkrSession`·다중 루트 피드·`{7497, 4002}`/`{7496, 4001}` 일반화, `KIS 해외선물` `async` + `IClock` + `AccountProfile` + `IHttpTransport` + 공용 원장 통합, `run_nq_live.bat:21-67` & `main.py` `argparse(default=None)` 호환 수정, 2030년 만기 버그 수정, `audit/nq_verifier.py`를 `v4/app/` 주입·`v4/core/ports/strategy.py` 훅 기반으로 정비(엔진 패리티 검사는 `tests/golden/`·`tests/unit/engines/`로 분리), `tests/test_{core_api,tick_rules,audit_telemetry,trade_reporter,dynamic_features}.py` 이관·대체 완료 후 **모든 레거시 호환 래퍼(`config/settings.py` 포함) 및 전환기 re-export shim 일괄 삭제**.
- **완료 게이트**:
  - `--engine event` ↔ `--engine fast` 및 백테스트 ↔ 실전 리플레이 **진입·청산가·청산사유·Net PnL 1:1 완전 일치**.
  - `IBKR` / `KIS 해외선물` / `sim_futures` 전 API 엔드포인트 Fake Transport/Session 단위 테스트 + `tests/contracts/` 통과.
  - 10-Invariant 계약 감사 통과 & 독립 콜드 리뷰 → 회의적 검증 루프 `NO_REAL_ISSUES_FOUND`.

### Phase 4: 확장 플러그인 순차 탑재 (미국주식 · 키움 · 메리츠 · 한국선물)
- **목표**: 엔진 수정 없이 `strategies/` 및 `adapters/` 추가만으로 ① `IBKR` 미국주식(`US_EQUITY`), ② 키움 어댑터, ③ 메리츠 어댑터, ④ 한국 선물(`KR_FUTURE`: 코스피200 `101`/미니 `105`/개별주식선물)을 순차 연결.
- **완료 게이트**:
  - 각 신규 플러그인 추가 PR에서 `v4/core/`·`v4/engines/`·`v4/app/` 변경 0줄 확인.
  - 신규 증권사마다 Tier 1(Fake Transport + 픽스처 6대 케이스) + Tier 2(`tests/contracts/`) + Tier 3(`check-live`) 및 멀티 계정 동시 격리 테스트(A/B 계좌 체결·원장·프로세스 락·토큰·로그 비혼선) 통과.
