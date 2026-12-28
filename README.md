# 📈 Korea Market v4 — Unified Modular Systematic Trading Platform

5개 활성 전략(`nxt_pm_panic_mr`, `open_panic_mr`, `krx_open_panic_mr`, `day2_gapdown`, `anchor_overnight`)을 백테스트와 KIS REAL 실전 계좌에서 **동일한 전략/러너 코드**로 구동하는 모듈형 트레이딩 시스템입니다.

---

## 📁 프로젝트 구조

```text
korea-market_v4-intraday/
├── main.py                      # 단일 CLI 엔트리포인트 (backtest / audit / live / check-live / pack-data / review-failures)
├── check_live_readiness.py      # KIS REAL/VTS 읽기 전용 사전 점검 스크립트
├── run_live.bat / check_live_readiness.bat
├── config/
│   └── settings.py              # KIS VTS/REAL 엔드포인트 및 환경 설정
├── core/                        # KIS REST/OAuth/계약/KRX 호가/종목/텔레메트리/공용 유틸
│   ├── kis_api_contracts.py     # KIS REST/WS API 선언형 계약 레지스트리 (SSOT)
│   ├── krx_ticks.py             # KRX 7단계 호가 단위 반올림 및 스텝 유틸
│   ├── krx_symbols.py           # KRX 마스터 & NXT 종목 메타데이터
│   ├── rest_client.py           # KIS REST 클라이언트 (토큰 버킷·재시도·텔레메트리)
│   └── auth.py / rate_limiter.py / dynamic_features.py / telemetry.py / utils.py
├── engine/                      # 통합 런타임 (DIP 포트, 러너, 코디네이터, 리스크, CLI)
│   ├── models.py / market_models.py / order_models.py / market_rules.py
│   ├── interfaces.py / ports_ext.py / audit_sink.py / risk.py / position_store.py
│   ├── runner.py / event_handlers.py / candidate_gate.py / order_executor.py
│   ├── portfolio_coordinator.py # 실전 수동 보유(external) 격리 포함
│   └── cli.py / cli_report.py / live_cli.py
├── strategy/                    # 조립형 전략 레고 블록 (SRP <= 300줄, Pure Sync Zero-I/O)
│   ├── composite.py / factory.py
│   ├── anchor/                  # anchor_overnight (15:20 종가 → 익일 08:30/08:55)
│   ├── day2/                    # day2_gapdown (09:15 → 11:15)
│   ├── open_panic/              # open_panic_mr (08:59 → 09:10)
│   ├── krx_open_panic/          # krx_open_panic_mr (09:02 → 09:10, KRX 단독)
│   └── nxt_pm_panic/            # nxt_pm_panic_mr (08:02 → 08:30, NXT 프리마켓)
├── adapters/                    # DIP 구현 어댑터 (백테스트 / KIS 실전)
│   ├── backtest/                # 합성 틱 리플레이, 동시호가/지정가 브로커, 스크리너, 패커
│   └── kis/                     # 실전 WS/REST 피드, 브로커, 스크리너, 시초가 조회, 클럭
├── reporting/                   # 백테스트 메트릭 및 리포터 (metrics.py, trade_reporter.py)
├── audit/                       # 전략별 8대 불변량 계약 검증기 (40/40)
│   ├── universal_auditor.py / _common.py
│   └── overnight_verifier.py / intraday_verifier.py / open_panic_verifier.py / krx_nxt_panic_verifier.py
├── tests/                       # KIS API 계약 및 전략/어댑터/브로커/CLI 단위·통합 테스트
└── docs/                        # 운영 문서, 아키텍처 스펙, KIS 테스트 가이드, RESEARCH_RESULTS.md
```

---

## 🛠️ CLI 사용법

```bash
# 1. 지원 전략 및 옵션 확인
py -3.12 main.py backtest --help

# 2. 장애 회고 및 필수 체크리스트 조회
py -3.12 main.py review-failures

# 3. 전체 5전략 계약 무결성 감사 (5 × 8 = 40개 불변량)
py -3.12 main.py audit --strategy all

# 4. 통합 포트폴리오 백테스트 (비관적 체결)
py -3.12 main.py backtest --strategy all --mode pessimistic --start 2026-12-01 --end 2026-12-23

# 5. KIS API 계약 및 실전 어댑터 테스트 실행
py -3.12 -m pytest

# 6. 실전 사전 점검 (읽기 전용)
py -3.12 main.py check-live --env real --skip-ws

# 7. 실전 가동 (KIS REAL)
py -3.12 main.py live --strategy all --yes
```

폐기된 연구 실험 결과는 [RESEARCH_RESULTS.md](docs/RESEARCH_RESULTS.md)에 요약되어 있습니다.
