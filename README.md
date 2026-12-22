# 📈 Korea Market v4 — Anchor Overnight Systematic Trading Platform

단일 활성 전략 `anchor_overnight`(15:20 종가 단일가 진입 → 익일 08:55 시초 동시호가 청산)을 백테스트와 KIS REAL 실전 계좌에서 **동일한 전략/러너 코드**로 구동하는 모듈형 트레이딩 시스템입니다.

---

## 📁 프로젝트 구조

```text
korea-market_v4-anchor/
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
│   ├── auth.py / rate_limiter.py / dynamic_features.py / telemetry.py / utils.py
├── audit/                       # Overnight 전략 계약 검증기 (`anchor_overnight` 8대 불변량)
│   ├── overnight_verifier.py
│   └── universal_auditor.py
├── v4/                          # 통합 런타임 (DIP 포트, 러너, 전략, 리포팅, 어댑터)
│   ├── models.py / market_models.py / order_models.py / market_rules.py
│   ├── interfaces.py / ports_ext.py / audit_sink.py / risk.py / position_store.py
│   ├── runner.py / event_handlers.py / candidate_gate.py / order_executor.py
│   ├── portfolio_coordinator.py # 실전 수동 보유(external) 격리 포함
│   ├── cli.py / cli_report.py / live_cli.py
│   ├── strategy/                # anchor_scanner, anchor_scoring, anchor_entry, anchor_exit, composite, factory
│   ├── reporting/               # metrics.py, trade_reporter.py
│   └── adapters/
│       ├── backtest/            # 합성 틱 리플레이, 종가/시초 동시호가 브로커, 스크리너, 패커
│       └── kis/                 # 실전 WS/REST 피드, 브로커, 스크리너, 시초가 조회, 클럭
├── tests/                       # KIS API 계약 및 실전 전용 어댑터/브로커/CLI 테스트 (5개 스위트)
├── docs/                        # 운영 문서, KIS 테스트 가이드, RESEARCH_RESULTS.md
└── _legacy/                     # 퇴역 전략(all_weather, vcp_intraday) 및 구 v3 문서 (gitignore)
```

---

## 🛠️ CLI 사용법

```bash
# 1. 지원 전략 및 옵션 확인
py -3.12 main.py backtest --help

# 2. 장애 회고 및 필수 체크리스트 조회
py -3.12 main.py review-failures

# 3. Anchor Overnight 전략 계약 무결성 감사 (8대 불변량)
py -3.12 main.py audit --strategy anchor_overnight

# 4. Anchor Overnight 합성 틱 양 경로(dual) 백테스트
py -3.12 main.py backtest --strategy anchor_overnight --mode dual --start 20261125 --end 20261126

# 5. KIS API 계약 및 실전 어댑터 테스트 실행
py -3.12 -m pytest

# 6. 실전 사전 점검 (읽기 전용)
py -3.12 main.py check-live --env real
```

기본 및 유일한 활성 전략은 `anchor_overnight`입니다. 폐기된 연구 실험 결과는 [RESEARCH_RESULTS.md](docs/RESEARCH_RESULTS.md)에 요약되어 있으며, 퇴역 전략(`all_weather`, `vcp_intraday`)은 `_legacy/`에 보관되어 있습니다.
