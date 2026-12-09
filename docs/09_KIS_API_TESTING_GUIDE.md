# KIS Open API Testing & Contract Guide

> **Why this exists**: Mocking HTTP clients without asserting exact KIS field names allowed `"RVSN_CNCL_DVSN_CD"` (a 1-letter typo for `"RVSE_CNCL_DVSN_CD"`) to reach REAL live trading and fail with HTTP 500 `IGW00024`. The 3-layer contract gate below makes missing or mis-typed KIS API tests structurally impossible to merge silently.

---

## 1. The 3-Layer KIS API Enforcement Architecture

1. **Layer 1 — Declarative Registry ([core/kis_api_contracts.py](file:///d:/repo/korea-market_v4-anchor/core/kis_api_contracts.py))**
   - Single source of truth (`REST_API_CONTRACTS` & `WS_API_CONTRACTS`) listing every `/oauth2/` or `/uapi/` path, REAL/VTS `tr_id`, `required_request_keys`, `forbidden_request_keys`, `used_in_live`, and `live_probe_mode` (`"read_only"`, `"mutating_no_live_probe"`, `"unused"`).
2. **Layer 2 — Self-Enforcing Contract Suite ([tests/test_kis_api_contracts.py](file:///d:/repo/korea-market_v4-anchor/tests/test_kis_api_contracts.py))**
   - **AST Auto-Discovery**: Scans `core/auth.py`, `core/rest_client.py`, `config/settings.py`, and `v4/adapters/kis/*.py`. Any unregistered `/oauth2/` or `/uapi/` path or `TTTC`/`VTTC`/`FHKST`/`FHPST`/`HHKST`/`H0` TR_ID fails CI immediately.
   - **1:1 Live Transport Cases (`REST_CONTRACT_CASES`)**: Every `used_in_live=True` contract MUST have an executable case invoking the real `TokenManager` / `KISRestClient` method in both `"real"` and `"vts"` modes and asserting exact HTTP method, URL suffix, `tr_id` header, required keys, and forbidden keys.
   - **WebSocket & Crypto Gate**: Tests subscription JSON payload, `PINGPONG` echo, `AUTH_FAILED`, real AES-CBC `H0STCNI0`/`H0STCNI9` decryption, `volume_power`, `hts_id` auto-subscribe, and 30s silence watchdog.
   - **Preflight Sync Gate**: Asserts `check_live_readiness.CHECKED_READ_ONLY_APIS == live_read_only_api_names()`.
3. **Layer 3 — Live Read-Only Preflight ([check_live_readiness.py](file:///d:/repo/korea-market_v4-anchor/check_live_readiness.py))**
   - Runs every live `read_only` endpoint against KIS REAL/VTS without placing orders (`py -3.12 main.py check-live --env real`).

---

## 2. How to Add a New KIS REST API (Mandatory 4-Step Recipe)

### Step 1 — Register the Contract in `core/kis_api_contracts.py`
```python
(
    RestApiContract(
        name="get_new_ranking",
        owner="KISRestClient",
        method_name="get_new_ranking",
        http_method="GET",  # or "POST"
        path="/uapi/domestic-stock/v1/quotations/new-ranking",
        tr_id_real="FHPST00000000",
        tr_id_vts="FHPST00000000",
        required_request_keys=("FID_COND_MRKT_DIV_CODE", "FID_INPUT_ISCD"),
        forbidden_request_keys=("hashkey",),
        required_response_keys=("rt_cd", "output"),
        used_in_live=True,
        live_probe_mode="read_only",  # or "mutating_no_live_probe" for order APIs
    ),
)
```

### Step 2 — Add Executable Case to `REST_CONTRACT_CASES` in `tests/test_kis_api_contracts.py`
```python
(
    RestContractCase(
        name="get_new_ranking",
        invoke=lambda env, _: _invoke_client(env, lambda c: c.get_new_ranking("005930")),
        mock_payload={"rt_cd": "0", "output": [{"stck_shrn_iscd": "005930"}]},
        verify_result=lambda res: _assert(len(res) == 1),
    ),
)
```
*(Add an additional focused unit test for any edge cases: error `rt_cd != "0"`, empty rows, pagination, tick rounding, or fallback rules.)*

### Step 3 — Update `check_live_readiness.py` (when `used_in_live=True` & `live_probe_mode="read_only"`)
- Add a safe read-only call inside `test_quote_and_ranks` (or a dedicated check function) and print its status in `run_preflight_checks`.
- Add `"get_new_ranking"` to `CHECKED_READ_ONLY_APIS`.

### Step 4 — Verify Both Offline & Live
```powershell
py -3.12 -m pytest -q
py -3.12 main.py check-live --env real --skip-ws
```

---

## 3. How to Add a New KIS WebSocket TR
1. Add a `WsApiContract(tr_id=..., used_in_live=..., requires_subscribe=..., encrypted_push=...)` entry to `WS_API_CONTRACTS` in `core/kis_api_contracts.py`.
2. Verify `test_ws_subscribe_payload_schema` passes and add a frame-parsing / dispatch test in `tests/test_kis_api_contracts.py`.
