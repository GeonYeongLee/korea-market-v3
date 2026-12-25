"""
Self-Enforcing KIS Open API Contract Test Suite for Korea Market v4.

Enforces 4 structural gates:
  1. AST Auto-Discovery: Every `/oauth2/` & `/uapi/` path and every KIS TR_ID in
     `core/` and `v4/adapters/kis/` MUST be registered in `core/kis_api_contracts.py`.
  2. 100% Live REST Transport Verification: Every `used_in_live=True` contract in
     `REST_API_CONTRACTS` MUST have an executable case in `REST_CONTRACT_CASES`
     verifying URL, HTTP method, REAL/VTS `tr_id`, required/forbidden keys, and parsing.
  3. 100% Live WebSocket Contract Verification: Subscription JSON, PINGPONG,
     AUTH_FAILED, AES-CBC `H0STCNI0`/`H0STCNI9` decryption, tick volume_power,
     auto-subscribe with `hts_id`, and 30s silence watchdog.
  4. Preflight Parity Gate: `check_live_readiness.CHECKED_READ_ONLY_APIS` MUST
     exactly match `live_read_only_api_names()`.
"""

from __future__ import annotations

import ast
import asyncio
import base64
import json
import re
import time as pytime
from collections.abc import Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import check_live_readiness
from config.settings import KISEndpoints, Settings
from core.auth import TokenManager
from core.kis_api_contracts import (
    REST_API_CONTRACTS,
    WS_API_CONTRACTS,
    RestApiContract,
    all_registered_paths,
    all_registered_tr_ids,
    live_read_only_api_names,
    live_rest_contracts,
)
from core.rate_limiter import RateLimiter
from core.rest_client import KISRestClient
from v4.adapters.kis.feed import KisRealtimeFeed
from v4.adapters.kis.feed_parser import (
    build_ws_sub_payload,
    parse_execution_notice,
    parse_tick_records,
    parse_ws_control_frame,
)
from v4.adapters.kis.ws_session import (
    handle_ws_raw_message,
    run_pulse_and_watchdog_loop,
    run_ws_loop,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
_PATH_RE = re.compile(r"(/(?:oauth2|uapi)/[A-Za-z0-9_./-]+)")
_TR_ID_RE = re.compile(r"^(?:TTTC|VTTC|FHKST|FHPST|FHKUP|HHKST|H0)[A-Z0-9]{4,8}$")

_GUIDE_HINT = (
    "Follow docs/09_KIS_API_TESTING_GUIDE.md:\n"
    "  (1) Register contract in core/kis_api_contracts.py,\n"
    "  (2) Add executable transport test case to REST_CONTRACT_CASES in tests/test_kis_api_contracts.py,\n"
    "  (3) If used_in_live=True & read-only, add live check + name to CHECKED_READ_ONLY_APIS in check_live_readiness.py."
)


def _runtime_kis_files() -> list[Path]:
    files = [
        REPO_ROOT / "core" / "auth.py",
        REPO_ROOT / "core" / "rest_client.py",
        REPO_ROOT / "config" / "settings.py",
    ]
    files.extend(sorted((REPO_ROOT / "v4" / "adapters" / "kis").glob("*.py")))
    return files


def _collect_runtime_strings(path: Path) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    doc_ids: set[int] = set()
    for node in ast.walk(tree):
        if (
            isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and node.body
        ):
            first = node.body[0]
            if (
                isinstance(first, ast.Expr)
                and isinstance(first.value, ast.Constant)
                and isinstance(first.value.value, str)
            ):
                doc_ids.add(id(first.value))

    strings: list[str] = []
    for node in ast.walk(tree):
        if id(node) in doc_ids:
            continue
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            strings.append(node.value)
        elif isinstance(node, ast.JoinedStr):
            joined = "".join(
                v.value
                for v in node.values
                if isinstance(v, ast.Constant) and isinstance(v.value, str)
            )
            if joined:
                strings.append(joined)
    return strings


def _discover_runtime_paths_and_trs() -> tuple[set[str], set[str]]:
    paths: set[str] = set()
    tr_ids: set[str] = set()
    for file_path in _runtime_kis_files():
        for raw_str in _collect_runtime_strings(file_path):
            m_path = _PATH_RE.search(raw_str)
            if m_path:
                paths.add(m_path.group(1))
            cleaned = raw_str.strip()
            if _TR_ID_RE.fullmatch(cleaned):
                tr_ids.add(cleaned)
    return paths, tr_ids


def _make_settings(env: str = "real") -> Settings:
    return Settings(
        env=env,
        kis_env=env,
        kis_is_virtual=(env == "vts"),
        app_key="test_app_key",
        app_secret="test_app_secret",
        account_no="12345678",
        cano="12345678",
        account_prdt_cd="01",
        hts_id="test_hts_id",
    )


def _make_client(env: str = "real") -> KISRestClient:
    return KISRestClient(
        cfg=_make_settings(env), limiter=RateLimiter(rate=10_000.0, capacity=1000.0)
    )


# =============================================================================
# Gate 1: AST Auto-Discovery & Registry Consistency
# =============================================================================


def test_ast_all_kis_endpoints_and_trs_are_registered() -> None:
    """Fails immediately if an AI adds a KIS URL path or TR_ID without registering its contract."""
    discovered_paths, discovered_tr_ids = _discover_runtime_paths_and_trs()
    reg_paths = all_registered_paths()
    reg_trs = all_registered_tr_ids()

    unregistered_paths = sorted(discovered_paths - reg_paths)
    stale_paths = sorted(reg_paths - discovered_paths)
    assert not unregistered_paths, (
        f"Unregistered KIS REST paths detected: {unregistered_paths}\n{_GUIDE_HINT}"
    )
    assert not stale_paths, (
        f"Stale REST paths in core/kis_api_contracts.py not found in code: {stale_paths}"
    )

    unregistered_trs = sorted(discovered_tr_ids - reg_trs)
    stale_trs = sorted(reg_trs - discovered_tr_ids)
    assert not unregistered_trs, (
        f"Unregistered KIS TR_IDs detected: {unregistered_trs}\n{_GUIDE_HINT}"
    )
    assert not stale_trs, (
        f"Stale TR_IDs in core/kis_api_contracts.py not found in code: {stale_trs}"
    )


def test_registered_methods_and_settings_trs_match_contracts() -> None:
    """Verifies every RestApiContract points to a real method and matches Settings TR definitions."""
    owners = {"TokenManager": TokenManager, "KISRestClient": KISRestClient}
    contracts_by_name = {c.name: c for c in REST_API_CONTRACTS}
    assert len(contracts_by_name) == len(REST_API_CONTRACTS), (
        "Duplicate contract name in REST_API_CONTRACTS"
    )

    for c in REST_API_CONTRACTS:
        cls = owners[c.owner]
        assert callable(getattr(cls, c.method_name, None)), (
            f"{c.owner}.{c.method_name} missing for contract {c.name}"
        )

    ep_real = KISEndpoints.create("real")
    ep_vts = KISEndpoints.create("vts")
    ep_map = {
        "order_cash_buy": ("tr_buy",),
        "order_cash_sell": ("tr_sell",),
        "order_cancel": ("tr_cancel",),
        "get_balance": ("tr_balance",),
        "inquire_daily_ccld": ("tr_ccld",),
    }
    for name, (attr,) in ep_map.items():
        c = contracts_by_name[name]
        assert getattr(ep_real, attr) == c.tr_id_real
        assert getattr(ep_vts, attr) == c.tr_id_vts


# =============================================================================
# Gate 2: 100% Live REST Transport-Level Contract Verification
# =============================================================================


@dataclass(frozen=True)
class RestContractCase:
    name: str
    invoke: Callable[[str, Path], Any]
    mock_payload: dict[str, Any]
    verify_result: Callable[[Any], None]


def _invoke_auth_token(env: str, tmp_path: Path) -> str:
    cfg = _make_settings(env)
    cfg.token_cache_dir = tmp_path / f"tokens_{env}"
    return TokenManager(cfg).get_access_token(force_refresh=True)


def _invoke_auth_approval(env: str, tmp_path: Path) -> str:
    cfg = _make_settings(env)
    cfg.token_cache_dir = tmp_path / f"tokens_{env}"
    return TokenManager(cfg).get_approval_key(force_refresh=True)


def _invoke_client(env: str, fn: Callable[[KISRestClient], Any]) -> Any:
    client = _make_client(env)
    with (
        patch.object(client.token_mgr, "get_access_token", return_value="dummy_token"),
        patch("core.rest_client.get_nxt_symbols", return_value={"005930"}),
    ):
        return fn(client)


REST_CONTRACT_CASES: tuple[RestContractCase, ...] = (
    RestContractCase(
        name="get_access_token",
        invoke=_invoke_auth_token,
        mock_payload={"access_token": "tok_xyz", "expires_in": 86400},
        verify_result=lambda res: _assert(res == "tok_xyz"),
    ),
    RestContractCase(
        name="get_approval_key",
        invoke=_invoke_auth_approval,
        mock_payload={"approval_key": "app_xyz"},
        verify_result=lambda res: _assert(res == "app_xyz"),
    ),
    RestContractCase(
        name="get_volume_rank",
        invoke=lambda env, _: _invoke_client(
            env,
            lambda c: c.get_volume_rank(
                market="0000", rank_sort="3", market_div="UN", exclude_target="0000101101"
            ),
        ),
        mock_payload={
            "rt_cd": "0",
            "output": [
                {"mksc_shrn_iscd": "005930", "acml_tr_pbmn": "200000000", "acml_vol": "1000"}
            ],
        },
        verify_result=lambda res: _assert(len(res) == 1 and res[0]["_tot_to"] == 400_000_000.0),
    ),
    RestContractCase(
        name="get_current_price",
        invoke=lambda env, _: _invoke_client(
            env, lambda c: c.get_current_price("005930", market_div="J")
        ),
        mock_payload={"rt_cd": "0", "output": {"stck_prpr": "75000", "stck_sdpr": "74000"}},
        verify_result=lambda res: _assert(res["stck_prpr"] == "75000"),
    ),
    RestContractCase(
        name="get_orderbook",
        invoke=lambda env, _: _invoke_client(
            env, lambda c: c.get_orderbook("005930", market_div="J")
        ),
        mock_payload={
            "rt_cd": "0",
            "output1": {
                "askp1": "76000",
                "askp_rsqn1": "120",
                "bidp1": "75900",
                "bidp_rsqn1": "340",
            },
        },
        verify_result=lambda res: _assert(res["askp1"] == "76000" and res["bidp1"] == "75900"),
    ),
    RestContractCase(
        name="get_expected_open_price",
        invoke=lambda env, _: _invoke_client(
            env, lambda c: c.get_expected_open_price("005930", market_div="J")
        ),
        mock_payload={
            "rt_cd": "0",
            "output2": {
                "stck_sdpr": "79000",
                "antc_cnpr": "74000",
                "antc_cntg_vrss": "-5000",
                "antc_cntg_vrss_sign": "5",
                "antc_vol": "12000",
            },
        },
        verify_result=lambda res: _assert(
            res["stck_sdpr"] == "79000"
            and res["antc_cnpr"] == "74000"
            and res["antc_cntg_vrss"] == "-5000"
            and res["antc_cntg_vrss_sign"] == "5"
            and res["antc_vol"] == "12000"
        ),
    ),
    RestContractCase(
        name="get_daily_bars",
        invoke=lambda env, _: _invoke_client(
            env, lambda c: c.get_daily_bars("005930", days=90, market_div="J")
        ),
        mock_payload={
            "rt_cd": "0",
            "output2": [{"stck_bsop_date": "20261204", "stck_hgpr": "76000"}],
        },
        verify_result=lambda res: _assert(len(res) == 1 and res[0]["stck_hgpr"] == "76000"),
    ),
    RestContractCase(
        name="get_index_daily_bars",
        invoke=lambda env, _: _invoke_client(
            env, lambda c: c.get_index_daily_bars("0001", days=45)
        ),
        mock_payload={
            "rt_cd": "0",
            "output2": [
                {
                    "stck_bsop_date": "20261223",
                    "bstp_nmix_oprc": "2600.50",
                    "bstp_nmix_prpr": "2615.20",
                }
            ],
        },
        verify_result=lambda res: _assert(
            len(res) == 1
            and res[0]["bstp_nmix_oprc"] == "2600.50"
            and res[0]["bstp_nmix_prpr"] == "2615.20"
        ),
    ),
    RestContractCase(
        name="get_today_minute_bars",
        invoke=lambda env, _: _invoke_client(
            env,
            lambda c: c.get_today_minute_bars(
                "005930", to_hour="100000", market_div="J", allow_fallback=False
            ),
        ),
        mock_payload={
            "rt_cd": "0",
            "output2": [{"stck_cntg_hour": "095900", "cntg_vol": "120", "stck_prpr": "75000"}],
        },
        verify_result=lambda res: _assert(len(res) == 1 and res[0]["stck_cntg_hour"] == "095900"),
    ),
    RestContractCase(
        name="get_condition_search_result",
        invoke=lambda env, _: _invoke_client(env, lambda c: c.get_condition_search_result(seq="1")),
        mock_payload={
            "rt_cd": "0",
            "output2": [{"code": "005930", "name": "삼성전자", "price": "75000"}],
        },
        verify_result=lambda res: _assert(len(res) == 1 and res[0]["code"] == "005930"),
    ),
    RestContractCase(
        name="get_balance",
        invoke=lambda env, _: _invoke_client(env, lambda c: c.get_balance()),
        mock_payload={
            "rt_cd": "0",
            "output1": [{"pdno": "005930"}],
            "output2": [{"dnca_tot_amt": "1000000"}],
        },
        verify_result=lambda res: _assert(
            res["holdings"][0]["pdno"] == "005930" and res["summary"]["dnca_tot_amt"] == "1000000"
        ),
    ),
    RestContractCase(
        name="order_cash_buy",
        invoke=lambda env, _: _invoke_client(
            env, lambda c: c.order_cash_buy("005930", qty=5, price=50000, order_type="00")
        ),
        mock_payload={"rt_cd": "0", "output": {"ODNO": "B001"}},
        verify_result=lambda res: _assert(res["output"]["ODNO"] == "B001"),
    ),
    RestContractCase(
        name="order_cash_sell",
        invoke=lambda env, _: _invoke_client(
            env, lambda c: c.order_cash_sell("005930", qty=5, price=50500, order_type="00")
        ),
        mock_payload={"rt_cd": "0", "output": {"ODNO": "S001"}},
        verify_result=lambda res: _assert(res["output"]["ODNO"] == "S001"),
    ),
    RestContractCase(
        name="order_cancel",
        invoke=lambda env, _: _invoke_client(
            env,
            lambda c: c.order_cancel(
                "B001", org_no="91252", qty=0, cancel_all=True, exchange="KRX", symbol="005930"
            ),
        ),
        mock_payload={"rt_cd": "0", "msg1": "OK"},
        verify_result=lambda res: _assert(res["rt_cd"] == "0"),
    ),
    RestContractCase(
        name="inquire_daily_ccld",
        invoke=lambda env, _: _invoke_client(
            env, lambda c: c.inquire_daily_ccld(order_no="B001", symbol="005930", ccld_dvsn="00")
        ),
        mock_payload={"rt_cd": "0", "output1": [{"odno": "B001", "pdno": "005930"}]},
        verify_result=lambda res: _assert(len(res) == 1 and res[0]["odno"] == "B001"),
    ),
    RestContractCase(
        name="inquire_psbl_order",
        invoke=lambda env, _: _invoke_client(
            env, lambda c: c.inquire_psbl_order(symbol="005930", price=0, order_type="01")
        ),
        mock_payload={
            "rt_cd": "0",
            "output": {
                "ord_psbl_cash": "762151",
                "nrcvb_buy_amt": "4285142",
                "max_buy_amt": "4285142",
            },
        },
        verify_result=lambda res: _assert(
            res["ord_psbl_cash"] == "762151"
            and res["nrcvb_buy_amt"] == "4285142"
            and res["max_buy_amt"] == "4285142"
        ),
    ),
)


def _assert(cond: bool) -> None:
    assert cond


def test_every_live_rest_contract_has_transport_case() -> None:
    """Enforces 1:1 parity between live REST contracts and executable transport test cases."""
    live_names = {c.name for c in live_rest_contracts()}
    case_names = {c.name for c in REST_CONTRACT_CASES}
    missing = sorted(live_names - case_names)
    extra = sorted(case_names - live_names)
    assert not missing, f"Live REST contracts missing REST_CONTRACT_CASES: {missing}\n{_GUIDE_HINT}"
    assert not extra, f"REST_CONTRACT_CASES entries not in live_rest_contracts(): {extra}"


def test_live_rest_api_transport_contract(tmp_path: Path) -> None:
    """Exercises real TokenManager/KISRestClient methods and validates exact URL, TR_ID, and payload keys."""
    contracts_by_name = {c.name: c for c in REST_API_CONTRACTS}

    for case in REST_CONTRACT_CASES:
        contract: RestApiContract = contracts_by_name[case.name]
        for env in ("real", "vts"):
            captured: list[dict[str, Any]] = []

            def _fake_call(method: str, _captured=captured, _payload=case.mock_payload):
                def _inner(
                    url: str,
                    headers: dict[str, str] | None = None,
                    params: Any = None,
                    json: Any = None,
                    timeout: int = 10,
                ):
                    _captured.append(
                        {
                            "method": method,
                            "url": url,
                            "headers": dict(headers or {}),
                            "params": params,
                            "json": json,
                        }
                    )
                    resp = MagicMock()
                    resp.status_code = 200
                    resp.json.return_value = _payload
                    return resp

                return _inner

            ctx = f"[{case.name}/{env}]"
            with (
                patch("core.auth.requests.post", side_effect=_fake_call("POST")),
                patch("requests.Session.get", side_effect=_fake_call("GET")),
                patch("requests.Session.post", side_effect=_fake_call("POST")),
            ):
                result = case.invoke(env, tmp_path / f"{case.name}_{env}")

            case.verify_result(result)
            assert captured, f"{ctx} No HTTP call captured"
            expected_tr = contract.tr_id_real if env == "real" else contract.tr_id_vts

            for call in captured:
                assert call["method"] == contract.http_method, (
                    f"{ctx} method mismatch: {call['method']} != {contract.http_method}"
                )
                assert call["url"].endswith(contract.path), (
                    f"{ctx} {call['url']} does not end with {contract.path}"
                )
                hdr_lower = {k.lower(): v for k, v in call["headers"].items()}
                if expected_tr is not None:
                    assert hdr_lower.get("tr_id") == expected_tr, (
                        f"{ctx} tr_id mismatch: {hdr_lower.get('tr_id')} != {expected_tr}"
                    )
                for fk in contract.forbidden_request_keys:
                    assert fk.lower() not in hdr_lower, f"{ctx} forbidden header {fk!r} present"

                payload = call["params"] if contract.http_method == "GET" else call["json"]
                assert isinstance(payload, dict), f"{ctx} payload is not a dict: {payload!r}"
                for rk in contract.required_request_keys:
                    assert rk in payload, (
                        f"{ctx} Missing required key {rk!r} in payload: {payload}"
                    )
                for fk in contract.forbidden_request_keys:
                    assert fk not in payload, (
                        f"{ctx} Forbidden key {fk!r} present in payload: {payload}"
                    )


def test_token_manager_cache_expiry_and_error_contracts(tmp_path: Path) -> None:
    """Verifies file cache reuse, <60m refresh, and HTTP/payload errors on TokenManager."""
    cfg = _make_settings("real")
    cfg.token_cache_dir = tmp_path / "tokens"
    tm = TokenManager(cfg)

    ok_resp = MagicMock(status_code=200)
    ok_resp.json.return_value = {"access_token": "tok_1", "expires_in": 86400}
    with patch("core.auth.requests.post", return_value=ok_resp) as mock_post:
        assert tm.get_access_token() == "tok_1"
        assert tm.get_access_token() == "tok_1"
        assert mock_post.call_count == 1

    near_exp = (datetime.now() + timedelta(minutes=30)).isoformat()
    tm._atomic_write_json(tm._token_cache_file, {"access_token": "old_tok", "expires_at": near_exp})
    fresh_resp = MagicMock(status_code=200)
    fresh_resp.json.return_value = {"access_token": "tok_fresh", "expires_in": 86400}
    with patch("core.auth.requests.post", return_value=fresh_resp) as mock_post:
        assert tm.get_access_token() == "tok_fresh"
        assert mock_post.call_count == 1

    err_resp = MagicMock(status_code=403)
    err_resp.json.return_value = {"error_description": "Invalid credentials"}
    with patch("core.auth.requests.post", return_value=err_resp):
        with pytest.raises(RuntimeError, match="Invalid credentials"):
            tm.get_access_token(force_refresh=True)
        with pytest.raises(RuntimeError, match="Invalid credentials"):
            tm.get_approval_key(force_refresh=True)

    missing_resp = MagicMock(status_code=200)
    missing_resp.json.return_value = {}
    with patch("core.auth.requests.post", return_value=missing_resp):
        with pytest.raises(RuntimeError, match="access_token"):
            tm.get_access_token(force_refresh=True)
        with pytest.raises(RuntimeError, match="approval_key"):
            tm.get_approval_key(force_refresh=True)


def test_rest_client_minute_bars_psearch_sor_and_429_contracts() -> None:
    """Covers minute-bar clamp/filter/fallback, psearch MCA05918, SOR->KRX retry, and HTTP 429."""
    client = _make_client("real")

    # 1. Minute bars: clamp >153000, filter cntg_vol==0, fallback J->UN when allow_fallback=True
    calls: list[str] = []

    def _mock_min_get(url, headers=None, params=None, timeout=5):
        calls.append(f"{params['FID_COND_MRKT_DIV_CODE']}:{params['FID_INPUT_HOUR_1']}")
        resp = MagicMock(status_code=200)
        if params["FID_COND_MRKT_DIV_CODE"] == "J":
            resp.json.return_value = {
                "rt_cd": "0",
                "output2": [{"stck_cntg_hour": "090100", "cntg_vol": "0"}],
            }
        else:
            resp.json.return_value = {
                "rt_cd": "0",
                "output2": [{"stck_cntg_hour": "090100", "cntg_vol": "50"}],
            }
        return resp

    with (
        patch.object(client.token_mgr, "get_access_token", return_value="tok"),
        patch.object(client.session, "get", side_effect=_mock_min_get),
    ):
        bars = client.get_today_minute_bars(
            "005930", to_hour="160000", market_div="J", allow_fallback=True
        )
        assert len(bars) == 1 and calls == ["J:153000", "UN:153000"]
        calls.clear()
        bars_no_fb = client.get_today_minute_bars(
            "005930", to_hour="160000", market_div="J", allow_fallback=False
        )
        assert bars_no_fb == [] and calls == ["J:153000"]

    # 2. Condition search MCA05918 empty result & seq="0"/"1"
    mca_resp = MagicMock(status_code=200)
    mca_resp.json.return_value = {"rt_cd": "1", "msg_cd": "MCA05918", "msg1": "종목없음"}
    with (
        patch.object(client.token_mgr, "get_access_token", return_value="tok"),
        patch.object(client.session, "get", return_value=mca_resp) as m_get,
    ):
        assert client.get_condition_search_result("0") == []
        assert m_get.call_args[1]["params"]["seq"] == "0"

    # 3. Internal _submit_cash_order SOR -> KRX retry and _order_exchanges caching
    r_sor = MagicMock(status_code=200)
    r_sor.json.return_value = {"rt_cd": "1", "msg1": "SOR 주문불가"}
    r_krx = MagicMock(status_code=200)
    r_krx.json.return_value = {"rt_cd": "0", "output": {"ODNO": "KRX99"}}
    with (
        patch.object(client.token_mgr, "get_access_token", return_value="tok"),
        patch("core.rest_client.get_nxt_symbols", return_value={"005930"}),
        patch.object(client.session, "post", side_effect=[r_sor, r_krx]) as m_post,
    ):
        res = client.order_cash_buy("005930", qty=1, price=50000, order_type="00")
        assert res["rt_cd"] == "0" and client._order_exchanges["KRX99"] == "KRX"
        assert [c[1]["json"]["EXCG_ID_DVSN_CD"] for c in m_post.call_args_list] == ["SOR", "KRX"]

    # 4. HTTP 429 rate-limit retry in _send_request
    r_429 = MagicMock(status_code=429)
    r_429.json.return_value = {"rt_cd": "1", "msg_cd": "EGW00201", "msg1": "Rate limit"}
    r_ok = MagicMock(status_code=200)
    r_ok.json.return_value = {"rt_cd": "0", "output": {}}
    with (
        patch.object(client.session, "get", side_effect=[r_429, r_ok]) as m_get,
        patch("core.rest_client.time.sleep", return_value=None),
    ):
        resp = client._send_request("GET", "https://api.test/429")
        assert resp.status_code == 200 and m_get.call_count == 2


# =============================================================================
# Gate 3: 100% Live WebSocket Contract Verification
# =============================================================================


def test_ws_subscribe_payload_schema() -> None:
    """Verifies subscription JSON structure for every subscribable WS TR_ID."""
    for ws_contract in (c for c in WS_API_CONTRACTS if c.requires_subscribe):
        payload = json.loads(build_ws_sub_payload("005930", ws_contract.tr_id, "1", "approval_tok"))
        for hk in ws_contract.required_sub_header_keys:
            assert hk in payload["header"], f"[{ws_contract.tr_id}] missing header key {hk!r}"
        for ik in ws_contract.required_sub_input_keys:
            assert ik in payload["body"]["input"], f"[{ws_contract.tr_id}] missing input key {ik!r}"
        assert payload["body"]["input"]["tr_id"] == ws_contract.tr_id


def test_ws_control_frames_tick_power_and_aes_cni_decryption() -> None:
    """Covers PINGPONG, AUTH_FAILED, AES key/IV extraction, encrypted H0STCNI0, and tick volume_power."""
    assert parse_ws_control_frame(json.dumps({"header": {"tr_id": "PINGPONG"}})) == {
        "pingpong": True,
        "tr_id": "PINGPONG",
    }
    for code in ("OPSP0011", "OPSP0012", "OPSP0013"):
        ctrl = parse_ws_control_frame(
            json.dumps({"header": {"tr_id": "H0STCNT0"}, "body": {"msg_cd": code, "msg1": "err"}})
        )
        assert ctrl["auth_failed"] is True

    ack = parse_ws_control_frame(
        json.dumps(
            {
                "header": {"tr_id": "H0STCNI0"},
                "body": {
                    "output": {"key": "12345678901234567890123456789012", "iv": "1234567890123456"}
                },
            }
        )
    )
    key, iv = ack["aes_key"], ack["aes_iv"]
    assert key == "12345678901234567890123456789012" and iv == "1234567890123456"

    # Real AES-CBC decryption test on H0STCNI0 (enc_flag="1") + non-fill filtering (fields[13] != "2")
    try:
        from Cryptodome.Cipher import AES
        from Cryptodome.Util.Padding import pad
    except ImportError:
        from Crypto.Cipher import AES
        from Crypto.Util.Padding import pad

    def _enc(plain: str) -> str:
        cipher = AES.new(key.encode("utf-8"), AES.MODE_CBC, iv.encode("utf-8"))
        return base64.b64encode(cipher.encrypt(pad(plain.encode("utf-8"), AES.block_size))).decode(
            "utf-8"
        )

    fill_plain = "^".join(
        [
            "cust",
            "6781872601",
            "0001234",
            "0",
            "02",
            "0",
            "0",
            "A005930",
            "005930",
            "5",
            "75000",
            "0",
            "0",
            "2",
        ]
    )
    parsed = parse_execution_notice("1", _enc(fill_plain), key, iv)
    assert parsed == {
        "account_no": "6781872601",
        "order_no": "0001234",
        "symbol": "005930",
        "side": "BUY",
        "qty": 5,
        "price": 75000.0,
    }

    fill_with_time = "^".join(
        [
            "cust",
            "6781872601",
            "0001235",
            "0",
            "02",
            "0",
            "0",
            "A049480",
            "049480",
            "733",
            "2710",
            "090700",
            "0",
            "2",
        ]
    )
    parsed_timed = parse_execution_notice("1", _enc(fill_with_time), key, iv)
    assert parsed_timed is not None and parsed_timed["exec_time"] == "090700"

    # Official H0STCNI0 schema: [8]=STCK_SHRN_ISCD takes precedence over numeric [7]=ODER_COND
    fill_idx8 = "^".join(
        [
            "cust", "6781872601", "0001236", "000999", "02", "0", "0",
            "000001", "005930", "10", "75000", "090800", "0", "2",
        ]
    )
    parsed_idx8 = parse_execution_notice("1", _enc(fill_idx8), key, iv)
    assert parsed_idx8 is not None and parsed_idx8["symbol"] == "005930"

    # Official TTTC0081R mixed-case `excg_id_dvsn_Cd` and `ord_orgno` key extraction
    from v4.adapters.kis.broker_orders import extract_ccld_exchanges, extract_ccld_org_nos

    ccld_rows = [{"odno": "0001236", "pdno": "005930", "ord_orgno": "06010", "excg_id_dvsn_Cd": "SOR"}]
    assert extract_ccld_org_nos(ccld_rows) == {"0001236": "06010"}
    assert extract_ccld_exchanges(ccld_rows) == {"0001236": "SOR"}

    ack_only = "^".join(
        [
            "cust",
            "6781872601",
            "0001234",
            "0",
            "02",
            "0",
            "0",
            "A005930",
            "005930",
            "5",
            "75000",
            "0",
            "0",
            "1",
        ]
    )
    assert parse_execution_notice("1", _enc(ack_only), key, iv) is None

    # Tick volume_power from fields [19]/[20] (buy/sell ratio) and [18] fallback
    base_dt = datetime(2026, 12, 7, 9, 5, 0)
    f_ratio = [
        "005930",
        "090501",
        "75000",
        "0",
        "0",
        "0",
        "74500",
        "74000",
        "75500",
        "73900",
        "75100",
        "75000",
        "10",
        "100",
        "7500000",
        "0",
        "0",
        "0",
        "110.0",
        "100",
        "150",
    ]
    ticks_r = parse_tick_records("H0UNCNT0", 1, "^".join(f_ratio), base_dt)
    assert len(ticks_r) == 1 and ticks_r[0].volume_power == pytest.approx(150.0)

    f_cttr = [
        "005930",
        "090501",
        "75000",
        "0",
        "0",
        "0",
        "74500",
        "74000",
        "75500",
        "73900",
        "75100",
        "75000",
        "10",
        "100",
        "7500000",
        "0",
        "0",
        "0",
        "134.5",
        "0",
    ]
    ticks_c = parse_tick_records("H0STCNT0", 1, "^".join(f_cttr), base_dt)
    assert (
        len(ticks_c) == 1
        and ticks_c[0].volume_power == pytest.approx(134.5)
        and ticks_c[0].day_open == 74000.0
    )


def test_ws_session_pingpong_auto_cni_subscribe_and_watchdog() -> None:
    """Verifies PINGPONG echo, H0STCNI0/H0STCNI9 auto-subscribe on connect, and 30s silence reconnect."""

    async def _run() -> None:
        # 1. PINGPONG echo
        feed = KisRealtimeFeed(cfg=_make_settings("real"), nxt_symbols={"005930"})
        ws_mock = MagicMock()
        ws_mock.send = AsyncMock()
        feed._ws = ws_mock
        ping_raw = json.dumps({"header": {"tr_id": "PINGPONG"}})
        await handle_ws_raw_message(feed, ping_raw)
        ws_mock.send.assert_awaited_once_with(ping_raw)

        # 2. run_ws_loop auto-subscribes H0STCNI0 (real) and H0STCNI9 (vts) when hts_id is set
        for env, expected_cni in (("real", "H0STCNI0"), ("vts", "H0STCNI9")):
            f_loop = KisRealtimeFeed(cfg=_make_settings(env), nxt_symbols={"005930"})
            f_loop._running = True
            sent_subs: list[tuple[str, str]] = []

            async def _fake_sub(
                sym: str, tr_id: str, tr_type: str, key: str, _sent=sent_subs
            ) -> None:
                _sent.append((sym, tr_id))

            f_loop._send_ws_sub = _fake_sub  # type: ignore[method-assign]

            class _FakeWs:
                def __init__(self, _loop=f_loop):
                    self._loop = _loop

                def __aiter__(self):
                    return self

                async def __anext__(self):
                    self._loop._running = False
                    raise StopAsyncIteration

            class _FakeWsMod:
                @asynccontextmanager
                async def connect(self, *args, **kwargs):
                    yield _FakeWs()

            with patch.object(f_loop.token_mgr, "get_approval_key", return_value="app_k"):
                await run_ws_loop(f_loop, _FakeWsMod())

            assert ("test_hts_id", expected_cni) in sent_subs

        # 3. 30s silence watchdog triggers hard_reconnect during regular market hours
        f_wd = KisRealtimeFeed(cfg=_make_settings("real"), nxt_symbols={"005930"})
        f_wd._running = True
        f_wd._ws = MagicMock(open=True)
        f_wd.last_msg_mono = pytime.monotonic() - 35.0
        f_wd.clock = MagicMock()
        f_wd.clock.now.return_value = datetime(2026, 12, 7, 10, 0, 10)
        reconnect_called = False

        async def _fake_hard_reconnect() -> None:
            nonlocal reconnect_called
            reconnect_called = True
            f_wd._running = False

        f_wd.hard_reconnect = _fake_hard_reconnect  # type: ignore[method-assign]
        with patch("v4.adapters.kis.ws_session.asyncio.sleep", new=AsyncMock()):
            await run_pulse_and_watchdog_loop(f_wd)
        assert reconnect_called is True

    asyncio.run(_run())


# =============================================================================
# Gate 4: check_live_readiness.py Parity Gate
# =============================================================================


def test_check_live_readiness_covers_all_live_read_only_apis() -> None:
    """Ensures check_live_readiness.py stays 100% synced with live read-only REST APIs."""
    assert live_read_only_api_names() == check_live_readiness.CHECKED_READ_ONLY_APIS, (
        f"check_live_readiness.CHECKED_READ_ONLY_APIS out of sync with core/kis_api_contracts.py!\n{_GUIDE_HINT}"
    )
