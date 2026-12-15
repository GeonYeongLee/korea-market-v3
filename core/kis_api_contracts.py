"""
Declarative KIS Open API Contract Registry for Korea Market v4.

4-Step AI Recipe for Adding a New KIS API (enforced by `tests/test_kis_api_contracts.py`):
  1. Register a `RestApiContract` in `REST_API_CONTRACTS` (or `WsApiContract` in `WS_API_CONTRACTS`)
     with exact HTTP method, `/oauth2/` or `/uapi/` path, `tr_id_real`/`tr_id_vts`,
     `required_request_keys`, `forbidden_request_keys`, `used_in_live`, and `live_probe_mode`.
  2. Add an executable transport-level case to `REST_CONTRACT_CASES` (or WS tests) in
     `tests/test_kis_api_contracts.py` exercising the real `TokenManager` / `KISRestClient` / parser.
  3. If `used_in_live=True` and `live_probe_mode="read_only"`, add a live preflight check to
     `check_live_readiness.py` and register its API `name` in `CHECKED_READ_ONLY_APIS`.
  4. Run `py -3.12 -m pytest -q` and `py -3.12 main.py check-live --env real --skip-ws`.

See `docs/09_KIS_API_TESTING_GUIDE.md` for full templates and rules.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class RestApiContract:
    """Authoritative contract for a single KIS REST API endpoint."""

    name: str
    owner: Literal["TokenManager", "KISRestClient"]
    method_name: str
    http_method: Literal["GET", "POST"]
    path: str
    tr_id_real: str | None
    tr_id_vts: str | None
    required_request_keys: tuple[str, ...]
    forbidden_request_keys: tuple[str, ...] = ()
    required_response_keys: tuple[str, ...] = ()
    used_in_live: bool = True
    live_probe_mode: Literal["read_only", "mutating_no_live_probe", "unused"] = "read_only"


@dataclass(frozen=True, slots=True)
class WsApiContract:
    """Authoritative contract for a single KIS WebSocket TR / control frame."""

    tr_id: str
    used_in_live: bool
    requires_subscribe: bool
    encrypted_push: bool
    required_sub_header_keys: tuple[str, ...] = (
        "approval_key",
        "custtype",
        "tr_type",
        "content-type",
    )
    required_sub_input_keys: tuple[str, ...] = ("tr_id", "tr_key")
    description: str = ""


REST_API_CONTRACTS: tuple[RestApiContract, ...] = (
    RestApiContract(
        name="get_access_token",
        owner="TokenManager",
        method_name="get_access_token",
        http_method="POST",
        path="/oauth2/tokenP",
        tr_id_real=None,
        tr_id_vts=None,
        required_request_keys=("grant_type", "appkey", "appsecret"),
        required_response_keys=("access_token", "expires_in"),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="get_approval_key",
        owner="TokenManager",
        method_name="get_approval_key",
        http_method="POST",
        path="/oauth2/Approval",
        tr_id_real=None,
        tr_id_vts=None,
        required_request_keys=("grant_type", "appkey", "secretkey"),
        forbidden_request_keys=("appsecret",),
        required_response_keys=("approval_key",),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="get_volume_rank",
        owner="KISRestClient",
        method_name="get_volume_rank",
        http_method="GET",
        path="/uapi/domestic-stock/v1/quotations/volume-rank",
        tr_id_real="FHPST01710000",
        tr_id_vts="FHPST01710000",
        required_request_keys=(
            "FID_COND_MRKT_DIV_CODE",
            "FID_COND_SCR_DIV_CODE",
            "FID_INPUT_ISCD",
            "FID_DIV_CLS_CODE",
            "FID_BLNG_CLS_CODE",
            "FID_TRGT_CLS_CODE",
            "FID_TRGT_EXLS_CLS_CODE",
            "FID_INPUT_PRICE_1",
            "FID_INPUT_PRICE_2",
            "FID_VOL_CNT",
            "FID_INPUT_DATE_1",
        ),
        required_response_keys=("rt_cd", "output"),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="get_fluctuation_rank",
        owner="KISRestClient",
        method_name="get_fluctuation_rank",
        http_method="GET",
        path="/uapi/domestic-stock/v1/ranking/fluctuation",
        tr_id_real="FHPST01700000",
        tr_id_vts="FHPST01700000",
        required_request_keys=(
            "FID_COND_MRKT_DIV_CODE",
            "FID_COND_SCR_DIV_CODE",
            "FID_INPUT_ISCD",
            "FID_RANK_SORT_CLS_CODE",
            "FID_TRGT_CLS_CODE",
            "FID_TRGT_EXLS_CLS_CODE",
            "FID_DIV_CLS_CODE",
        ),
        required_response_keys=("rt_cd", "output"),
        used_in_live=False,
        live_probe_mode="unused",
    ),
    RestApiContract(
        name="get_current_price",
        owner="KISRestClient",
        method_name="get_current_price",
        http_method="GET",
        path="/uapi/domestic-stock/v1/quotations/inquire-price",
        tr_id_real="FHKST01010100",
        tr_id_vts="FHKST01010100",
        required_request_keys=("FID_COND_MRKT_DIV_CODE", "FID_INPUT_ISCD"),
        required_response_keys=("output",),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="get_orderbook",
        owner="KISRestClient",
        method_name="get_orderbook",
        http_method="GET",
        path="/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn",
        tr_id_real="FHKST01010200",
        tr_id_vts="FHKST01010200",
        required_request_keys=("FID_COND_MRKT_DIV_CODE", "FID_INPUT_ISCD"),
        required_response_keys=("output1",),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="get_daily_bars",
        owner="KISRestClient",
        method_name="get_daily_bars",
        http_method="GET",
        path="/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice",
        tr_id_real="FHKST03010100",
        tr_id_vts="FHKST03010100",
        required_request_keys=(
            "FID_COND_MRKT_DIV_CODE",
            "FID_INPUT_ISCD",
            "FID_INPUT_DATE_1",
            "FID_INPUT_DATE_2",
            "FID_PERIOD_DIV_CODE",
            "FID_ORG_ADJ_PRC",
        ),
        required_response_keys=("output2",),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="get_today_minute_bars",
        owner="KISRestClient",
        method_name="get_today_minute_bars",
        http_method="GET",
        path="/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice",
        tr_id_real="FHKST03010200",
        tr_id_vts="FHKST03010200",
        required_request_keys=(
            "FID_COND_MRKT_DIV_CODE",
            "FID_INPUT_ISCD",
            "FID_INPUT_HOUR_1",
            "FID_PW_DATA_INCU_YN",
            "FID_ETC_CLS_CODE",
        ),
        required_response_keys=("rt_cd", "output2"),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="get_condition_search_title",
        owner="KISRestClient",
        method_name="get_condition_search_title",
        http_method="GET",
        path="/uapi/domestic-stock/v1/quotations/psearch-title",
        tr_id_real="HHKST03900300",
        tr_id_vts="HHKST03900300",
        required_request_keys=("user_id",),
        required_response_keys=("rt_cd", "output2"),
        used_in_live=False,
        live_probe_mode="unused",
    ),
    RestApiContract(
        name="get_condition_search_result",
        owner="KISRestClient",
        method_name="get_condition_search_result",
        http_method="GET",
        path="/uapi/domestic-stock/v1/quotations/psearch-result",
        tr_id_real="HHKST03900400",
        tr_id_vts="HHKST03900400",
        required_request_keys=("user_id", "seq"),
        required_response_keys=("rt_cd", "output2"),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="get_balance",
        owner="KISRestClient",
        method_name="get_balance",
        http_method="GET",
        path="/uapi/domestic-stock/v1/trading/inquire-balance",
        tr_id_real="TTTC8434R",
        tr_id_vts="VTTC8434R",
        required_request_keys=(
            "CANO",
            "ACNT_PRDT_CD",
            "AFHR_FLPR_YN",
            "OFL_YN",
            "INQR_DVSN",
            "UNPR_DVSN",
            "FUND_STTL_ICLD_YN",
            "FNCG_AMT_AUTO_RDPT_YN",
            "PRCS_DVSN",
            "CTX_AREA_FK100",
            "CTX_AREA_NK100",
        ),
        required_response_keys=("output1", "output2"),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="order_cash_buy",
        owner="KISRestClient",
        method_name="order_cash_buy",
        http_method="POST",
        path="/uapi/domestic-stock/v1/trading/order-cash",
        tr_id_real="TTTC0012U",
        tr_id_vts="VTTC0012U",
        required_request_keys=(
            "CANO",
            "ACNT_PRDT_CD",
            "PDNO",
            "ORD_DVSN",
            "ORD_QTY",
            "ORD_UNPR",
            "EXCG_ID_DVSN_CD",
        ),
        forbidden_request_keys=("hashkey",),
        required_response_keys=("rt_cd", "output"),
        used_in_live=True,
        live_probe_mode="mutating_no_live_probe",
    ),
    RestApiContract(
        name="order_cash_sell",
        owner="KISRestClient",
        method_name="order_cash_sell",
        http_method="POST",
        path="/uapi/domestic-stock/v1/trading/order-cash",
        tr_id_real="TTTC0011U",
        tr_id_vts="VTTC0011U",
        required_request_keys=(
            "CANO",
            "ACNT_PRDT_CD",
            "PDNO",
            "ORD_DVSN",
            "ORD_QTY",
            "ORD_UNPR",
            "EXCG_ID_DVSN_CD",
        ),
        forbidden_request_keys=("hashkey",),
        required_response_keys=("rt_cd", "output"),
        used_in_live=True,
        live_probe_mode="mutating_no_live_probe",
    ),
    RestApiContract(
        name="order_cancel",
        owner="KISRestClient",
        method_name="order_cancel",
        http_method="POST",
        path="/uapi/domestic-stock/v1/trading/order-rvsecncl",
        tr_id_real="TTTC0013U",
        tr_id_vts="VTTC0013U",
        required_request_keys=(
            "CANO",
            "ACNT_PRDT_CD",
            "KRX_FWDG_ORD_ORGNO",
            "ORGN_ODNO",
            "ORD_DVSN",
            "RVSE_CNCL_DVSN_CD",
            "ORD_QTY",
            "ORD_UNPR",
            "QTY_ALL_ORD_YN",
            "EXCG_ID_DVSN_CD",
        ),
        forbidden_request_keys=("RVSN_CNCL_DVSN_CD", "hashkey"),
        required_response_keys=("rt_cd",),
        used_in_live=True,
        live_probe_mode="mutating_no_live_probe",
    ),
    RestApiContract(
        name="inquire_daily_ccld",
        owner="KISRestClient",
        method_name="inquire_daily_ccld",
        http_method="GET",
        path="/uapi/domestic-stock/v1/trading/inquire-daily-ccld",
        tr_id_real="TTTC0081R",
        tr_id_vts="VTTC0081R",
        required_request_keys=(
            "CANO",
            "ACNT_PRDT_CD",
            "INQR_STRT_DT",
            "INQR_END_DT",
            "SLL_BUY_DVSN_CD",
            "INQR_DVSN",
            "PDNO",
            "CCLD_DVSN",
            "ORD_GNO_BRNO",
            "ODNO",
            "INQR_DVSN_3",
            "INQR_DVSN_1",
            "CTX_AREA_FK100",
            "CTX_AREA_NK100",
            "EXCG_ID_DVSN_CD",
        ),
        required_response_keys=("output1",),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
    RestApiContract(
        name="inquire_psbl_order",
        owner="KISRestClient",
        method_name="inquire_psbl_order",
        http_method="GET",
        path="/uapi/domestic-stock/v1/trading/inquire-psbl-order",
        tr_id_real="TTTC8908R",
        tr_id_vts="VTTC8908R",
        required_request_keys=(
            "CANO",
            "ACNT_PRDT_CD",
            "PDNO",
            "ORD_UNPR",
            "ORD_DVSN",
            "CMA_EVLU_AMT_ICLD_YN",
            "OVRS_ICLD_YN",
        ),
        required_response_keys=("rt_cd", "output"),
        used_in_live=True,
        live_probe_mode="read_only",
    ),
)


WS_API_CONTRACTS: tuple[WsApiContract, ...] = (
    WsApiContract(
        "H0UNCNT0",
        used_in_live=True,
        requires_subscribe=True,
        encrypted_push=False,
        description="Integrated KRX+NXT tick stream",
    ),
    WsApiContract(
        "H0STCNT0",
        used_in_live=True,
        requires_subscribe=True,
        encrypted_push=False,
        description="KRX-only tick stream",
    ),
    WsApiContract(
        "H0STCNI0",
        used_in_live=True,
        requires_subscribe=True,
        encrypted_push=True,
        description="REAL AES-CBC execution notice",
    ),
    WsApiContract(
        "H0STCNI9",
        used_in_live=False,
        requires_subscribe=True,
        encrypted_push=True,
        description="VTS AES-CBC execution notice",
    ),
    WsApiContract(
        "PINGPONG",
        used_in_live=True,
        requires_subscribe=False,
        encrypted_push=False,
        description="WebSocket heartbeat frame",
    ),
)


def live_rest_contracts() -> tuple[RestApiContract, ...]:
    """Returns all REST contracts actively used in live trading."""
    return tuple(c for c in REST_API_CONTRACTS if c.used_in_live)


def live_read_only_api_names() -> frozenset[str]:
    """Returns names of live REST APIs that MUST be checked in `check_live_readiness.py`."""
    return frozenset(
        c.name for c in REST_API_CONTRACTS if c.used_in_live and c.live_probe_mode == "read_only"
    )


def all_registered_paths() -> frozenset[str]:
    """Returns all registered `/oauth2/` and `/uapi/` REST paths."""
    return frozenset(c.path for c in REST_API_CONTRACTS)


def all_registered_tr_ids() -> frozenset[str]:
    """Returns all registered REST and WebSocket TR_IDs."""
    tr_ids = {t for c in REST_API_CONTRACTS for t in (c.tr_id_real, c.tr_id_vts) if t}
    tr_ids.update(c.tr_id for c in WS_API_CONTRACTS if c.tr_id != "PINGPONG")
    return frozenset(tr_ids)
