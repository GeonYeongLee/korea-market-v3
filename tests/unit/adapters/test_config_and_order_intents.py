"""Unit tests for TOML multi-account loader, order intent store, and neutral broker helpers."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from config.loader import (
    load_account_profile,
    load_accounts_config,
    synthesize_legacy_kis_profile,
)
from v4.adapters.common._broker_common import (
    apply_position_fill,
    build_close_trade_record,
    compute_close_net_pnl,
    update_position_mtm,
)
from v4.adapters.common.order_intents import JsonOrderIntentStore

KST = ZoneInfo("Asia/Seoul")


def test_load_accounts_toml_and_legacy_fallback(tmp_path: Path) -> None:
    toml_file = tmp_path / "accounts.toml"
    toml_file.write_text(
        """
[accounts.kr_live]
broker_type = "kis_kr_spot"
env = "live"
currency = "KRW"
account_no_env = "KR_CANO"
account_prdt_cd = "01"
rate_limit_tps = 14.0
[accounts.kr_live.credentials_ref]
app_key_env = "KR_KEY"
app_secret_env = "KR_SEC"
hts_id_env = "KR_HTS"
""".strip(),
        encoding="utf-8",
    )
    env = {
        "KR_CANO": "12345678",
        "KR_KEY": "k1",
        "KR_SEC": "s1",
        "KR_HTS": "hts1",
    }
    profs = load_accounts_config(toml_file, env=env, runtime_root=tmp_path / "rt")
    assert "kr_live" in profs
    assert profs["kr_live"].normalized_account_no == "1234567801"
    single = load_account_profile("kr_live", config_path=toml_file, env=env, runtime_root=tmp_path / "rt")
    assert single.account_id == "kr_live"
    with pytest.raises(KeyError):
        load_account_profile("missing", config_path=toml_file, env=env)

    leg_vts = synthesize_legacy_kis_profile("vts", env_map={"KIS_VTS_CANO": "87654321"}, runtime_root=tmp_path)
    assert leg_vts.env == "paper" and leg_vts.broker_type == "kis_kr_spot"
    leg_fut = synthesize_legacy_kis_profile("real", broker_type="kis_us_futures", env_map={"KIS_FUTURES_CANO": "99998888"}, runtime_root=tmp_path)
    assert leg_fut.broker_type == "kis_us_futures" and leg_fut.normalized_account_no == "9999888808"


def test_json_order_intent_store_roundtrip_and_broker_short_pnl(tmp_path: Path) -> None:
    store = JsonOrderIntentStore(tmp_path / "intents.json")
    store.record("ORD-1", symbol="005930", side="BUY", is_entry=True, reduce_only=False, strategy_id="s1", tag="T1")
    reloaded = JsonOrderIntentStore(tmp_path / "intents.json")
    rec = reloaded.get("ORD-1")
    assert rec is not None and rec["is_entry"] is True and rec["strategy_id"] == "s1"
    reloaded.remove("ORD-1")
    assert JsonOrderIntentStore(tmp_path / "intents.json").get("ORD-1") is None

    positions = {}
    t0 = datetime(2026, 12, 1, 9, 1, tzinfo=KST)
    pos = apply_position_fill(positions, "NQZ26", 2, 20000.0, t0, direction=-1, asset_class="US_FUTURE", venue="CME", contract_multiplier=20.0)
    update_position_mtm(positions, "NQZ26", 19950.0, high=20010.0, low=19940.0)
    assert pos.direction == -1 and pos.low_water_mark == 19940.0 and pos.high_water_mark == 20010.0

    gross, comm, tax, net = compute_close_net_pnl(20000.0, 19950.0, 2, 0.0, 0.0, direction=-1, contract_multiplier=20.0)
    assert gross == pytest.approx(2000.0) and net == pytest.approx(2000.0)
    tr, _, _, tr_net = build_close_trade_record(1, pos, 19950.0, 2, datetime(2026, 12, 1, 9, 5, tzinfo=KST), 0.0, 0.0, contract_multiplier=20.0)
    assert tr.side == "SHORT" and tr.net_pnl == pytest.approx(2000.0) and tr_net == pytest.approx(2000.0)
