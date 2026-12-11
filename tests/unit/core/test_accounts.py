"""Unit tests for v4/core/accounts.py (100% line + branch coverage)."""
from __future__ import annotations

from pathlib import Path

import pytest

from v4.core.accounts import (
    AccountProfile,
    account_lock_key,
    endpoint_lock_keys,
    kis_token_cache_paths,
    validate_account_profile,
    validate_profiles_disjoint,
)
from v4.core.assets import Currency


def _spot_live(**overrides) -> AccountProfile:
    base = dict(
        account_id="kis_kr_main",
        broker_type="kis_kr_spot",
        env="live",
        currency=Currency.KRW,
        account_no="12345678",
        account_prdt_cd="01",
        rate_limit_tps=15.0,
        credentials_ref={"hts_id_env": "KIS_HTS_ID"},
    )
    base.update(overrides)
    return AccountProfile(**base)


def test_account_profile_paths_and_properties() -> None:
    p = _spot_live()
    assert p.normalized_account_no == "1234567801"
    assert p.state_dir == Path("runtime/kis_kr_main")
    assert p.lock_path == Path("runtime/kis_kr_main/process.lock")
    assert p.ledger_path == Path("runtime/kis_kr_main/positions_ledger.json")
    assert p.intents_path == Path("runtime/kis_kr_main/order_intents.json")
    assert p.daily_state_path == Path("runtime/kis_kr_main/daily_state.json")
    assert p.log_dir == Path("runtime/kis_kr_main/logs")


def test_validate_account_profile_valid_cases() -> None:
    validate_account_profile(
        AccountProfile(account_id="sim_1", broker_type="sim_spot", env="sim", currency=Currency.KRW)
    )
    validate_account_profile(_spot_live(), env={"KIS_HTS_ID": "myhts"})
    validate_account_profile(
        AccountProfile(
            account_id="ibkr_p",
            broker_type="ibkr_us_futures",
            env="paper",
            currency=Currency.USD,
            account_no="DU12345",
            host="127.0.0.1",
            port=7497,
            client_id=21,
            rate_limit_tps=50.0,
        )
    )
    validate_account_profile(
        AccountProfile(
            account_id="kis_split_fut",
            broker_type="kis_us_futures",
            env="live",
            currency=Currency.USD,
            account_no="87654321",
            account_prdt_cd="08",
            feed_type="ibkr_us_futures",
            feed_host="127.0.0.1",
            feed_port=7497,
            feed_client_id=11,
        )
    )


@pytest.mark.parametrize(
    ("profile", "env"),
    [
        (AccountProfile("  ", "sim_spot", "sim", Currency.KRW), None),
        (AccountProfile("a", "kis_kr_spot", "vts", Currency.KRW), None),  # type: ignore[arg-type]
        (AccountProfile("a", "bad_broker", "sim", Currency.KRW), None),
        (AccountProfile("a", "sim_spot", "sim", Currency.KRW, feed_type="bad_feed"), None),
        (AccountProfile("a", "sim_spot", "live", Currency.KRW, account_no="1"), None),
        (AccountProfile("a", "kis_kr_spot", "sim", Currency.KRW), None),
        (AccountProfile("a", "kis_us_futures", "paper", Currency.USD, account_no="1"), None),
        (AccountProfile("a", "kis_kr_spot", "paper", Currency.KRW, account_no="1", rate_limit_tps=0.0, credentials_ref={"hts_id_env": "H"}), {"H": "x"}),
        (AccountProfile("a", "kis_kr_spot", "paper", Currency.KRW, account_no="1", rate_limit_tps=float("nan"), credentials_ref={"hts_id_env": "H"}), {"H": "x"}),
        (AccountProfile("a", "kis_kr_spot", "paper", Currency.KRW, account_no="1", rate_limit_tps=3.0, credentials_ref={"hts_id_env": "H"}), {"H": "x"}),
        (AccountProfile("a", "kis_kr_spot", "live", Currency.KRW, account_no="1", rate_limit_tps=25.0, credentials_ref={"hts_id_env": "H"}), {"H": "x"}),
        (AccountProfile("a", "kis_kr_spot", "live", Currency.KRW, account_no="  ", credentials_ref={"hts_id_env": "H"}), {"H": "x"}),
        (AccountProfile("a", "kis_kr_spot", "live", Currency.KRW, account_no="1", credentials_ref={}), {}),
        (AccountProfile("a", "kis_kr_spot", "live", Currency.KRW, account_no="1", credentials_ref={"hts_id_env": "H"}), {"H": " "}),
        (AccountProfile("a", "ibkr_us_futures", "paper", Currency.USD, account_no="DU1", host="", port=7497, client_id=1), None),
        (AccountProfile("a", "ibkr_us_futures", "paper", Currency.USD, account_no="DU1", host="h", port=0, client_id=1), None),
        (AccountProfile("a", "ibkr_us_futures", "paper", Currency.USD, account_no="DU1", host="h", port=7497, client_id=-1), None),
        (AccountProfile("a", "ibkr_us_futures", "paper", Currency.USD, account_no="DU1", host="h", port=7496, client_id=1), None),
        (AccountProfile("a", "ibkr_us_futures", "live", Currency.USD, account_no="U1", host="h", port=4002, client_id=1), None),
        (AccountProfile("a", "kis_us_futures", "live", Currency.USD, account_no="1", feed_type="ibkr_us_futures", feed_host="", feed_port=7497, feed_client_id=1), None),
        (AccountProfile("a", "kis_us_futures", "live", Currency.USD, account_no="1", feed_type="ibkr_us_futures", feed_host="h", feed_port=0, feed_client_id=1), None),
        (AccountProfile("a", "kis_us_futures", "live", Currency.USD, account_no="1", feed_type="ibkr_us_futures", feed_host="h", feed_port=7497, feed_client_id=-1), None),
    ],
)
def test_validate_account_profile_rejections(profile: AccountProfile, env) -> None:
    with pytest.raises(ValueError):
        validate_account_profile(profile, env=env)


def test_lock_keys_token_paths_and_disjoint_validation() -> None:
    p1 = AccountProfile(
        account_id="ib1",
        broker_type="ibkr_us_futures",
        feed_type="ibkr_us_futures",
        env="paper",
        currency=Currency.USD,
        account_no="DU1",
        host="127.0.0.1",
        port=7497,
        client_id=11,
    )
    p2 = AccountProfile(
        account_id="kis_split",
        broker_type="kis_us_futures",
        env="live",
        currency=Currency.USD,
        account_no="1234",
        feed_type="ibkr_us_futures",
        feed_host="127.0.0.1",
        feed_port=7497,
        feed_client_id=12,
    )
    assert account_lock_key(p1).parent == Path("runtime/_shared")
    assert len(endpoint_lock_keys(p1)) == 1
    assert endpoint_lock_keys(p2) == (endpoint_lock_keys(p2)[0],)
    assert endpoint_lock_keys(_spot_live()) == ()
    assert endpoint_lock_keys(AccountProfile("x", "kis_us_futures", "live", Currency.USD, host="127.0.0.1", port=7497, client_id=1, feed_type="ibkr_us_futures")) == ()
    # IBKR broker with distinct feed_client_id produces two locks
    split_ibkr = AccountProfile("x2", "ibkr_us_futures", "paper", Currency.USD, account_no="DU1", host="127.0.0.1", port=7497, client_id=11, feed_client_id=12)
    assert len(endpoint_lock_keys(split_ibkr)) == 2

    t_json, t_lock = kis_token_cache_paths(_spot_live(), "appkey_xyz")
    assert t_json.suffix == ".json" and t_lock.suffix == ".lock"
    assert t_json.stem == t_lock.stem

    s1 = AccountProfile("s1", "sim_spot", "sim", Currency.KRW)
    s2 = AccountProfile("s2", "sim_spot", "sim", Currency.KRW)
    validate_profiles_disjoint([p1, p2, s1, s2])

    with pytest.raises(ValueError, match="Duplicate account_id"):
        validate_profiles_disjoint([s1, s1])
    p_dup_acct = AccountProfile("other", "ibkr_us_futures", "paper", Currency.USD, account_no="DU1", host="h", port=7497, client_id=99)
    with pytest.raises(ValueError, match="Duplicate live/paper account"):
        validate_profiles_disjoint([p1, p_dup_acct])
    p_dup_ep = AccountProfile("other2", "ibkr_us_futures", "paper", Currency.USD, account_no="DU2", host="127.0.0.1", port=7497, client_id=11)
    with pytest.raises(ValueError, match="Duplicate IBKR endpoint lock"):
        validate_profiles_disjoint([p1, p_dup_ep])
