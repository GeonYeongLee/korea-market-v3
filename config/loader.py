"""TOML Multi-Account Profile Loader + Legacy Environment Fallback."""
from __future__ import annotations

import os
import tomllib
from pathlib import Path
from typing import Any, Dict, Mapping, Optional

from v4.core.accounts import (
    AccountProfile,
    validate_account_profile,
    validate_profiles_disjoint,
)
from v4.core.assets import Currency

DEFAULT_ACCOUNTS_FILES = (
    Path("config/accounts.toml"),
    Path("config/accounts.example.toml"),
)


def _resolve_env_ref(raw: Optional[str], env_map: Mapping[str, str], direct: str = "") -> str:
    if direct:
        return direct
    if raw:
        return str(env_map.get(raw, "")).strip()
    return ""


def _build_profile_from_dict(
    account_id: str,
    cfg: Mapping[str, Any],
    env_map: Mapping[str, str],
    *,
    runtime_root: Path,
) -> AccountProfile:
    acct_no = _resolve_env_ref(
        cfg.get("account_no_env"),
        env_map,
        direct=str(cfg.get("account_no", "")).strip(),
    )
    creds = {str(k): str(v) for k, v in (cfg.get("credentials_ref") or {}).items()}
    return AccountProfile(
        account_id=str(account_id),
        broker_type=str(cfg["broker_type"]),
        env=cfg["env"],
        currency=Currency(str(cfg["currency"])),
        account_no=acct_no,
        account_prdt_cd=str(cfg.get("account_prdt_cd", "")),
        host=cfg.get("host"),
        port=int(cfg["port"]) if cfg.get("port") is not None else None,
        client_id=int(cfg["client_id"]) if cfg.get("client_id") is not None else None,
        feed_type=cfg.get("feed_type"),
        feed_host=cfg.get("feed_host"),
        feed_port=int(cfg["feed_port"]) if cfg.get("feed_port") is not None else None,
        feed_client_id=int(cfg["feed_client_id"]) if cfg.get("feed_client_id") is not None else None,
        rate_limit_tps=float(cfg["rate_limit_tps"]) if cfg.get("rate_limit_tps") is not None else None,
        credentials_ref=creds,
        extra=dict(cfg.get("extra") or {}),
        runtime_root=Path(cfg.get("runtime_root") or runtime_root),
        max_daily_loss=float(cfg["max_daily_loss"]) if cfg.get("max_daily_loss") is not None else None,
        max_consecutive_losses=int(cfg.get("max_consecutive_losses", 999)),
    )


def load_accounts_config(
    path: Optional[Path | str] = None,
    *,
    env: Optional[Mapping[str, str]] = None,
    runtime_root: Path | str = Path("runtime"),
    validate: bool = True,
) -> Dict[str, AccountProfile]:
    """Loads `[accounts.<id>]` entries using stdlib `tomllib`."""
    env_map = env if env is not None else os.environ
    target: Optional[Path] = Path(path) if path is not None else None
    if target is None:
        target = next((p for p in DEFAULT_ACCOUNTS_FILES if p.exists()), None)
    if target is None or not target.exists():
        raise FileNotFoundError(f"Accounts config file not found: {path or DEFAULT_ACCOUNTS_FILES[0]}")

    parsed = tomllib.loads(target.read_text(encoding="utf-8"))
    raw_accounts = parsed.get("accounts") or {}
    profiles: Dict[str, AccountProfile] = {}
    root_path = Path(runtime_root)
    for aid, cfg in raw_accounts.items():
        prof = _build_profile_from_dict(str(aid), cfg, env_map, runtime_root=root_path)
        if validate:
            validate_account_profile(prof, env=env_map)
        profiles[str(aid)] = prof
    if validate and profiles:
        validate_profiles_disjoint(list(profiles.values()))
    return profiles


def load_account_profile(
    account_id: str,
    *,
    config_path: Optional[Path | str] = None,
    env: Optional[Mapping[str, str]] = None,
    runtime_root: Path | str = Path("runtime"),
) -> AccountProfile:
    env_map = env if env is not None else os.environ
    profiles = load_accounts_config(
        path=config_path, env=env_map, runtime_root=runtime_root, validate=False
    )
    if account_id not in profiles:
        raise KeyError(f"Unknown account_id {account_id!r} in config")
    prof = profiles[account_id]
    validate_account_profile(prof, env=env_map)
    return prof


def synthesize_legacy_kis_profile(
    env_name: str = "vts",
    *,
    broker_type: str = "kis_kr_spot",
    env_map: Optional[Mapping[str, str]] = None,
    runtime_root: Path | str = Path("runtime"),
) -> AccountProfile:
    """Synthesizes an `AccountProfile` from legacy `KIS_REAL_*` / `KIS_VTS_*` env vars."""
    e = env_map if env_map is not None else os.environ
    is_real = str(env_name).lower() in ("real", "live")
    prefix = "KIS_REAL" if is_real else "KIS_VTS"
    if broker_type == "kis_us_futures":
        cano = str(e.get("KIS_FUTURES_CANO") or e.get("KIS_REAL_CANO", "")).strip()
        prdt = str(e.get("KIS_FUTURES_ACNT_PRDT_CD", "08")).strip()
        return AccountProfile(
            account_id="legacy_kis_us_futures",
            broker_type="kis_us_futures",
            env="live",
            currency=Currency.USD,
            account_no=cano,
            account_prdt_cd=prdt,
            credentials_ref={
                "app_key_env": "KIS_REAL_APP_KEY",
                "app_secret_env": "KIS_REAL_APP_SECRET",
            },
            runtime_root=Path(runtime_root),
        )
    cano = str(e.get(f"{prefix}_CANO") or e.get("KIS_CANO", "")).strip()
    prdt = str(e.get(f"{prefix}_ACNT_PRDT_CD", "01")).strip()
    return AccountProfile(
        account_id=f"legacy_kis_{'live' if is_real else 'vts'}",
        broker_type="kis_kr_spot",
        env="live" if is_real else "paper",
        currency=Currency.KRW,
        account_no=cano,
        account_prdt_cd=prdt,
        rate_limit_tps=14.0 if is_real else 2.0,
        credentials_ref={
            "app_key_env": f"{prefix}_APP_KEY",
            "app_secret_env": f"{prefix}_APP_SECRET",
            "hts_id_env": "KIS_HTS_ID",
        },
        runtime_root=Path(runtime_root),
    )
