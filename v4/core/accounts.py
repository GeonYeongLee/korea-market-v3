"""First-Class Multi-Account Profile, Validation, and Pure Lock-Key Derivation."""
from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, FrozenSet, List, Literal, Mapping, Optional, Sequence, Tuple

from v4.core.assets import Currency

VALID_BROKER_TYPES: FrozenSet[str] = frozenset({
    "kis_kr_spot",
    "kis_us_futures",
    "kis_kr_futures",
    "ibkr_us_futures",
    "ibkr_us_spot",
    "kiwoom_kr_spot",
    "kiwoom_kr_futures",
    "meritz_kr_spot",
    "meritz_us_spot",
    "sim_spot",
    "sim_futures",
})

IBKR_PAPER_PORTS: FrozenSet[int] = frozenset({7497, 4002})
IBKR_LIVE_PORTS: FrozenSet[int] = frozenset({7496, 4001})


@dataclass(frozen=True, slots=True)
class AccountProfile:
    """Isolated runtime configuration for a single brokerage/simulator account."""

    account_id: str
    broker_type: str
    env: Literal["sim", "paper", "live"]
    currency: Currency
    account_no: str = ""
    account_prdt_cd: str = ""
    host: Optional[str] = None
    port: Optional[int] = None
    client_id: Optional[int] = None
    feed_type: Optional[str] = None
    feed_host: Optional[str] = None
    feed_port: Optional[int] = None
    feed_client_id: Optional[int] = None
    rate_limit_tps: Optional[float] = None
    credentials_ref: Dict[str, str] = field(default_factory=dict)
    extra: Dict[str, Any] = field(default_factory=dict)
    runtime_root: Path = Path("runtime")
    max_daily_loss: Optional[float] = None
    max_consecutive_losses: int = 999

    @property
    def normalized_account_no(self) -> str:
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


def _sha12(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]


def _validate_ibkr_exec(profile: AccountProfile) -> None:
    if not (profile.host and profile.host.strip()):
        raise ValueError("IBKR paper/live requires non-empty host")
    if profile.port is None or profile.port <= 0:
        raise ValueError("IBKR paper/live requires positive port")
    if profile.client_id is None or profile.client_id < 0:
        raise ValueError("IBKR paper/live requires non-negative client_id")
    if profile.env == "paper" and profile.port in IBKR_LIVE_PORTS:
        raise ValueError(f"IBKR paper profile cannot use live port {profile.port}")
    if profile.env == "live" and profile.port in IBKR_PAPER_PORTS:
        raise ValueError(f"IBKR live profile cannot use paper port {profile.port}")


def _validate_ibkr_feed(profile: AccountProfile) -> None:
    inherit = profile.broker_type.startswith("ibkr_")
    f_host = profile.feed_host if profile.feed_host is not None else (profile.host if inherit else None)
    f_port = profile.feed_port if profile.feed_port is not None else (profile.port if inherit else None)
    f_cid = profile.feed_client_id if profile.feed_client_id is not None else (profile.client_id if inherit else None)
    if not (f_host and f_host.strip()):
        raise ValueError("IBKR feed requires non-empty feed_host")
    if f_port is None or f_port <= 0:
        raise ValueError("IBKR feed requires positive feed_port")
    if f_cid is None or f_cid < 0:
        raise ValueError("IBKR feed requires non-negative feed_client_id")


def validate_account_profile(profile: AccountProfile, env: Optional[Mapping[str, str]] = None) -> None:
    """Validates AccountProfile invariants strictly without touching OS or network."""
    env_map: Mapping[str, str] = env if env is not None else {}
    if not profile.account_id.strip():
        raise ValueError("account_id must not be empty")
    if profile.env not in ("sim", "paper", "live"):
        raise ValueError(f"Unsupported env: {profile.env!r}")
    if profile.broker_type not in VALID_BROKER_TYPES:
        raise ValueError(f"Unsupported broker_type: {profile.broker_type!r}")
    if profile.feed_type is not None and profile.feed_type not in VALID_BROKER_TYPES:
        raise ValueError(f"Unsupported feed_type: {profile.feed_type!r}")
    if (profile.env == "sim") != profile.broker_type.startswith("sim_"):
        raise ValueError("env=='sim' is strictly exclusive to sim_* broker_type")
    if profile.broker_type == "kis_us_futures" and profile.env == "paper":
        raise ValueError("kis_us_futures does not support env=='paper' (live only)")

    if profile.rate_limit_tps is not None:
        if not math.isfinite(profile.rate_limit_tps) or profile.rate_limit_tps <= 0.0:
            raise ValueError("rate_limit_tps must be finite and > 0")
        if profile.broker_type.startswith("kis_"):
            cap = 2.0 if profile.env == "paper" else 20.0
            if profile.rate_limit_tps > cap:
                raise ValueError(f"KIS {profile.env} rate_limit_tps={profile.rate_limit_tps} exceeds cap {cap}")

    if profile.env in ("paper", "live"):
        if not profile.account_no.strip():
            raise ValueError("paper/live profile requires non-empty account_no")
        if profile.broker_type == "kis_kr_spot":
            hts_key = profile.credentials_ref.get("hts_id_env", "").strip()
            if not hts_key or not str(env_map.get(hts_key, "")).strip():
                raise ValueError("kis_kr_spot paper/live requires resolved credentials_ref['hts_id_env']")
        if profile.broker_type.startswith("ibkr_"):
            _validate_ibkr_exec(profile)
        eff_feed = profile.feed_type or profile.broker_type
        if eff_feed.startswith("ibkr_"):
            _validate_ibkr_feed(profile)


def account_lock_key(profile: AccountProfile) -> Path:
    raw = f"{profile.broker_type}|{profile.account_no}|{profile.account_prdt_cd}"
    return profile.runtime_root / "_shared" / f"acct_{_sha12(raw)}.lock"


def endpoint_lock_keys(profile: AccountProfile) -> Tuple[Path, ...]:
    keys: List[Path] = []
    endpoints: List[Tuple[str, int, int]] = []
    if profile.broker_type.startswith("ibkr_") and profile.host and profile.port is not None and profile.client_id is not None:
        endpoints.append((profile.host, profile.port, profile.client_id))
    eff_feed = profile.feed_type or profile.broker_type
    if eff_feed.startswith("ibkr_"):
        inherit = profile.broker_type.startswith("ibkr_")
        f_host = profile.feed_host if profile.feed_host is not None else (profile.host if inherit else None)
        f_port = profile.feed_port if profile.feed_port is not None else (profile.port if inherit else None)
        f_cid = profile.feed_client_id if profile.feed_client_id is not None else (profile.client_id if inherit else None)
        if f_host and f_port is not None and f_cid is not None:
            endpoints.append((f_host, f_port, f_cid))
    seen = set()
    for ep in endpoints:
        if ep not in seen:
            seen.add(ep)
            keys.append(profile.runtime_root / "_shared" / f"ibkr_{_sha12(f'{ep[0]}:{ep[1]}:{ep[2]}')}.lock")
    return tuple(keys)


def kis_token_cache_paths(profile: AccountProfile, app_key: str) -> Tuple[Path, Path]:
    keyhash = _sha12(app_key)
    shared_dir = profile.runtime_root / "_shared"
    stem = f"kis_token_{profile.env}_{keyhash}"
    return shared_dir / f"{stem}.json", shared_dir / f"{stem}.lock"


def validate_profiles_disjoint(profiles: Sequence[AccountProfile]) -> None:
    """Ensures distinct active profiles do not collide on account_id, account_no, or IBKR endpoints."""
    seen_ids = set()
    seen_accts = set()
    seen_endpoints = set()
    for p in profiles:
        if p.account_id in seen_ids:
            raise ValueError(f"Duplicate account_id: {p.account_id!r}")
        seen_ids.add(p.account_id)
        if p.env != "sim":
            ak = (p.broker_type, p.account_no, p.account_prdt_cd)
            if ak in seen_accts:
                raise ValueError(f"Duplicate live/paper account binding: {ak!r}")
            seen_accts.add(ak)
            for ep_path in endpoint_lock_keys(p):
                if ep_path in seen_endpoints:
                    raise ValueError(f"Duplicate IBKR endpoint lock across profiles: {ep_path.name}")
                seen_endpoints.add(ep_path)
