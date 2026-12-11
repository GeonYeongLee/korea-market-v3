"""Application Bootstrap: Plugin Auto-Discovery, Profile Resolution & Multi-Lock Acquisition."""
from __future__ import annotations

import importlib
import pkgutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from config.loader import load_account_profile, synthesize_legacy_kis_profile
from v4.adapters.common.atomic_io import OsFileLock
from v4.core.accounts import AccountProfile, account_lock_key, endpoint_lock_keys

_PLUGINS_LOADED = False


def discover_plugins(*, force: bool = False) -> None:
    """Walks `v4.strategies` and `v4.adapters` recursively so `@*Registry.register` side effects run."""
    global _PLUGINS_LOADED
    if _PLUGINS_LOADED and not force:
        return
    for root_name in ("v4.strategies", "v4.adapters"):
        try:
            root_pkg = importlib.import_module(root_name)
        except ImportError:
            continue
        if not hasattr(root_pkg, "__path__"):
            continue
        for mod_info in pkgutil.walk_packages(root_pkg.__path__, prefix=f"{root_name}."):
            try:
                importlib.import_module(mod_info.name)
            except Exception:
                # Optional third-party plugins (e.g. ib_async when unused) may defer dependencies cleanly
                pass
    _PLUGINS_LOADED = True


def resolve_account_profile(
    args: Any | None = None,
    *,
    default_env: str = "vts",
    default_broker: str = "kis_kr_spot",
    runtime_root: Path | str = Path("runtime"),
) -> AccountProfile:
    """Resolves `AccountProfile` from `--account` TOML entry or falls back to legacy env synthesis."""
    acct_id = getattr(args, "account", None) if args is not None else None
    cfg_path = getattr(args, "accounts_config", None) if args is not None else None
    if acct_id:
        return load_account_profile(str(acct_id), config_path=cfg_path, runtime_root=runtime_root)
    raw_env = getattr(args, "env", None) if args is not None else None
    env_name = str(raw_env or default_env)
    raw_broker = getattr(args, "broker", None) if args is not None else None
    broker_type = str(raw_broker or default_broker)
    return synthesize_legacy_kis_profile(env_name, broker_type=broker_type, runtime_root=runtime_root)


@contextmanager
def acquire_runtime_locks(profile: AccountProfile, *, wait_timeout: float = 0.0) -> Iterator[list[OsFileLock]]:
    """Acquires per-profile process, account, and shared-endpoint OS file locks cleanly."""
    lock_dir = profile.state_dir
    ep_keys = [f"ep_{ep}.lock" for ep in sorted(endpoint_lock_keys(profile))]
    lock_paths: tuple[Path, ...] = (
        profile.lock_path,
        lock_dir / f"{account_lock_key(profile)}.lock",
        *[lock_dir.parent / k for k in ep_keys],
    )
    acquired: list[OsFileLock] = []
    try:
        for lp in lock_paths:
            lk = OsFileLock(lp, wait_timeout=wait_timeout)
            lk.acquire()
            acquired.append(lk)
        yield acquired
    finally:
        for lk in reversed(acquired):
            lk.release()
