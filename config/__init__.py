"""Configuration package: TOML account profiles (`accounts.toml`)."""

from config.loader import (
    load_account_profile,
    load_accounts_config,
    synthesize_legacy_kis_profile,
)

__all__ = [
    "load_account_profile",
    "load_accounts_config",
    "synthesize_legacy_kis_profile",
]
