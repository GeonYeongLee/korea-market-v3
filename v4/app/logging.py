"""Per-Account Structured Logging Configuration (`v4/app/logging.py`)."""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional

from rich.logging import RichHandler

from v4.core.accounts import AccountProfile


def setup_logger(name: str = "korea_market", level: str = "INFO") -> logging.Logger:
    """Configures a structured Rich console logger without polluting global root handlers."""
    logger = logging.getLogger(name)
    logger.setLevel(level.upper())
    if not logger.handlers:
        console_handler = RichHandler(
            rich_tracebacks=True,
            markup=True,
            show_time=True,
            show_path=False,
        )
        console_handler.setFormatter(logging.Formatter("%(message)s", datefmt="[%X]"))
        logger.addHandler(console_handler)
    return logger


def setup_account_logger(
    account_id: str,
    log_dir: Optional[Path | str] = None,
    level: str = "INFO",
) -> logging.Logger:
    """Creates an account-scoped logger writing optionally to `log_dir/runtime.log`."""
    logger = setup_logger(f"korea_market.acct.{account_id}", level=level)
    if log_dir is not None:
        target_dir = Path(log_dir)
        target_dir.mkdir(parents=True, exist_ok=True)
        log_file = target_dir / f"{account_id}.log"
        has_file = any(
            isinstance(h, logging.FileHandler) and Path(getattr(h, "baseFilename", "")) == log_file.resolve()
            for h in logger.handlers
        )
        if not has_file:
            fh = logging.FileHandler(log_file, encoding="utf-8")
            fh.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s"))
            logger.addHandler(fh)


def configure_account_logging(profile: AccountProfile, level: str = "INFO") -> logging.Logger:
    """Configures per-account console + file logging under ``profile.log_dir``."""
    return setup_account_logger(profile.account_id, log_dir=profile.log_dir, level=level)
    return logger
