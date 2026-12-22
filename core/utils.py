"""Shared lightweight utilities (KST timezone, date parsing, Windows UTF-8 stdio)."""

from __future__ import annotations

import contextlib
import sys
from datetime import date, datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))


def configure_utf8_stdio() -> None:
    """Best-effort UTF-8 stdout/stderr reconfiguration on Windows consoles."""
    if sys.platform != "win32":
        return
    for stream in (sys.stdout, sys.stderr):
        with contextlib.suppress(OSError, ValueError, AttributeError):
            stream.reconfigure(encoding="utf-8")


def parse_date_opt(val: date | datetime | str | None) -> date | None:
    """Parses `date`, `datetime`, `YYYY-MM-DD`, or `YYYYMMDD` into `date` (else `None`)."""
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    s = str(val).strip().replace("-", "")
    if len(s) >= 8 and s[:8].isdigit():
        return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
    return None


def to_iso_date_str(val: date | datetime | str) -> str:
    """Normalizes a date-like value to ISO `YYYY-MM-DD` string."""
    parsed = parse_date_opt(val)
    if parsed is not None:
        return parsed.isoformat()
    return str(val).strip()[:10]
