"""Shared pytest configuration.

Account-isolated `adapters.kis.telemetry.KisTelemetry` writes only under the
account log_dir and auto-disables under pytest, so no global fixture is needed.
"""
from __future__ import annotations
