"""Runs the 10-Invariant Universal NQ Contract Auditor suite in pytest."""
from __future__ import annotations

from audit.nq_verifier import NqContractAuditor


def test_nq_contract_auditor_passes_all_10_invariants():
    report = NqContractAuditor().audit()
    failures = [f"{c.name}: {c.message}" for c in report.checks if not c.passed]
    assert report.total_count == 10
    assert report.passed, f"NQ Contract Audit failed: {failures}"
