"""
Unit tests for DynamicFeatureProvider and Lookahead 0% Causal Audit.
Verifies that all stock-level dynamic features for day t strictly originate from day t-1 or earlier.
"""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd

from core.dynamic_features import DynamicFeatureProvider, SymbolDynamicFeatures


def test_synthetic_lookahead_zero_audit(tmp_path):
    """
    Causal Audit Test:
    Altering day t's High/Low/Close/Volume/Turnover MUST NOT alter
    the day t dynamic indicators (prior_atr20_pct, prior_adto20).
    """
    dates = pd.date_range("2024-10-01", periods=30, freq="B")
    data = []
    np.random.seed(42)
    base_price = 10000.0

    for i, d in enumerate(dates):
        o = base_price * (1.0 + np.random.uniform(-0.01, 0.01))
        h = o * 1.02
        lo = o * 0.98
        c = o * 1.01
        to = 1_000_000_000.0
        data.append(
            {
                "date": d.date(),
                "symbol": "005930",
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "prev_close": base_price if i > 0 else o,
                "turnover": to,
                "adto20": to,
            }
        )
        base_price = c

    df_base = pd.DataFrame(data)
    file_base = str(tmp_path / "daily_base.parquet")
    df_base.to_parquet(file_base)

    provider_base = DynamicFeatureProvider(daily_file=file_base)
    provider_base.load()

    target_date = dates[25].date()
    feat_base = provider_base.get_stock_features(target_date, "005930")

    # Now tamper day t (target_date) with an extreme 100x spike
    df_tampered = df_base.copy()
    idx = df_tampered[df_tampered["date"] == target_date].index[0]
    df_tampered.loc[idx, "high"] = 999999.0
    df_tampered.loc[idx, "low"] = 1.0
    df_tampered.loc[idx, "close"] = 888888.0
    df_tampered.loc[idx, "turnover"] = 999_999_999_999.0
    df_tampered.loc[idx, "adto20"] = 999_999_999_999.0

    file_tampered = str(tmp_path / "daily_tampered.parquet")
    df_tampered.to_parquet(file_tampered)

    provider_tampered = DynamicFeatureProvider(daily_file=file_tampered)
    provider_tampered.load()

    feat_tampered = provider_tampered.get_stock_features(target_date, "005930")

    # Assert 100% invariance to day t tampering
    assert np.isclose(feat_base.prior_atr20_pct, feat_tampered.prior_atr20_pct, atol=1e-12), (
        "Lookahead bug detected! Tampering day t affected day t prior_atr20_pct!"
    )
    assert np.isclose(feat_base.prior_adto20, feat_tampered.prior_adto20, atol=1e-6), (
        "Lookahead bug detected! Tampering day t affected day t prior_adto20!"
    )


def test_slots_memory_optimization():
    s_feat = SymbolDynamicFeatures(prior_atr20_pct=0.05, prior_adto20=1e9)
    assert hasattr(s_feat, "__slots__")
    assert not hasattr(s_feat, "__dict__")


def test_date_normalization():
    assert DynamicFeatureProvider._to_date_str(date(2024, 10, 15)) == "2024-10-15"
    assert DynamicFeatureProvider._to_date_str(pd.Timestamp("2024-10-15 09:30:00")) == "2024-10-15"
    assert DynamicFeatureProvider._to_date_str("2024-10-15") == "2024-10-15"
    assert DynamicFeatureProvider._to_date_str("2024-10-15 09:00:00") == "2024-10-15"
    assert DynamicFeatureProvider._to_date_str("20241015") == "2024-10-15"


def test_inf_zero_division_defense(tmp_path):
    """Stock features handle division by zero / inf / negative gracefully without crash."""
    dates = pd.date_range("2024-01-01", periods=10, freq="B")
    data = []
    for d in dates:
        data.append(
            {
                "date": d.date(),
                "symbol": "999999",
                "high": 1000.0,
                "low": 1000.0,
                "close": 0.0,  # Zero close leads to div by zero in prior_close
                "prev_close": 0.0,
                "turnover": 0.0,
                "adto20": -50.0,  # Negative adto
            }
        )
    df = pd.DataFrame(data)
    f = str(tmp_path / "zero_div.parquet")
    df.to_parquet(f)

    p = DynamicFeatureProvider(daily_file=f)
    p.load()

    # Should safely fallback because corrupted values are excluded
    feat = p.get_stock_features(dates[5].date(), "999999")
    assert feat.prior_atr20_pct == p.default_atr20_pct
    assert feat.prior_adto20 == p.default_adto20


def test_point_in_time_forward_lookup_without_today_row(tmp_path):
    """
    CRITICAL ARCHITECTURAL TEST:
    Verifies that on live trading day T (e.g. Monday 2024-10-21),
    DynamicFeatureProvider correctly resolves prior features from Friday's EOD (2024-10-18)
    WITHOUT requiring Monday 2024-10-21 to exist as a row in the daily dataset!
    """
    dates = pd.date_range("2024-09-13", "2024-10-18", freq="B")
    data = []
    base_p = 50000.0
    for i, d in enumerate(dates):
        c = base_p + i * 100.0
        data.append(
            {
                "date": d.date(),
                "symbol": "005930",
                "open": c - 50.0,
                "high": c + 100.0,
                "low": c - 100.0,
                "close": c,
                "prev_close": c - 100.0 if i > 0 else c,
                "turnover": 10_000_000_000.0 + i * 100_000_000.0,
                "adto20": 10_000_000_000.0 + i * 100_000_000.0,
            }
        )
    df = pd.DataFrame(data)
    f = str(tmp_path / "daily_test.parquet")
    df.to_parquet(f)

    p = DynamicFeatureProvider(daily_file=f)
    p.load()

    # Verify latest settled date is 2024-10-18
    assert p._latest_settled_stock_date == "2024-10-18"

    # Query for NEXT MONDAY (2024-10-21) - which is NOT in daily_test.parquet!
    feat_mon = p.get_stock_features("2024-10-21", "005930")
    assert feat_mon.prior_adto20 > 0.0
    assert feat_mon.prior_adto20 != p.default_adto20
    assert feat_mon.prior_atr20_pct > 0.0
    assert feat_mon.prior_atr20_pct != p.default_atr20_pct

    # Also test get_day_stock_features for Monday
    day_feats = p.get_day_stock_features("2024-10-21")
    assert "005930" in day_feats
    assert day_feats["005930"] == feat_mon


def test_dynamic_feature_provider_live_only_stock_parity(tmp_path):
    """live_only=True matches full settled EOD stock features rapidly without loading full history."""
    dates = pd.date_range(end=date.today(), periods=25, freq="B")
    rows = []
    for i, d in enumerate(dates):
        c = 50000.0 + i * 150.0
        rows.append(
            {
                "date": d.date(),
                "symbol": "005930",
                "high": c + 200.0,
                "low": c - 200.0,
                "close": c,
                "prev_close": c - 150.0 if i > 0 else c,
                "turnover": 50_000_000_000.0,
                "adto20": 45_000_000_000.0 + i * 100_000_000.0,
            }
        )
    daily_file = str(tmp_path / "daily.parquet")
    pd.DataFrame(rows).to_parquet(daily_file)

    p_live = DynamicFeatureProvider(daily_file=daily_file)
    p_live.load(live_only=True)
    assert len(p_live._stock_features_by_date) <= 2

    p_full = DynamicFeatureProvider(daily_file=daily_file)
    p_full.load(live_only=False)

    assert np.isclose(
        p_live._latest_settled_features["005930"].prior_atr20_pct,
        p_full._latest_settled_features["005930"].prior_atr20_pct,
    )
    assert np.isclose(
        p_live._latest_settled_features["005930"].prior_adto20,
        p_full._latest_settled_features["005930"].prior_adto20,
    )
