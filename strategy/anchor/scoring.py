"""Scoring functions for the closing auction and the market opening gap."""

from engine.models import ScreenerCandidate


def _clip(val: float, lo: float, hi: float) -> float:
    return lo if val < lo else (hi if val > hi else val)


def compute_score_alpha1(
    to_rank: int, upper_shadow: float, ratio_60d: float, body_ret: float
) -> float:
    """Champion 4-factor closing-auction breakout score."""
    s_rank = (20.0 - _clip(float(to_rank), 1.0, 20.0)) / 19.0
    s_shadow = (0.10 - _clip(float(upper_shadow), 0.0, 0.10)) / 0.10
    s_60d = (_clip(float(ratio_60d), 0.95, 1.10) - 0.95) / 0.15
    s_body = (_clip(float(body_ret), 5.0, 15.0) - 5.0) / 10.0
    return (s_rank * 0.25) + (s_shadow * 0.35) + (s_60d * 0.20) + (s_body * 0.20)


def compute_score_leader(
    to_rank: int, close_loc: float, ratio_60d: float, body_ret: float
) -> float:
    """Top-5 liquid green-leader ranking score."""
    s_rank = (10.0 - _clip(float(to_rank), 1.0, 10.0)) / 9.0
    s_cloc = _clip(float(close_loc), 0.0, 1.0)
    s_60d = (_clip(float(ratio_60d), 0.90, 1.10) - 0.90) / 0.20
    s_body = _clip(float(body_ret), 0.0, 10.0) / 10.0
    return (s_rank * 0.40) + (s_cloc * 0.30) + (s_60d * 0.15) + (s_body * 0.15)


def close_location(c: ScreenerCandidate) -> float:
    rng = c.day_high - c.day_low
    return _clip((c.current_price - c.day_low) / rng, 0.0, 1.0) if rng > 0.0 else 0.5


def opening_gap(c: ScreenerCandidate) -> float:
    return ((c.day_open - c.prev_close) / c.prev_close * 100.0) if c.prev_close > 0.0 else 0.0
