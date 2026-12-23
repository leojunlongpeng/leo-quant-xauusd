"""Strict Prefix-Truncation No-Lookahead & Microstructure Unit Tests (MR-DGS v1.0).

Verifies that every numeric feature computed on truncated data `df[:t+1]` agrees with
the full dataset calculation at timestamp `t` to within 1e-10 (Zero Look-ahead Bias),
plus DST transition correctness, H4 completed-bar alignment, and NewsGuard windows.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.data_loader import aggregate_ticks_to_1m, generate_synthetic_xauusd, load_config
from src.features import compute_features
from src.news_guard import NewsGuard

CONFIG_PATH = PROJECT_ROOT / "config" / "strategy_config.yaml"
NEWS_PATH = PROJECT_ROOT / "config" / "news_blackout.json"

NUMERIC_FEATURE_COLS = [
    "h4_ema50",
    "atr_15m",
    "vol_ratio",
    "atr_1m",
    "vwap_intraday",
    "vwap_std",
    "vwap_upper_20",
    "vwap_lower_20",
    "vwap_upper_22",
    "vwap_lower_22",
    "vwap_5d",
    "trend_bias",
    "spread_usd",
    "spread_bps",
    "spread_median_60m",
    "same_min_vol_median_20d",
    "ofi_raw",
    "cofi_3m",
    "ofi_zscore",
    "prev_high_120",
    "prev_low_120",
    "or_high",
    "or_low",
    "or_width",
]

BOOL_FEATURE_COLS = [
    "is_london_orb_collect",
    "is_london_orb_window",
    "is_ny_orb_collect",
    "is_ny_orb_window",
    "is_mr_window",
    "is_rollover_blackout",
    "is_rollover_force_flat",
    "is_holiday_window",
    "spread_gate_pass",
    "is_low_liquidity",
    "or_valid",
    "is_news_blackout",
]


@pytest.fixture(scope="module")
def sample_dataset():
    """Generate ~35 days spanning Oct-Nov 2026 (crosses BOTH UK & US DST fall-back!)."""
    cfg = load_config(CONFIG_PATH)
    ng = NewsGuard.from_json(NEWS_PATH)
    df = generate_synthetic_xauusd(
        start_utc="2026-10-12 00:00:00",
        end_utc="2026-11-16 21:00:00",
        seed=123,
        news_json_path=NEWS_PATH,
    )
    full_feats = compute_features(df, cfg, news_guard=ng)
    return df, full_feats, cfg, ng


def test_prefix_truncation_zero_lookahead(sample_dataset):
    """Truncating data at arbitrary t must match full-sample feature[t] within 1e-10."""
    raw_df, full_feats, cfg, ng = sample_dataset
    n = len(raw_df)

    # Pick diverse timestamps: mid-H4 bar, H4 boundary, London ORB, NY ORB, MR window, post-DST, rollover
    probe_indices = [
        int(n * 0.45),
        int(n * 0.62),
        int(n * 0.78),
        int(n * 0.91),
    ]
    # Also explicitly add a bar inside London ORB trade window and NY ORB trade window near the end
    ldn_bars = np.flatnonzero(full_feats["is_london_orb_window"].to_numpy())
    ny_bars = np.flatnonzero(full_feats["is_ny_orb_window"].to_numpy())
    mr_bars = np.flatnonzero(full_feats["is_mr_window"].to_numpy())
    if len(ldn_bars) > 0:
        probe_indices.append(int(ldn_bars[-15]))
    if len(ny_bars) > 0:
        probe_indices.append(int(ny_bars[-15]))
    if len(mr_bars) > 0:
        probe_indices.append(int(mr_bars[-20]))

    for idx_pos in sorted(set(probe_indices)):
        prefix_raw = raw_df.iloc[: idx_pos + 1].copy()
        prefix_feats = compute_features(prefix_raw, cfg, news_guard=ng)

        row_full = full_feats.iloc[idx_pos]
        row_pref = prefix_feats.iloc[-1]
        assert row_full.name == row_pref.name

        for col in NUMERIC_FEATURE_COLS:
            v_full = float(row_full[col])
            v_pref = float(row_pref[col])
            if np.isnan(v_full) and np.isnan(v_pref):
                continue
            assert not np.isnan(v_full) and not np.isnan(v_pref), (
                f"NaN mismatch at {row_full.name} col={col}: full={v_full}, pref={v_pref}"
            )
            diff = abs(v_full - v_pref)
            assert diff < 1e-10, (
                f"LOOK-AHEAD DETECTED at {row_full.name} col={col}: "
                f"full={v_full:.12f}, pref={v_pref:.12f}, diff={diff:.3e}"
            )

        for col in BOOL_FEATURE_COLS:
            assert bool(row_full[col]) == bool(row_pref[col]), (
                f"Bool mismatch at {row_full.name} col={col}: full={row_full[col]}, pref={row_pref[col]}"
            )


def test_h4_ema50_does_not_leak_incomplete_h4_bar(sample_dataset):
    """Mutating future 1m closes within the SAME 4h bucket must NOT change h4_ema50 at earlier bars."""
    raw_df, full_feats, cfg, ng = sample_dataset
    # Find a bar at HH:05 inside an H4 bucket (e.g. 08:05 UTC) near the end
    candidates = raw_df.index[(raw_df.index.hour % 4 == 0) & (raw_df.index.minute == 5)]
    target_ts = candidates[-3]
    target_pos = raw_df.index.get_loc(target_ts)

    # Perturb close prices later in the SAME H4 bucket (e.g., +60 minutes later)
    mod_df = raw_df.copy()
    later_mask = (mod_df.index > target_ts) & (mod_df.index < target_ts.floor("4h") + pd.Timedelta(hours=4))
    assert later_mask.any()
    mod_df.loc[later_mask, "close"] = mod_df.loc[later_mask, "close"] + 500.0
    mod_df.loc[later_mask, "high"] = mod_df.loc[later_mask, "high"] + 500.0

    mod_feats = compute_features(mod_df, cfg, news_guard=ng)
    orig_val = float(full_feats.iloc[target_pos]["h4_ema50"])
    mod_val = float(mod_feats.iloc[target_pos]["h4_ema50"])
    assert abs(orig_val - mod_val) < 1e-12, "H4 EMA50 leaked incomplete H4 bar data!"


def test_dst_aware_london_and_ny_sessions():
    """Verify zoneinfo DST transitions: Summer (BST/EDT) vs Winter (GMT/EST)."""
    cfg = load_config(CONFIG_PATH)
    # Summer date: 2026-07-15 (London=BST UTC+1 -> 08:00 local = 07:00 UTC; NY=EDT UTC-4 -> 08:20 ET = 12:20 UTC)
    # Winter date: 2026-12-15 (London=GMT UTC+0 -> 08:00 local = 08:00 UTC; NY=EST UTC-5 -> 08:20 ET = 13:20 UTC)
    timestamps = pd.DatetimeIndex(
        [
            "2026-07-15 07:05:00+00:00",  # Summer London collect
            "2026-07-15 07:20:00+00:00",  # Summer London ORB trade
            "2026-07-15 12:25:00+00:00",  # Summer NY COMEX collect
            "2026-07-15 12:40:00+00:00",  # Summer NY COMEX trade
            "2026-12-15 08:05:00+00:00",  # Winter London collect
            "2026-12-15 08:20:00+00:00",  # Winter London ORB trade
            "2026-12-15 13:25:00+00:00",  # Winter NY COMEX collect
            "2026-12-15 13:40:00+00:00",  # Winter NY COMEX trade
            "2026-12-15 21:35:00+00:00",  # Rollover blackout (no new entry)
            "2026-12-15 21:50:00+00:00",  # Rollover force flat
        ]
    )
    df = pd.DataFrame(
        {
            "open": 3600.0,
            "high": 3602.0,
            "low": 3598.0,
            "close": 3601.0,
            "tick_volume": 100.0,
            "spread": 0.25,
            "bid": 3600.875,
            "ask": 3601.125,
        },
        index=timestamps,
    )
    feats = compute_features(df, cfg)
    assert bool(feats.loc["2026-07-15 07:05:00+00:00", "is_london_orb_collect"])
    assert bool(feats.loc["2026-07-15 07:20:00+00:00", "is_london_orb_window"])
    assert bool(feats.loc["2026-07-15 12:25:00+00:00", "is_ny_orb_collect"])
    assert bool(feats.loc["2026-07-15 12:40:00+00:00", "is_ny_orb_window"])
    assert not bool(feats.loc["2026-07-15 12:40:00+00:00", "is_mr_window"])  # No overlap!

    assert bool(feats.loc["2026-12-15 08:05:00+00:00", "is_london_orb_collect"])
    assert bool(feats.loc["2026-12-15 08:20:00+00:00", "is_london_orb_window"])
    assert bool(feats.loc["2026-12-15 13:25:00+00:00", "is_ny_orb_collect"])
    assert bool(feats.loc["2026-12-15 13:40:00+00:00", "is_ny_orb_window"])
    assert bool(feats.loc["2026-12-15 21:35:00+00:00", "is_rollover_blackout"])
    assert not bool(feats.loc["2026-12-15 21:35:00+00:00", "is_rollover_force_flat"])
    assert bool(feats.loc["2026-12-15 21:50:00+00:00", "is_rollover_force_flat"])


def test_news_guard_blackout_window():
    """Verify [-15 min, +5 min] blackout window around Dec 23, 2026 13:30 UTC Core PCE."""
    ng = NewsGuard.from_json(NEWS_PATH)
    idx = pd.date_range("2026-12-23 13:10:00", "2026-12-23 13:40:00", freq="1min", tz="UTC")
    mask = ng.get_blackout_mask(idx)
    assert not bool(mask.loc["2026-12-23 13:14:00+00:00"])
    assert bool(mask.loc["2026-12-23 13:15:00+00:00"])
    assert bool(mask.loc["2026-12-23 13:30:00+00:00"])
    assert bool(mask.loc["2026-12-23 13:35:00+00:00"])
    assert not bool(mask.loc["2026-12-23 13:36:00+00:00"])


def test_tick_ofi_modes_causal():
    """Verify both Mode 1 (L2 CKS) and Mode 2 (L1 Tick Proxy) tick aggregation & OFI calculation."""
    idx = pd.date_range("2026-12-15 08:00:00", periods=180, freq="1s", tz="UTC")
    rng = np.random.default_rng(7)
    mid = 3600.0 + np.cumsum(rng.normal(0.0, 0.08, size=len(idx)))
    ticks_l1 = pd.DataFrame({"bid": mid - 0.12, "ask": mid + 0.13}, index=idx)
    bars_l1 = aggregate_ticks_to_1m(ticks_l1)
    assert bars_l1.attrs["ofi_mode"] == "L1_TICK_PROXY"
    assert "ofi_bar" in bars_l1.columns and len(bars_l1) == 3

    ticks_l2 = ticks_l1.copy()
    ticks_l2["bid_size"] = rng.uniform(1.0, 10.0, size=len(idx))
    ticks_l2["ask_size"] = rng.uniform(1.0, 10.0, size=len(idx))
    bars_l2 = aggregate_ticks_to_1m(ticks_l2)
    assert bars_l2.attrs["ofi_mode"] == "L2_CKS"
    assert np.isfinite(bars_l2["ofi_bar"]).all()
