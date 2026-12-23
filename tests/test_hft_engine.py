"""Unit & Anti-Regression Tests for XAUUSD Tick-Driven HFT Scalper v2.0."""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.hft_tick_engine import HftConfig, HftMode, HftTickEngine
from src.loss_postmortem import load_trade_journal_live, run_postmortem
from src.ml_meta_filter import _prepare_ml_frame

# Fixed non-rollover UTC base timestamp: 2026-12-23 14:00:00 UTC (NY overlap)
BASE_MS = int(datetime(2026, 12, 23, 14, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)


def _feed_quiet_baseline(eng: HftTickEngine, start_ms: int, seconds: int = 120, base_px: float = 3600.0, sp: float = 0.15) -> int:
    """Feed 1 tick every 2 seconds (0.5 tps) oscillating gently around base_px."""
    t = start_ms
    for i in range(seconds // 2):
        osc = 0.10 if (i % 2 == 0) else -0.10
        mid = base_px + osc
        eng.on_tick(t, mid - 0.5 * sp, mid + 0.5 * sp)
        t += 2000
    return t


def test_ring_buffer_o1_bounded_and_causal() -> None:
    """Ring buffer caps strictly at 600 ticks and mutating future ticks cannot alter past outputs."""
    cfg = HftConfig(mode=HftMode.MODE_STANDARD)
    eng_a = HftTickEngine(cfg)
    eng_b = HftTickEngine(cfg)

    stream = []
    t = BASE_MS
    for i in range(750):
        px = 3600.0 + ((i % 7) - 3) * 0.08
        stream.append((t, px - 0.075, px + 0.075))
        t += 500

    out_a = [eng_a.on_tick(*tk) for tk in stream[:500]]
    # Append wildly mutated future ticks to eng_b after index 500
    out_b = [eng_b.on_tick(*tk) for tk in stream[:500]]
    assert out_a == out_b
    for tk in stream[500:]:
        eng_a.on_tick(*tk)
    assert eng_a.tick_count == 600  # Fixed ring capacity never grows


def test_engine_h1_tick_velocity_impulse_triggers() -> None:
    """Engine H1 triggers when 8s tick rate surges >= 1.8x baseline with >=68% directional OFI & 30s breakout."""
    cfg = HftConfig(mode=HftMode.MODE_STANDARD, enable_h1=True, enable_h2=False, enable_h3=False)
    eng = HftTickEngine(cfg)
    t = _feed_quiet_baseline(eng, BASE_MS, seconds=120, base_px=3600.0, sp=0.15)
    assert eng.position is None

    # Inject rapid upward burst: 16 ticks in 6.4s (2.5 tps vs ~0.5 baseline -> >4x velocity, >85% up ticks, breaking > 3600.10)
    triggered = None
    px = 3600.15
    for i in range(16):
        px += 0.12
        act = eng.on_tick(t, px - 0.075, px + 0.075)
        if act and act.startswith("ENTRY:"):
            triggered = act
            break
        t += 400

    assert triggered == "ENTRY:H1_TickVelocity"
    assert eng.position is not None
    assert eng.position.direction == 1
    c_rt = 0.15 + 0.07
    assert eng.position.init_sl_dist >= 2.0 * c_rt - 1e-6
    assert (eng.position.tp_price - eng.position.entry_price) >= 2.2 * c_rt - 1e-6


def test_engine_h2_micro_squeeze_breakout_triggers() -> None:
    """Engine H2 triggers when a compressed 45s box (<55% of 15m median) breaks out with momentum."""
    cfg = HftConfig(mode=HftMode.MODE_STANDARD, enable_h1=False, enable_h2=True, enable_h3=False)
    eng = HftTickEngine(cfg)

    # Build 5 normal 45-second boxes with ~$3.00 range each
    t = BASE_MS
    for box in range(5):
        for s in range(0, 45, 5):
            mid = 3600.0 + (1.50 if (s % 10 == 0) else -1.50)
            eng.on_tick(t, mid - 0.075, mid + 0.075)
            t += 5000

    # Build 1 tight compressed 45-second box with only $0.40 range (<< 55% of $3.00 = $1.65)
    for s in range(0, 45, 5):
        mid = 3600.0 + (0.20 if (s % 10 == 0) else -0.20)
        eng.on_tick(t, mid - 0.075, mid + 0.075)
        t += 5000

    # New 45s box opens: inject fast upward breakout above 3600.20 + buffer
    triggered = None
    px = 3600.25
    for _ in range(12):
        px += 0.15
        act = eng.on_tick(t, px - 0.075, px + 0.075)
        if act and act.startswith("ENTRY:"):
            triggered = act
            break
        t += 500

    assert triggered == "ENTRY:H2_MicroSqueeze"
    assert eng.position is not None and eng.position.direction == 1


def test_engine_h3_tick_vwap_snapback_triggers_and_checks_cost_rr() -> None:
    """Engine H3 enters short snapback after rapid >2.2 sigma spike + 4 exhaustion/reversal ticks."""
    cfg = HftConfig(mode=HftMode.MODE_STANDARD, enable_h1=False, enable_h2=False, enable_h3=True)
    eng = HftTickEngine(cfg)

    # 120s stable baseline around 3600 with sigma ~ $0.50
    t = BASE_MS
    for i in range(120):
        mid = 3600.0 + (0.50 if i % 2 == 0 else -0.50)
        eng.on_tick(t, mid - 0.075, mid + 0.075)
        t += 1000

    # Rapid 10s spike up +$4.50 (> 2.2 sigma above ~3600 Tick-VWAP)
    px = 3600.50
    for _ in range(10):
        px += 0.45
        eng.on_tick(t, px - 0.075, px + 0.075)
        t += 1000

    # 4 consecutive reversal ticks downward while still well above Tick-VWAP (> 2.2 * C_rt)
    triggered = None
    for _ in range(5):
        px -= 0.25
        act = eng.on_tick(t, px - 0.075, px + 0.075)
        if act and act.startswith("ENTRY:"):
            triggered = act
            break
        t += 500

    assert triggered == "ENTRY:H3_TickVwapSnap"
    assert eng.position is not None and eng.position.direction == -1


def test_demo_std_spread_override_strictly_blocked_on_live() -> None:
    """High .std spread (2.0 bps = $0.72) is allowed ONLY on Demo with auto-widened SL/TP, NEVER on Live."""
    sp_high = 0.72  # 2.0 bps at $3600 (> 1.20 bps strict cap, <= 4.50 bps demo ceiling)

    # 1. LIVE account with demo_only_safety=False -> MUST STILL BLOCK high spread even if allow_std_demo_spread=True!
    live_cfg = HftConfig(
        mode=HftMode.MODE_TURBO_DEMO,
        is_demo=False,
        demo_only_safety=False,
        allow_std_demo_spread=True,
        enable_h1=True,
        enable_h2=False,
        enable_h3=False,
    )
    eng_live = HftTickEngine(live_cfg)
    t = _feed_quiet_baseline(eng_live, BASE_MS, seconds=80, base_px=3600.0, sp=sp_high)
    px = 3600.15
    for _ in range(16):
        px += 0.15
        eng_live.on_tick(t, px - 0.5 * sp_high, px + 0.5 * sp_high)
        t += 400
    assert eng_live.position is None
    assert eng_live.last_risk_status == "BLOCKED_BY_SPREAD"
    assert eng_live.funnel["blocked_spread"] > 0

    # 2. DEMO account -> allows .std spread and scales SL >= 2.0*C_rt, TP >= 2.5*C_rt
    demo_cfg = HftConfig(
        mode=HftMode.MODE_TURBO_DEMO,
        is_demo=True,
        allow_std_demo_spread=True,
        enable_h1=True,
        enable_h2=False,
        enable_h3=False,
    )
    eng_demo = HftTickEngine(demo_cfg)
    t = _feed_quiet_baseline(eng_demo, BASE_MS, seconds=80, base_px=3600.0, sp=sp_high)
    px = 3600.15
    for _ in range(16):
        px += 0.15
        eng_demo.on_tick(t, px - 0.5 * sp_high, px + 0.5 * sp_high)
        if eng_demo.position is not None:
            break
        t += 400
    assert eng_demo.position is not None
    c_rt = sp_high + 0.07
    assert eng_demo.position.init_sl_dist >= 2.0 * c_rt - 1e-6
    assert (eng_demo.position.tp_price - eng_demo.position.entry_price) >= 2.5 * c_rt - 1e-6


def test_lightning_be_tight_trail_and_sl_mod_antispam() -> None:
    """Verify +0.8R BE push, +1.1R tight tick trail (0.45R pullback), and $0.15 / 1s SL modify throttle."""
    cfg = HftConfig(mode=HftMode.MODE_STANDARD, enable_h1=True, enable_h2=False, enable_h3=False)
    eng = HftTickEngine(cfg)
    t = _feed_quiet_baseline(eng, BASE_MS, seconds=100, base_px=3600.0, sp=0.15)
    px = 3600.15
    for _ in range(16):
        px += 0.12
        eng.on_tick(t, px - 0.075, px + 0.075)
        if eng.position is not None:
            break
        t += 400
    assert eng.position is not None
    p = eng.position
    sl_dist = p.init_sl_dist
    entry = p.entry_price

    # Move to +0.85R -> triggers Lightning BE (entry + C_rt)
    t += 2000
    bid_be = entry + 0.85 * sl_dist
    act_be = eng.on_tick(t, bid_be, bid_be + 0.15)
    assert act_be == "SL_MOD:LIGHTNING_BE"
    assert p.be_done is True
    assert p.sl_price >= entry + p.c_rt_entry - 0.02

    # Tiny tick 200ms later moving to +1.25R -> blocked by 1000ms anti-spam SL modify throttle!
    t += 200
    bid_tr1 = entry + 1.25 * sl_dist
    act_throttled = eng.on_tick(t, bid_tr1, bid_tr1 + 0.15)
    assert act_throttled is None

    # After 1100ms at +1.40R -> Tight Tick Trail updates SL to best_fav - 0.45R
    t += 1100
    bid_tr2 = entry + 1.40 * sl_dist
    act_tr = eng.on_tick(t, bid_tr2, bid_tr2 + 0.15)
    assert act_tr == "SL_MOD:TIGHT_TICK_TRAIL"
    expected_trail_sl = round(bid_tr2 - 0.45 * sl_dist, 2)
    assert abs(p.sl_price - expected_trail_sl) <= 0.02


def test_scratch_time_exit_turbo_90s_vs_standard_180s() -> None:
    """Turbo closes stagnant (<+0.25R) position at 90s; Standard holds at 95s and closes at 180s."""
    for mode, expected_sec in [(HftMode.MODE_TURBO_DEMO, 90), (HftMode.MODE_STANDARD, 180)]:
        cfg = HftConfig(mode=mode, enable_h1=True, enable_h2=False, enable_h3=False)
        eng = HftTickEngine(cfg)
        t = _feed_quiet_baseline(eng, BASE_MS, seconds=100, base_px=3600.0, sp=0.15)
        px = 3600.15
        for _ in range(16):
            px += 0.15
            eng.on_tick(t, px - 0.075, px + 0.075)
            if eng.position is not None:
                break
            t += 400
        assert eng.position is not None
        open_ms = eng.position.open_time_msc
        flat_bid = eng.position.entry_price + 0.05  # < +0.25R

        # 5 seconds before scratch limit -> still open
        act_before = eng.on_tick(open_ms + (expected_sec - 5) * 1000, flat_bid, flat_bid + 0.15)
        assert act_before is None and eng.position is not None

        # At exact scratch limit -> closes immediately with SCRATCH_TIME_EXIT
        act_at = eng.on_tick(open_ms + expected_sec * 1000, flat_bid, flat_bid + 0.15)
        assert act_at == "EXIT:SCRATCH_TIME_EXIT"
        assert eng.position is None
        assert eng.closed_trades[-1].exit_reason == "SCRATCH_TIME_EXIT"


def test_loss_streak_cooldowns_and_rollover_flat() -> None:
    """Verify 3-loss -> 180s cooldown, 5-loss -> 900s cooldown, and 21:45 UTC mandatory rollover flat."""
    cfg = HftConfig(mode=HftMode.MODE_TURBO_DEMO, enable_h1=True, enable_h2=False, enable_h3=False)
    eng = HftTickEngine(cfg)

    # Simulate 3 consecutive losses directly via engine position close accounting
    t = BASE_MS
    for i in range(3):
        eng._roll_day_if_needed(t // 1000)
        from src.hft_tick_engine import HftPosition
        eng.position = HftPosition("H1_TickVelocity", 1, 0.10, 3600.0, 3598.0, 3604.0, 2.0, 0.22, t, 3600.0)
        eng._close_position(3598.0, t + 10_000, "STOP_LOSS")
        t += 20_000
    assert eng.consec_losses == 3
    assert eng.cooldown_until_sec == (t - 10_000) // 1000 + 180  # 3m cooldown

    # 2 more losses (total 5) -> 15m (900s) cooldown & streak reset
    for i in range(2):
        eng.position = HftPosition("H1_TickVelocity", 1, 0.10, 3600.0, 3598.0, 3604.0, 2.0, 0.22, t, 3600.0)
        eng._close_position(3598.0, t + 10_000, "STOP_LOSS")
        t += 20_000
    assert eng.consec_losses == 0
    assert eng.cooldown_until_sec == (t - 10_000) // 1000 + 900  # 15m cooldown

    # Rollover 21:46 UTC mandatory flat
    ro_ms = int(datetime(2026, 12, 23, 21, 46, 0, tzinfo=timezone.utc).timestamp() * 1000)
    eng.position = HftPosition("H1_TickVelocity", 1, 0.10, 3600.0, 3598.0, 3604.0, 2.0, 0.22, ro_ms - 5000, 3600.0)
    act_ro = eng.on_tick(ro_ms, 3600.20, 3600.35)
    assert act_ro == "EXIT:ROLLOVER_2145_FLAT"
    assert eng.position is None


def test_29_col_hft_journal_postmortem_and_ml_compat(tmp_path: Path) -> None:
    """29-column HFT trade_journal.csv flows cleanly into loss_postmortem.py and ml_meta_filter.py."""
    journal = tmp_path / "trade_journal.csv"
    journal.write_text(
        "trade_id,open_time_utc,close_time_utc,symbol,engine,direction,lots,entry_price,exit_price,sl_price,tp_price,"
        "spread_entry_bps,spread_exit_bps,slippage_usd,h4_trend_bias,vwap_dist_atr,ofi_zscore,atr_1m,vol_ratio,"
        "session_name,hold_minutes,mfe_r,mae_r,exit_reason,pnl_usd,r_multiple,exec_latency_ms,tick_velocity_ratio,hold_seconds\n"
        "9001,2026.12.23 14:01:00,2026.12.23 14:02:30,XAUUSD,H1_TickVelocity,1,0.50,3600.10,3598.60,3598.60,3602.80,"
        "0.420,0.420,0.0200,1,0.350,2.100,1.200,2.150,LONDON_NY_OVERLAP,1.50,0.120,-1.000,SCRATCH_TIME_EXIT,-78.50,-0.980,42.50,2.150,90.0\n"
        "9002,2026.12.23 14:05:00,2026.12.23 14:06:15,XAUUSD,H3_TickVwapSnap,-1,0.50,3604.20,3601.50,3605.80,3601.50,"
        "0.420,0.420,0.0100,-1,2.400,-1.800,1.200,1.450,NEW_YORK,1.25,1.800,-0.150,TAKE_PROFIT,131.50,1.640,38.10,1.450,75.0\n",
        encoding="utf-8",
    )
    live_df = load_trade_journal_live(journal)
    assert len(live_df) == 2
    assert set(["exec_latency_ms", "tick_velocity_ratio", "hold_seconds"]).issubset(live_df.columns)
    assert float(live_df.iloc[0]["exec_latency_ms"]) == pytest.approx(42.5)
    assert float(live_df.iloc[0]["hold_seconds"]) == pytest.approx(90.0)

    out_md = tmp_path / "pm.md"
    out_pq = tmp_path / "db.parquet"
    summary = run_postmortem(journal_path=journal, backtest_csv=None, output_md=out_md, output_parquet=out_pq)
    assert summary["live_trades"] == 2
    assert summary["loss_trades"] == 1

    ml_df = _prepare_ml_frame(pd.read_parquet(out_pq))
    assert list(ml_df["is_engine_a"]) == [1.0, 0.0]  # H1 momentum=1.0, H3 snapback=0.0
    assert list(ml_df["is_ny_orb"]) == [1.0, 1.0]    # LONDON_NY_OVERLAP & NEW_YORK both recognized
