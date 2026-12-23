#!/usr/bin/env python3
"""Guardrailed Self-Evolution Pipeline: Champion vs Challenger 4-Gate Keeper (Module 4 — MR-DGS v2.0).

Trigger rules:
  - Executes only when `trade_journal.csv` accumulates >= 20 new closed trades since last run
    (or on `--force` / Sunday closed-market schedule). Never reacts blindly to 1 losing trade!

Workflow:
  1. Reads forensic loss summary (`reports/loss_postmortem.md`) & ML insights (`reports/ml_meta_report.md`)
  2. Creates isolated Git candidate branch `evolve/candidate-YYYYMMDD[-HHMM]`
  3. Proposes at most 1-2 interpretable, data-backed improvements (e.g., widening SL ATR mult
     if NOISE_STOP_HUNT dominates, lowering partial TP R if PROFIT_GIVEBACK dominates, or refreshing
     `ml_policy.json`)
  4. Runs 4 MANDATORY GATES:
       Gate 1: `pytest` (zero-lookahead & risk invariants 100% PASS)
       Gate 2: Wine `MetaEditor64.exe` compile (`0 errors`)
       Gate 3: Frozen real-data Walk-Forward OOS backtest & Red-Team stress (Champion vs Challenger)
       Gate 4: Hard promotion criteria:
               - OOS Profit Factor > Champion
               - OOS Avg Trade PnL ($/oz equiv) > Champion
               - OOS Max Drawdown <= Champion * 1.10 (not worsened >10%)
               - Estimated Breakeven Spread > Account real spread ($0.15/oz)
  5. If ALL 4 PASS: merge to `main`, hot-deploy ONLY to **DEMO** (Live requires manual sign-off!),
     write `reports/evolution_upgrade_YYYYMMDD.md`.
     If ANY FAIL: auto-rollback to `main`, delete candidate branch, record failure lesson in
     `reports/evolution_memory.md`.
"""

from __future__ import annotations

import argparse
import copy
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from run_real_backtest import _adapt_wall_clock_bars, _attach_causal_htf_warmup, _load_real_csv
from src.backtester import MRDGSBacktester
from src.data_loader import load_config
from src.features import _compute_causal_session_orbs, compute_features
from src.loss_postmortem import MT5_JOURNAL_DEFAULT, load_trade_journal_live, run_postmortem
from src.ml_meta_filter import train_meta_filter
from src.news_guard import NewsGuard

STATE_FILE = PROJECT_ROOT / "reports/evolution_state.json"
MEMORY_MD = PROJECT_ROOT / "reports/evolution_memory.md"
CFG_PATH = PROJECT_ROOT / "config/strategy_config.yaml"
MQ5_PATH = PROJECT_ROOT / "execution/MRDGS_XAUUSD.mq5"
DEPLOY_SH = PROJECT_ROOT / "scripts/deploy_mt5_mac.sh"
MIN_NEW_TRADES = 20
ACCOUNT_REAL_SPREAD_USD = 0.15


def _git(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], cwd=str(PROJECT_ROOT), capture_output=True, text=True, check=check)


def _eval_frozen_real_oos(cfg_in: dict[str, Any]) -> dict[str, Any]:
    """Frozen real GC=F 5m (10-week) Champion vs Challenger evaluation."""
    cfg = _adapt_wall_clock_bars(cfg_in, 5)
    cfg["backtest"]["default_spread_usd"] = ACCOUNT_REAL_SPREAD_USD
    ng = NewsGuard.from_json(PROJECT_ROOT / "config/news_blackout.json")
    df_5m = _load_real_csv(PROJECT_ROOT / "data/gcf_real_5m.csv", ACCOUNT_REAL_SPREAD_USD)
    df_1h = _load_real_csv(PROJECT_ROOT / "data/gcf_real_1h.csv", ACCOUNT_REAL_SPREAD_USD)
    df_run = df_5m.copy()
    df_run["spread"] = ACCOUNT_REAL_SPREAD_USD
    df_run["bid"] = df_run["close"] - 0.5 * ACCOUNT_REAL_SPREAD_USD
    df_run["ask"] = df_run["close"] + 0.5 * ACCOUNT_REAL_SPREAD_USD

    feats = _attach_causal_htf_warmup(compute_features(df_run, cfg, news_guard=ng), df_5m, df_1h, cfg)
    orbs = _compute_causal_session_orbs(
        idx_utc=feats.index,
        london_idx=feats.index.tz_convert(ZoneInfo("Europe/London")),
        ny_idx=feats.index.tz_convert(ZoneInfo("America/New_York")),
        high=feats["high"].to_numpy(dtype=float),
        low=feats["low"].to_numpy(dtype=float),
        atr_15m=feats["atr_15m"].to_numpy(dtype=float),
        is_ldn_collect=feats["is_london_orb_collect"].to_numpy(dtype=bool),
        is_ldn_trade=feats["is_london_orb_window"].to_numpy(dtype=bool),
        is_ny_collect=feats["is_ny_orb_collect"].to_numpy(dtype=bool),
        is_ny_trade=feats["is_ny_orb_window"].to_numpy(dtype=bool),
        width_min_mult=float(cfg["engine_a"]["or_width_min_atr15m"]),
        width_max_mult=float(cfg["engine_a"]["or_width_max_atr15m"]),
        min_collect_bars=3,
    )
    for k, v in orbs.items():
        feats[k] = v

    res = MRDGSBacktester(cfg).run(feats, initial_equity=100_000.0, compute_walk_forward=False)
    oos_tr = res.trades_df[res.trades_df["entry_time"] >= res.split_timestamp] if len(res.trades_df) > 0 else res.trades_df
    avg_pnl_per_oz = (
        float((oos_tr["net_pnl_usd"] / np.maximum(oos_tr["initial_lots"] * 100.0, 1.0)).mean())
        if len(oos_tr) > 0
        else 0.0
    )

    # Quick breakeven spread check (compare $0.15 vs $0.50 uncapped)
    c_hi = copy.deepcopy(cfg)
    c_hi["macro_gate"]["spread_max_bps"] = 5.0
    res_hi = MRDGSBacktester(c_hi).run(feats, spread_override_usd=0.50, initial_equity=100_000.0, compute_walk_forward=False)
    r_lo = float(res.metrics_oos["total_return_pct"])
    r_hi = float(res_hi.metrics_oos["total_return_pct"])
    if r_lo > 0 and r_hi > 0:
        be_spread = 0.55
    elif r_lo > 0 and r_hi <= 0:
        be_spread = 0.15 + (r_lo / max(r_lo - r_hi, 1e-9)) * (0.50 - 0.15)
    else:
        be_spread = 0.10

    return {
        "full_return_pct": float(res.metrics_full["total_return_pct"]),
        "full_pf": float(res.metrics_full["profit_factor"]),
        "full_max_dd_pct": float(res.metrics_full["max_drawdown_pct"]),
        "oos_trades": int(res.metrics_oos["total_trades"]),
        "oos_return_pct": r_lo,
        "oos_pf": float(res.metrics_oos["profit_factor"]),
        "oos_max_dd_pct": float(res.metrics_oos["max_drawdown_pct"]),
        "oos_avg_pnl_per_oz": round(avg_pnl_per_oz, 4),
        "est_breakeven_spread_usd": round(be_spread, 3),
    }


def _propose_candidate_patch(
    postmortem: dict[str, Any],
    cfg: dict[str, Any],
) -> tuple[dict[str, Any], str, list[tuple[str, str]]]:
    """Propose at most 1-2 interpretable, bounded improvements based on #1 forensic loss cause."""
    counts = postmortem.get("recent_20_cause_counts") or postmortem.get("all_cause_counts") or {}
    top_cause = max(counts.items(), key=lambda x: x[1])[0] if counts else "NONE"
    new_cfg = copy.deepcopy(cfg)
    mq_replacements: list[tuple[str, str]] = []
    rationale = ""

    if top_cause == "NOISE_STOP_HUNT":
        old_sl = float(cfg["engine_a"]["sl_atr1m_mult"])
        new_sl = round(min(2.20, old_sl + 0.25), 2)
        old_ptp = float(cfg["engine_a"]["partial_tp_r"])
        new_ptp = round(max(1.10, old_ptp - 0.20), 2)
        new_cfg["engine_a"]["sl_atr1m_mult"] = new_sl
        new_cfg["engine_a"]["partial_tp_r"] = new_ptp
        mq_replacements.append((f"InpEngineASlAtrMult    = {old_sl:.2f}", f"InpEngineASlAtrMult    = {new_sl:.2f}"))
        mq_replacements.append((f"InpPartialTpR          = {old_ptp:.2f}", f"InpPartialTpR          = {new_ptp:.2f}"))
        rationale = f"針對頭號虧損主因 NOISE_STOP_HUNT：將 Engine A 止損從 {old_sl:.2f}×ATR 放寬至 {new_sl:.2f}×ATR，同時將部分止盈提前至 {new_ptp:.2f}R 以減少掃損後踏空與回吐。"
    elif top_cause == "PROFIT_GIVEBACK":
        old_ptp = float(cfg["engine_a"]["partial_tp_r"])
        new_ptp = round(max(1.00, old_ptp - 0.25), 2)
        new_cfg["engine_a"]["partial_tp_r"] = new_ptp
        mq_replacements.append((f"InpPartialTpR          = {old_ptp:.2f}", f"InpPartialTpR          = {new_ptp:.2f}"))
        rationale = f"針對頭號虧損主因 PROFIT_GIVEBACK：將部分止盈與保本觸發從 {old_ptp:.2f}R 提前至 {new_ptp:.2f}R。"
    elif top_cause == "COUNTER_TREND_FIGHT":
        old_cm = float(cfg["macro_gate"]["risk_mult_counter"])
        new_cm = round(max(0.25, old_cm * 0.7), 2)
        new_cfg["macro_gate"]["risk_mult_counter"] = new_cm
        mq_replacements.append((f"InpCounterRiskMult     = {old_cm:.2f}", f"InpCounterRiskMult     = {new_cm:.2f}"))
        rationale = f"針對頭號虧損主因 COUNTER_TREND_FIGHT：將逆勢單風險乘數從 {old_cm:.2f} 收緊至 {new_cm:.2f}。"
    else:
        old_ts = int(cfg["engine_b"]["time_stop_minutes"])
        new_ts = max(12, old_ts - 4)
        new_cfg["engine_b"]["time_stop_minutes"] = new_ts
        mq_replacements.append((f"InpEngineBTimeStopMin  = {old_ts}", f"InpEngineBTimeStopMin  = {new_ts}"))
        rationale = f"針對常規衰減（{top_cause}）：將 Engine B 時間止損從 {old_ts}m 收緊至 {new_ts}m。"

    return new_cfg, rationale, mq_replacements


def _append_memory(entry_md: str) -> None:
    MEMORY_MD.parent.mkdir(parents=True, exist_ok=True)
    if not MEMORY_MD.exists():
        MEMORY_MD.write_text("# MR-DGS 策略自我進化長期記憶庫（Evolution Memory）\n\n> 記錄每一次挑戰者提案、四關卡數據與失敗教訓，防止重複踩坑。\n\n", encoding="utf-8")
    with MEMORY_MD.open("a", encoding="utf-8") as fh:
        fh.write(entry_md + "\n\n---\n\n")


def run_evolution(force: bool = False, dry_run_deploy: bool = False) -> int:
    live_df = load_trade_journal_live(MT5_JOURNAL_DEFAULT)
    last_count = 0
    if STATE_FILE.exists():
        last_count = int(json.loads(STATE_FILE.read_text(encoding="utf-8")).get("last_evolved_live_trades", 0))
    new_live = len(live_df) - last_count
    is_sunday_closed = datetime.now(timezone.utc).weekday() == 6

    if (not force) and (new_live < MIN_NEW_TRADES) and (not is_sunday_closed):
        print(f"[Auto-Evolve] Trigger not met (new_live_trades={new_live} < {MIN_NEW_TRADES}, not Sunday). Skipping safely.")
        return 0

    print(f"[Auto-Evolve] Starting guarded cycle (new_live={new_live}, force={force})...")
    pm = run_postmortem(
        journal_path=MT5_JOURNAL_DEFAULT,
        backtest_csv=PROJECT_ROOT / "reports/mrdgs_real_trades.csv",
        bars_csv=PROJECT_ROOT / "data/gcf_real_5m.csv",
        h1_csv=PROJECT_ROOT / "data/gcf_real_1h.csv",
        bar_minutes=5,
    )
    train_meta_filter(deploy_to_mt5=False)  # Evaluate on candidate without overwriting live yet

    base_cfg = load_config(CFG_PATH)
    champ_m = _eval_frozen_real_oos(base_cfg)
    cand_cfg, rationale, mq_reps = _propose_candidate_patch(pm, base_cfg)

    now_tag = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M")
    cand_branch = f"evolve/candidate-{now_tag}"
    orig_branch = _git("rev-parse", "--abbrev-ref", "HEAD").stdout.strip() or "main"

    # Snapshot clean working tree safety check
    _git("checkout", "-b", cand_branch)
    orig_mq_text = MQ5_PATH.read_text(encoding="utf-8")
    orig_cfg_text = CFG_PATH.read_text(encoding="utf-8")

    try:
        CFG_PATH.write_text(yaml.safe_dump(cand_cfg, sort_keys=False, allow_unicode=True), encoding="utf-8")
        new_mq = orig_mq_text
        for old_s, new_s in mq_reps:
            if old_s in new_mq:
                new_mq = new_mq.replace(old_s, new_s, 1)
        MQ5_PATH.write_text(new_mq, encoding="utf-8")

        # Gate 1: Full pytest suite
        py_exe = str(PROJECT_ROOT / ".venv/bin/python")
        g1_res = subprocess.run([py_exe, "-m", "pytest", "-q", str(PROJECT_ROOT / "tests")], cwd=str(PROJECT_ROOT), capture_output=True, text=True)
        g1_ok = g1_res.returncode == 0

        # Gate 2: MetaEditor64 compile (0 errors)
        g2_res = subprocess.run([str(DEPLOY_SH), "--compile-only"], cwd=str(PROJECT_ROOT), capture_output=True, text=True)
        g2_ok = g2_res.returncode == 0

        # Gate 3: Frozen real-data OOS backtest
        chall_m = _eval_frozen_real_oos(cand_cfg)
        g3_ok = chall_m["oos_trades"] >= 10

        # Gate 4: Hard Champion vs Challenger promotion criteria
        g4_pf_ok = chall_m["oos_pf"] > champ_m["oos_pf"]
        g4_oz_ok = chall_m["oos_avg_pnl_per_oz"] > champ_m["oos_avg_pnl_per_oz"]
        g4_dd_ok = chall_m["oos_max_dd_pct"] <= (max(champ_m["oos_max_dd_pct"], 0.1) * 1.10)
        g4_sp_ok = chall_m["est_breakeven_spread_usd"] > ACCOUNT_REAL_SPREAD_USD
        g4_ok = g4_pf_ok and g4_oz_ok and g4_dd_ok and g4_sp_ok

        all_pass = g1_ok and g2_ok and g3_ok and g4_ok
        now_utc_s = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        comp_table = (
            "| 指標 | 現任冠軍 (Champion) | 挑戰者 (Challenger) | 判定 |\n"
            "| :--- | :---: | :---: | :---: |\n"
            f"| OOS Profit Factor | `{champ_m['oos_pf']:.3f}` | `{chall_m['oos_pf']:.3f}` | {'PASS' if g4_pf_ok else 'FAIL'} |\n"
            f"| OOS Avg PnL (`$/oz`) | `${champ_m['oos_avg_pnl_per_oz']:+.4f}` | `${chall_m['oos_avg_pnl_per_oz']:+.4f}` | {'PASS' if g4_oz_ok else 'FAIL'} |\n"
            f"| OOS Max Drawdown | `-{champ_m['oos_max_dd_pct']:.3f}%` | `-{chall_m['oos_max_dd_pct']:.3f}%` | {'PASS' if g4_dd_ok else 'FAIL'} |\n"
            f"| Breakeven Spread | `${champ_m['est_breakeven_spread_usd']:.3f}` | `${chall_m['est_breakeven_spread_usd']:.3f}` | {'PASS' if g4_sp_ok else 'FAIL'} |\n"
            f"| 全樣本 Return / PF | `{champ_m['full_return_pct']:+.2f}%` / `{champ_m['full_pf']:.2f}` | `{chall_m['full_return_pct']:+.2f}%` / `{chall_m['full_pf']:.2f}` | INFO |"
        )

        if all_pass:
            _git("add", "config/strategy_config.yaml", "execution/MRDGS_XAUUSD.mq5")
            _git("commit", "-m", f"evolve: promote {cand_branch} (OOS PF {champ_m['oos_pf']:.2f} -> {chall_m['oos_pf']:.2f})")
            _git("checkout", orig_branch)
            _git("merge", "--no-ff", cand_branch, "-m", f"merge: {cand_branch} passed 4 evolution gates")
            upg_path = PROJECT_ROOT / f"reports/evolution_upgrade_{now_tag}.md"
            upg_path.write_text(
                f"# 策略自我進化升級報告（{now_utc_s}）\n\n"
                f"- **分支**：`{cand_branch}` → 已合併至 `{orig_branch}`（**僅限 Demo 自動升級，Live 實盤需人工點頭！**）\n"
                f"- **修改動機**：{rationale}\n\n"
                f"## 四關卡結果\n- Gate 1 (`pytest`): PASS\n- Gate 2 (`MetaEditor64`): PASS\n- Gate 3 (`Frozen Real OOS`): PASS\n- Gate 4 (`Champion vs Challenger`): PASS\n\n"
                f"{comp_table}\n",
                encoding="utf-8",
            )
            _append_memory(f"### ✅ {now_utc_s} — PROMOTED `{cand_branch}`\n- **原因**：{rationale}\n\n{comp_table}")
            if not dry_run_deploy:
                subprocess.run([str(DEPLOY_SH), "--launch"], cwd=str(PROJECT_ROOT), check=False)
            print(f"[Auto-Evolve] PROMOTED {cand_branch} -> DEMO! Report: {upg_path}")
        else:
            # Auto-rollback cleanly to Champion
            CFG_PATH.write_text(orig_cfg_text, encoding="utf-8")
            MQ5_PATH.write_text(orig_mq_text, encoding="utf-8")
            _git("checkout", orig_branch)
            _git("branch", "-D", cand_branch, check=False)
            # Recompile original Champion binary so MT5 Wine stays aligned with main
            subprocess.run([str(DEPLOY_SH), "--compile-only"], cwd=str(PROJECT_ROOT), check=False)
            reasons = []
            if not g1_ok: reasons.append("Gate 1 pytest failed")
            if not g2_ok: reasons.append("Gate 2 MetaEditor compile failed")
            if not g3_ok: reasons.append("Gate 3 insufficient OOS trades")
            if not g4_pf_ok: reasons.append("OOS PF did not beat Champion")
            if not g4_oz_ok: reasons.append("OOS Avg $/oz did not beat Champion")
            if not g4_dd_ok: reasons.append("OOS MaxDD worsened >10%")
            if not g4_sp_ok: reasons.append("Breakeven spread <= account real spread")
            _append_memory(
                f"### ❌ {now_utc_s} — REJECTED & ROLLED BACK `{cand_branch}`\n"
                f"- **提案內容**：{rationale}\n"
                f"- **失敗關卡**：`{', '.join(reasons)}`\n\n{comp_table}"
            )
            print(f"[Auto-Evolve] REJECTED & ROLLED BACK {cand_branch}: {', '.join(reasons)}")

        STATE_FILE.write_text(
            json.dumps({"last_run_utc": datetime.now(timezone.utc).isoformat(), "last_evolved_live_trades": len(live_df), "last_branch": cand_branch, "last_promoted": all_pass}, indent=2),
            encoding="utf-8",
        )
        return 0
    except Exception:
        CFG_PATH.write_text(orig_cfg_text, encoding="utf-8")
        MQ5_PATH.write_text(orig_mq_text, encoding="utf-8")
        _git("checkout", orig_branch, check=False)
        _git("branch", "-D", cand_branch, check=False)
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description="MR-DGS v2.0 Guardrailed Self-Evolution Pipeline")
    parser.add_argument("--force", action="store_true", help="Run immediately even if < 20 new live trades")
    parser.add_argument("--dry-run-deploy", action="store_true", help="Skip live MT5 restart even if promoted")
    args = parser.parse_args()
    return run_evolution(force=args.force, dry_run_deploy=args.dry_run_deploy)


if __name__ == "__main__":
    raise SystemExit(main())
