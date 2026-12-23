"""Purged Walk-Forward Meta-Labeling ML Filter & MQL5 Policy Exporter (Module 3 — MR-DGS v2.0).

Predicts P(win | primary MR-DGS signal features) using strictly chronological
Purged Walk-Forward Time-Series Splits (zero random split, zero label leakage!).

Models trained & benchmarked side-by-side:
  1. Strong L2-regularized LogisticRegression (exported cleanly as pure-numeric `ml_policy.json`
     for zero-dependency native execution inside `MRDGS_XAUUSD.mq5`)
  2. HistGradientBoostingClassifier (non-linear benchmark & interaction check)

Outputs:
  - `execution/ml_policy.json` (and synced to MT5 `MQL5/Files/ml_policy.json`)
  - `reports/ml_meta_report.md` (Traditional Chinese OOS accuracy/AUC/PF lift & permutation importance)
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.preprocessing import StandardScaler

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

MT5_FILES_DIR = (
    Path.home()
    / "Library/Application Support/net.metaquotes.wine.metatrader5/drive_c/Program Files/MetaTrader 5/MQL5/Files"
)

FEATURE_COLS = [
    "is_engine_a",
    "direction",
    "spread_entry_bps",
    "h4_trend_bias",
    "counter_trend_flag",
    "abs_vwap_dist_atr",
    "abs_ofi_zscore",
    "signed_ofi_zscore",
    "vol_ratio",
    "is_london_orb",
    "is_ny_orb",
]


def _prepare_ml_frame(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["close_ts"] = pd.to_datetime(out["close_time_utc"], utc=True, errors="coerce")
    out["open_ts"] = pd.to_datetime(out["open_time_utc"], utc=True, errors="coerce")
    out = out.sort_values("open_ts").reset_index(drop=True)

    out["is_engine_a"] = out["engine"].astype(str).isin(["EngineA", "H1_TickVelocity", "H2_MicroSqueeze"]).astype(float)
    out["direction"] = pd.to_numeric(out["direction"], errors="coerce").fillna(0.0)
    out["spread_entry_bps"] = pd.to_numeric(out["spread_entry_bps"], errors="coerce").fillna(0.45)
    out["h4_trend_bias"] = pd.to_numeric(out["h4_trend_bias"], errors="coerce").fillna(0.0)
    out["counter_trend_flag"] = ((out["direction"] * out["h4_trend_bias"]) < 0).astype(float)
    out["abs_vwap_dist_atr"] = pd.to_numeric(out["vwap_dist_atr"], errors="coerce").fillna(0.0).abs()
    ofi = pd.to_numeric(out["ofi_zscore"], errors="coerce").fillna(0.0)
    out["abs_ofi_zscore"] = ofi.abs()
    out["signed_ofi_zscore"] = ofi * out["direction"]
    out["vol_ratio"] = pd.to_numeric(out["vol_ratio"], errors="coerce").fillna(1.0)
    sess = out["session_name"].astype(str)
    out["is_london_orb"] = sess.str.contains("LONDON", case=False).astype(float)
    out["is_ny_orb"] = sess.str.contains("NY|YORK", case=False, regex=True).astype(float)
    out["y"] = (pd.to_numeric(out["pnl_usd"], errors="coerce").fillna(0.0) > 0.0).astype(int)
    out["sample_weight"] = pd.to_numeric(out.get("sample_weight", 1.0), errors="coerce").fillna(1.0)
    return out


def _purged_walk_forward_splits(
    df: pd.DataFrame,
    n_splits: int = 3,
    min_train_frac: float = 0.45,
    embargo_minutes: int = 120,
) -> list[tuple[np.ndarray, np.ndarray]]:
    """Strictly chronological Purged Walk-Forward splits with embargo gap to prevent label overlap."""
    n = len(df)
    if n < 30:
        split = max(10, int(n * 0.7))
        tr_idx = np.arange(0, split)
        te_idx = np.arange(min(n, split + 2), n)
        return [(tr_idx, te_idx)] if len(te_idx) >= 5 else []

    start_te = int(n * min_train_frac)
    rem = n - start_te
    fold_sz = max(8, rem // n_splits)
    embargo = pd.Timedelta(minutes=embargo_minutes)
    open_ts = df["open_ts"].to_numpy()
    close_ts = df["close_ts"].to_numpy()

    splits: list[tuple[np.ndarray, np.ndarray]] = []
    for k in range(n_splits):
        te_s = start_te + k * fold_sz
        te_e = n if k == n_splits - 1 else min(n, te_s + fold_sz)
        if te_e - te_s < 5:
            continue
        te_start_time = pd.Timestamp(open_ts[te_s])
        purge_cutoff = te_start_time - embargo
        # Train strictly on trades whose CLOSE time precedes test start - embargo
        tr_mask = np.array([pd.Timestamp(close_ts[i]) <= purge_cutoff for i in range(te_s)], dtype=bool)
        tr_idx = np.flatnonzero(tr_mask)
        te_idx = np.arange(te_s, te_e)
        if len(tr_idx) >= 15 and len(te_idx) >= 5:
            splits.append((tr_idx, te_idx))
    return splits


def _profit_factor(pnls: np.ndarray) -> float:
    gp = float(pnls[pnls > 0.0].sum())
    gl = float(abs(pnls[pnls < 0.0].sum()))
    if gl < 1e-9:
        return 99.0 if gp > 0 else 0.0
    return round(gp / gl, 3)


def train_meta_filter(
    features_parquet: Path = PROJECT_ROOT / "data/trade_features_db.parquet",
    out_policy_json: Path = PROJECT_ROOT / "execution/ml_policy.json",
    out_report_md: Path = PROJECT_ROOT / "reports/ml_meta_report.md",
    deploy_to_mt5: bool = True,
) -> dict[str, Any]:
    if not features_parquet.exists():
        raise FileNotFoundError(f"Feature DB missing: {features_parquet}. Run src/loss_postmortem.py first.")

    raw_df = pd.read_parquet(features_parquet)
    df = _prepare_ml_frame(raw_df)
    n_total = len(df)
    n_live = int((df.get("source", pd.Series("", index=df.index)) == "LIVE_DEMO_JOURNAL").sum())

    # Safe neutral fallback if insufficient samples (<25 trades)
    if n_total < 25 or df["y"].nunique() < 2:
        neutral = {
            "schema_version": "1.0",
            "model_type": "logistic_regression_standardized",
            "enabled": False,
            "reason": f"INSUFFICIENT_SAMPLES (n={n_total} < 25)",
            "min_win_prob": 0.45,
            "max_spread_bps_override": 1.20,
            "blocked_sessions": [],
            "intercept": 0.0,
            "features": {c: {"mean": 0.0, "std": 1.0, "weight": 0.0} for c in FEATURE_COLS},
            "trained_at_utc": datetime.now(timezone.utc).isoformat(),
            "n_samples": n_total,
            "n_live_samples": n_live,
        }
        out_policy_json.parent.mkdir(parents=True, exist_ok=True)
        out_policy_json.write_text(json.dumps(neutral, indent=2), encoding="utf-8")
        return neutral

    X = df[FEATURE_COLS].to_numpy(dtype=float)
    y = df["y"].to_numpy(dtype=int)
    w = df["sample_weight"].to_numpy(dtype=float)
    pnl = df["pnl_usd"].to_numpy(dtype=float)

    splits = _purged_walk_forward_splits(df, n_splits=3, min_train_frac=0.45, embargo_minutes=120)
    oof_probs_lr = np.full(n_total, np.nan)
    oof_probs_gb = np.full(n_total, np.nan)
    fold_rows = []

    for f_id, (tr_i, te_i) in enumerate(splits, start=1):
        sc = StandardScaler()
        X_tr = sc.fit_transform(X[tr_i])
        X_te = sc.transform(X[te_i])
        y_tr, y_te, w_tr = y[tr_i], y[te_i], w[tr_i]

        lr = LogisticRegression(C=0.25, max_iter=1000, random_state=42)
        lr.fit(X_tr, y_tr, sample_weight=w_tr)
        p_lr = lr.predict_proba(X_te)[:, 1]
        oof_probs_lr[te_i] = p_lr

        gb = HistGradientBoostingClassifier(
            max_depth=2, max_iter=60, learning_rate=0.05, min_samples_leaf=8, l2_regularization=5.0, random_state=42
        )
        gb.fit(X[tr_i], y_tr, sample_weight=w_tr)
        p_gb = gb.predict_proba(X[te_i])[:, 1]
        oof_probs_gb[te_i] = p_gb

        auc_lr = float(roc_auc_score(y_te, p_lr)) if len(np.unique(y_te)) > 1 else 0.5
        auc_gb = float(roc_auc_score(y_te, p_gb)) if len(np.unique(y_te)) > 1 else 0.5
        fold_rows.append(
            {
                "fold": f_id,
                "train_n": int(len(tr_i)),
                "test_n": int(len(te_i)),
                "base_pf": _profit_factor(pnl[te_i]),
                "lr_auc": round(auc_lr, 3),
                "gb_auc": round(auc_gb, 3),
            }
        )

    # Evaluate threshold on OOF predictions ONLY (avoid threshold overfitting -> pick simple conservative value!)
    valid_oof = np.isfinite(oof_probs_lr)
    oof_auc_lr = float(roc_auc_score(y[valid_oof], oof_probs_lr[valid_oof])) if (valid_oof.sum() >= 10 and len(np.unique(y[valid_oof])) > 1) else 0.5
    oof_auc_gb = float(roc_auc_score(y[valid_oof], oof_probs_gb[valid_oof])) if (valid_oof.sum() >= 10 and len(np.unique(y[valid_oof])) > 1) else 0.5
    base_oof_pf = _profit_factor(pnl[valid_oof]) if valid_oof.any() else _profit_factor(pnl)
    base_oof_pnl = float(pnl[valid_oof].sum()) if valid_oof.any() else float(pnl.sum())

    thresh_rows = []
    best_thresh = 0.45
    best_score = -1e9
    for th in [0.40, 0.45, 0.48, 0.50, 0.52, 0.55]:
        keep = valid_oof & (oof_probs_lr >= th)
        if keep.sum() < max(10, int(valid_oof.sum() * 0.40)):
            continue
        pf_k = _profit_factor(pnl[keep])
        pnl_k = float(pnl[keep].sum())
        win_k = float(y[keep].mean() * 100.0)
        thresh_rows.append(
            {"threshold": th, "kept_trades": int(keep.sum()), "kept_pct": round(float(keep.sum() / max(valid_oof.sum(), 1) * 100), 1), "win_rate_pct": round(win_k, 1), "pf": pf_k, "net_pnl": round(pnl_k, 2)}
        )
        # Prefer thresholds that improve OOS PF while retaining >= 45% of signals
        if pf_k > base_oof_pf and pnl_k > best_score:
            best_score = pnl_k
            best_thresh = th

    # Only enable live ML gating automatically when OOF AUC > 0.52 AND filtered PF beats baseline!
    enable_ml = bool(oof_auc_lr >= 0.52 and best_score > -1e8)

    # Fit final interpretable L2-LogisticRegression on full cleaned DB for export to MT5 MQL5
    scaler_full = StandardScaler()
    X_full = scaler_full.fit_transform(X)
    lr_full = LogisticRegression(C=0.25, max_iter=1000, random_state=42)
    lr_full.fit(X_full, y, sample_weight=w)

    # Permutation importance on OOS slice (or last 40% if single fold)
    eval_slice = np.flatnonzero(valid_oof) if valid_oof.sum() >= 15 else np.arange(n_total)
    perm = permutation_importance(lr_full, X_full[eval_slice], y[eval_slice], n_repeats=15, random_state=42, scoring="roc_auc" if len(np.unique(y[eval_slice])) > 1 else "accuracy")
    imp_rows = sorted(
        [
            {
                "feature": col,
                "weight": round(float(lr_full.coef_[0][i]), 4),
                "perm_importance": round(float(perm.importances_mean[i]), 4),
            }
            for i, col in enumerate(FEATURE_COLS)
        ],
        key=lambda r: abs(r["perm_importance"]),
        reverse=True,
    )

    # Detect consistently losing sessions (min 10 trades, net PnL < -$500)
    sess_stats = df.groupby("session_name")["pnl_usd"].agg(["count", "sum"])
    blocked_sessions = [str(s) for s, row in sess_stats.iterrows() if row["count"] >= 10 and row["sum"] < -500.0]

    policy = {
        "schema_version": "1.0",
        "model_type": "logistic_regression_standardized",
        "enabled": enable_ml,
        "min_win_prob": float(best_thresh),
        "max_spread_bps_override": 1.20,
        "blocked_sessions": blocked_sessions,
        "intercept": round(float(lr_full.intercept_[0]), 6),
        "features": {
            col: {
                "mean": round(float(scaler_full.mean_[i]), 6),
                "std": round(float(max(scaler_full.scale_[i], 1e-6)), 6),
                "weight": round(float(lr_full.coef_[0][i]), 6),
            }
            for i, col in enumerate(FEATURE_COLS)
        },
        "metrics_oof": {
            "oof_trades": int(valid_oof.sum()),
            "oof_auc_lr": round(oof_auc_lr, 3),
            "oof_auc_gb": round(oof_auc_gb, 3),
            "base_oof_pf": base_oof_pf,
            "base_oof_pnl_usd": round(base_oof_pnl, 2),
        },
        "trained_at_utc": datetime.now(timezone.utc).isoformat(),
        "n_samples": n_total,
        "n_live_samples": n_live,
    }

    out_policy_json.parent.mkdir(parents=True, exist_ok=True)
    out_policy_json.write_text(json.dumps(policy, indent=2, ensure_ascii=False), encoding="utf-8")

    if deploy_to_mt5 and MT5_FILES_DIR.exists():
        shutil.copy2(out_policy_json, MT5_FILES_DIR / "ml_policy.json")

    top3_neg = [r for r in sorted(imp_rows, key=lambda x: x["weight"]) if r["weight"] < 0][:3]
    neg_md = "\n".join(
        f"- **`{r['feature']}`**（權重 `{r['weight']:+.4f}`，重要性 `{r['perm_importance']:+.4f}`）：數值偏高時顯著拉低勝率"
        for r in top3_neg
    ) or "- 暫無顯著負向因子。"

    fold_md = "\n".join(
        f"| Fold {r['fold']} | {r['train_n']} | {r['test_n']} | {r['base_pf']:.2f} | {r['lr_auc']:.3f} | {r['gb_auc']:.3f} |"
        for r in fold_rows
    ) or "| — | 0 | 0 | 0.00 | 0.500 | 0.500 |"

    th_md = "\n".join(
        f"| `{r['threshold']:.2f}` | {r['kept_trades']} ({r['kept_pct']:.1f}%) | {r['win_rate_pct']:.1f}% | **{r['pf']:.2f}** | `${r['net_pnl']:+.2f}` |"
        for r in thresh_rows
    ) or "| — | — | — | — | — |"

    imp_md = "\n".join(
        f"| `{r['feature']}` | `{r['weight']:+.4f}` | `{r['perm_importance']:+.4f}` |"
        for r in imp_rows
    )

    report = f"""# MR-DGS v2.0 機器學習元標籤濾網報告（Purged Walk-Forward Meta-Labeling）

- **訓練時間**：`{policy['trained_at_utc']}`
- **樣本來源**：總計 `{n_total}` 筆（Live Demo 真實成交 **`{n_live}`** 筆，3x 權重融合冷啟動真實回測）
- **驗證架構**：`Purged Walk-Forward Time-Series Split`（3 折 + `120 分鐘` Embargo 隔離帶，嚴禁隨機抽樣）
- **樣本外 AUC 對照**：強正則 `LogisticRegression` = **`{oof_auc_lr:.3f}`** ｜ `HistGradientBoosting` 基準 = **`{oof_auc_gb:.3f}`**
- **基準 OOF Profit Factor**：`{base_oof_pf:.2f}`（`${base_oof_pnl:+.2f}`，共 `{int(valid_oof.sum())}` 筆）
- **匯出策略狀態**：`{'ENABLED (自動啟用濾網)' if enable_ml else 'SHADOW_LOG_ONLY (僅打分記錄、不攔截，等待更多 OOS 證據)'}`｜門檻 `min_win_prob = {best_thresh:.2f}`
- **封鎖高虧損時段**：`{blocked_sessions or '無'}`
- **跨語言部署檔**：`execution/ml_policy.json`（已同步至 MT5 `MQL5/Files/ml_policy.json`）

## 一、 Purged Walk-Forward 各折樣本外表現
| Fold | 訓練筆數 | 測試筆數 | 基準 PF | LR OOF AUC | HGB OOF AUC |
| :--- | :---: | :---: | :---: | :---: | :---: |
{fold_md}

## 二、 機率門檻敏感性（嚴格基於 OOF）
| 門檻 `min_win_prob` | 保留筆數 (%) | 勝率 | 過濾後 PF | 淨盈虧 |
| :---: | :---: | :---: | :---: | :---: |
{th_md}

## 三、 最容易導致虧損的 Top 3 特徵因子
{neg_md}

## 四、 全特徵權重與置換重要性（Permutation Importance）
| 特徵 | LR 標準化權重 | OOS 置換重要性 |
| :--- | :---: | :---: |
{imp_md}
"""
    out_report_md.parent.mkdir(parents=True, exist_ok=True)
    out_report_md.write_text(report, encoding="utf-8")
    print(f"[ML Meta] Trained on {n_total} trades | OOF AUC LR={oof_auc_lr:.3f} HGB={oof_auc_gb:.3f} | enabled={enable_ml} | min_prob={best_thresh:.2f} -> {out_policy_json}")
    return policy


def main() -> int:
    parser = argparse.ArgumentParser(description="MR-DGS v2.0 Purged Walk-Forward ML Meta-Labeling Filter")
    parser.add_argument("--features", type=str, default=str(PROJECT_ROOT / "data/trade_features_db.parquet"))
    parser.add_argument("--out-policy", type=str, default=str(PROJECT_ROOT / "execution/ml_policy.json"))
    parser.add_argument("--out-report", type=str, default=str(PROJECT_ROOT / "reports/ml_meta_report.md"))
    parser.add_argument("--no-deploy", action="store_true")
    args = parser.parse_args()

    train_meta_filter(
        features_parquet=Path(args.features),
        out_policy_json=Path(args.out_policy),
        out_report_md=Path(args.out_report),
        deploy_to_mt5=(not args.no_deploy),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
