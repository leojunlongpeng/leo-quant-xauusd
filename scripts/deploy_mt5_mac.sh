#!/usr/bin/env bash
# ==============================================================================
# XAUUSD HFT Scalper v2.0 & MR-DGS Backup — macOS Desktop MT5 Auto-Deploy
# Project: xauusd leo
#
# Usage:
#   ./scripts/deploy_mt5_mac.sh --compile-only   # Compile HFT_XAUUSD_Scalper (+ MRDGS backup) to 0 errors
#   ./scripts/deploy_mt5_mac.sh --launch         # Safety-checked Demo autostart launch
#   ./scripts/deploy_mt5_mac.sh --verify-logs 75 # Wait & verify live Demo logs, tick rate & funnel
#   ./scripts/deploy_mt5_mac.sh --all 75         # Run compile -> launch -> verify-logs
#
# Optional env overrides:
#   MT5_EA_NAME=HFT_XAUUSD_Scalper   # or MRDGS_XAUUSD (backup)
#   MT5_HFT_MODE=MODE_STANDARD       # MODE_CONSERVATIVE | MODE_STANDARD | MODE_TURBO_DEMO
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
VENV_PY="$PROJECT_DIR/.venv/bin/python"
PYTHON_BIN="$( [ -x "$VENV_PY" ] && echo "$VENV_PY" || command -v python3 )"

MT5_APP="/Applications/MetaTrader 5.app"
WINE_BIN="$MT5_APP/Contents/SharedSupport/wine/bin/wine"
WINEPREFIX_DIR="$HOME/Library/Application Support/net.metaquotes.wine.metatrader5"
MT5_DIR="$WINEPREFIX_DIR/drive_c/Program Files/MetaTrader 5"

EA_NAME="${MT5_EA_NAME:-HFT_XAUUSD_Scalper}"
HFT_MODE="${MT5_HFT_MODE:-MODE_STANDARD}"

EA_SRC="$PROJECT_DIR/execution/${EA_NAME}.mq5"
BACKUP_EA_SRC="$PROJECT_DIR/execution/MRDGS_XAUUSD.mq5"
NEWS_CSV="$PROJECT_DIR/execution/news_blackout.csv"
ENV_FILE="$PROJECT_DIR/.env"
LOCAL_INI="$PROJECT_DIR/config/mrdgs_demo_autostart.ini"

MT5_EXPERTS_DIR="$MT5_DIR/MQL5/Experts"
MT5_PRESETS_DIR="$MT5_DIR/MQL5/Presets"
MT5_FILES_DIR="$MT5_DIR/MQL5/Files"
MT5_CONFIG_DIR="$MT5_DIR/config"
MT5_MQL_LOGS_DIR="$MT5_DIR/MQL5/logs"
MT5_TERM_LOGS_DIR="$MT5_DIR/logs"

check_mt5_installed() {
    if [ ! -x "$WINE_BIN" ]; then
        echo "[ERROR] Official macOS Desktop MetaTrader 5 Wine runtime not found at: $WINE_BIN" >&2
        exit 1
    fi
    if [ ! -d "$MT5_DIR" ] || [ ! -f "$MT5_DIR/MetaEditor64.exe" ]; then
        echo "[ERROR] MT5 Wine prefix not initialized yet at: $MT5_DIR" >&2
        exit 1
    fi
}

load_env_safely() {
    MT5_DEMO_LOGIN=""
    MT5_DEMO_PASSWORD=""
    MT5_DEMO_SERVER=""
    MT5_SYMBOL="XAUUSD.std"
    ALLOW_LIVE_OVERRIDE=""

    if [ -f "$ENV_FILE" ]; then
        while IFS= read -r raw_line || [ -n "$raw_line" ]; do
            line="${raw_line%$'\r'}"
            [[ -z "$line" || "$line" =~ ^[[:space:]]*# ]] && continue
            if [[ "$line" =~ ^([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]]; then
                k="${BASH_REMATCH[1]}"
                v="${BASH_REMATCH[2]}"
                v="${v#\"}" ; v="${v%\"}"
                v="${v#\'}" ; v="${v%\'}"
                case "$k" in
                    MT5_DEMO_LOGIN) MT5_DEMO_LOGIN="$v" ;;
                    MT5_DEMO_PASSWORD) MT5_DEMO_PASSWORD="$v" ;;
                    MT5_DEMO_SERVER) MT5_DEMO_SERVER="$v" ;;
                    MT5_SYMBOL) [ -n "$v" ] && MT5_SYMBOL="$v" ;;
                    ALLOW_LIVE_OVERRIDE) ALLOW_LIVE_OVERRIDE="$v" ;;
                esac
            fi
        done < "$ENV_FILE"
    fi
}

harden_mt5_stability() {
    echo "[Anti-Crash] Hardening MT5 Wine config (MaxBars=10000, EnableOpenCL=0, NewsEnable=0, PreloadCharts=0, dedupe charts)..."
    local charts_dir="$MT5_DIR/MQL5/Profiles/Charts/Default"
    if [ -d "$charts_dir" ]; then
        rm -f "$charts_dir"/chart0[2-9].chr "$charts_dir"/chart[1-9][0-9].chr 2>/dev/null || true
    fi
    "$PYTHON_BIN" - "$MT5_DIR/config/common.ini" <<'PYINI'
import sys
from pathlib import Path

ini_p = Path(sys.argv[1])
if not ini_p.exists():
    sys.exit(0)
raw = ini_p.read_bytes()
enc = "utf-16-le" if b"\x00" in raw[:64] else "utf-8"
txt = raw.decode(enc, errors="replace").lstrip("\ufeff")
updates = {
    "MaxBars": "10000",
    "EnableOpenCL": "0",
    "NewsEnable": "0",
    "PreloadCharts": "0",
}
out_lines = []
for ln in txt.splitlines():
    stripped = ln.strip()
    matched = False
    for k, v in updates.items():
        if stripped.startswith(k + "="):
            out_lines.append(f"{k}={v}")
            matched = True
            break
    if not matched:
        out_lines.append(ln)
ini_p.write_text(("\ufeff" if enc == "utf-16-le" else "") + "\r\n".join(out_lines) + "\r\n", encoding=enc)
PYINI
}

compile_one_ea() {
    local target_name="$1"
    local src_file="$PROJECT_DIR/execution/${target_name}.mq5"
    local log_base="${target_name}_compile.log"

    if [ ! -f "$src_file" ]; then
        echo "[ERROR] EA source file not found: $src_file" >&2
        exit 1
    fi

    cp -f "$src_file" "$MT5_EXPERTS_DIR/${target_name}.mq5"
    rm -f "$MT5_EXPERTS_DIR/${target_name}.ex5" "$MT5_MQL_LOGS_DIR/${log_base}" "$MT5_EXPERTS_DIR/${target_name}.log"

    echo "[Compile] Running MetaEditor64.exe for ${target_name}.mq5 (space-free relative Wine paths)..."
    set +e
    (
        cd "$MT5_DIR"
        WINEPREFIX="$WINEPREFIX_DIR" WINEDEBUG=-all \
            "$WINE_BIN" MetaEditor64.exe \
            /compile:"MQL5\\Experts\\${target_name}.mq5" \
            /log:"MQL5\\logs\\${log_base}" >/dev/null 2>&1
    )
    local compile_rc=$?
    set -e

    local log_path="$MT5_MQL_LOGS_DIR/${log_base}"
    if [ ! -f "$log_path" ] && [ -f "$MT5_EXPERTS_DIR/${target_name}.log" ]; then
        log_path="$MT5_EXPERTS_DIR/${target_name}.log"
    fi

    "$PYTHON_BIN" - "$log_path" "$MT5_EXPERTS_DIR/${target_name}.ex5" "$target_name" "$compile_rc" <<'PY'
import re
import sys
from pathlib import Path

log_p, ex5_p, target, rc = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], sys.argv[4]
if not log_p.exists():
    print(f"[ERROR] Compile log not found at {log_p}")
    sys.exit(2)

raw = log_p.read_bytes()
text = raw.decode("utf-16-le", errors="replace") if b"\x00" in raw[:128] else raw.decode("utf-8", errors="replace")
text = text.lstrip("\ufeff")
lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
rel_lines = [ln for ln in lines if target in ln or "error" in ln.lower() or "warning" in ln.lower() or "Result:" in ln]
tail_lines = rel_lines[-10:] if rel_lines else lines[-10:]
print(f"----- MetaEditor64 Compile Log: {target} (rc={rc}) -----")
for ln in tail_lines:
    print(ln)
print("--------------------------------------------------------")

matches = re.findall(r"(?:" + re.escape(target) + r"\.mq5\s*-|Result:)\s*(\d+)\s+errors?,\s*(\d+)\s+warnings?", text, re.IGNORECASE)
if not matches:
    print(f"[ERROR] Could not find compilation summary for {target}.")
    sys.exit(3)

errs, warns = int(matches[-1][0]), int(matches[-1][1])
if errs != 0:
    print(f"[FAIL] {target} compilation failed with {errs} error(s), {warns} warning(s).")
    sys.exit(4)

if not ex5_p.exists() or ex5_p.stat().st_size == 0:
    print(f"[FAIL] 0 errors reported, but compiled binary missing: {ex5_p}")
    sys.exit(5)

print(f"[SUCCESS] {target}.ex5 compiled with 0 errors, {warns} warning(s) ({ex5_p.stat().st_size:,} bytes)")
PY
}

deploy_and_compile() {
    check_mt5_installed
    echo "[Step 3.1] Syncing strategy sources, ml_policy.json & news_blackout.csv into MT5 Wine Data Folder..."
    mkdir -p "$MT5_EXPERTS_DIR" "$MT5_PRESETS_DIR" "$MT5_FILES_DIR" "$MT5_MQL_LOGS_DIR"

    if [ ! -f "$NEWS_CSV" ]; then
        "$PYTHON_BIN" "$PROJECT_DIR/scripts/premarket_check.py" >/dev/null || true
    fi
    if [ -f "$PROJECT_DIR/execution/ml_policy.json" ]; then
        cp -f "$PROJECT_DIR/execution/ml_policy.json" "$MT5_FILES_DIR/ml_policy.json"
        echo "  -> Synced ml_policy.json"
    fi
    if [ -f "$NEWS_CSV" ]; then
        cp -f "$NEWS_CSV" "$MT5_FILES_DIR/news_blackout.csv"
        echo "  -> Synced news_blackout.csv ($(wc -l < "$NEWS_CSV" | tr -d ' ') events)"
    fi

    # Compile active target EA (default: HFT_XAUUSD_Scalper)
    compile_one_ea "$EA_NAME"

    # Keep MRDGS_XAUUSD backup compiled & intact when deploying HFT
    if [ "$EA_NAME" != "MRDGS_XAUUSD" ] && [ -f "$BACKUP_EA_SRC" ]; then
        cp -f "$BACKUP_EA_SRC" "$MT5_EXPERTS_DIR/MRDGS_XAUUSD.mq5"
        if [ ! -f "$MT5_EXPERTS_DIR/MRDGS_XAUUSD.ex5" ]; then
            compile_one_ea "MRDGS_XAUUSD"
        else
            echo "  -> Backup EA MRDGS_XAUUSD.ex5 preserved intact."
        fi
    fi
}

launch_demo_mt5() {
    check_mt5_installed
    load_env_safely

    SERVER_LOWER="$(echo "$MT5_DEMO_SERVER" | tr '[:upper:]' '[:lower:]')"
    if [[ -n "$SERVER_LOWER" ]] && [[ "$SERVER_LOWER" == *live* || "$SERVER_LOWER" == *real* ]]; then
        if [ "$ALLOW_LIVE_OVERRIDE" != "I_UNDERSTAND_LIVE_RISK" ]; then
            echo "[SAFETY BLOCK] MT5_DEMO_SERVER='$MT5_DEMO_SERVER' appears to be a LIVE/REAL server!" >&2
            echo "               Aborted strictly per .agents/rules/xauusd-quant-rules.md (Demo Only)." >&2
            exit 2
        fi
    fi

    if [ ! -f "$MT5_EXPERTS_DIR/${EA_NAME}.ex5" ]; then
        echo "[INFO] ${EA_NAME}.ex5 not present yet — compiling first..."
        deploy_and_compile
    fi

    if [ -n "${MT5_SYMBOL_OVERRIDE:-}" ]; then
        MT5_SYMBOL="$MT5_SYMBOL_OVERRIDE"
    elif [ -z "$MT5_DEMO_PASSWORD" ] && [ -d "$MT5_DIR/Bases/MetaQuotes-Demo" ] && [ ! -d "$MT5_DIR/Bases/WCGGroup-Server" ]; then
        if [ "$MT5_SYMBOL" = "XAUUSD.std" ]; then
            echo "  -> Detected active manual login on MetaQuotes-Demo (no .std suffix); auto-selecting Symbol=XAUUSD"
            MT5_SYMBOL="XAUUSD"
        fi
    fi

    # Optional HFT mode preset file when overriding non-default mode
    local expert_params_line=""
    if [ "$EA_NAME" = "HFT_XAUUSD_Scalper" ] && [ "$HFT_MODE" != "MODE_STANDARD" ]; then
        local mode_num="1"
        case "$HFT_MODE" in
            MODE_CONSERVATIVE) mode_num="0" ;;
            MODE_STANDARD)     mode_num="1" ;;
            MODE_TURBO_DEMO)   mode_num="2" ;;
        esac
        mkdir -p "$MT5_PRESETS_DIR"
        "$PYTHON_BIN" - "$MT5_PRESETS_DIR/hft_demo.set" "$mode_num" <<'PYSET'
import sys
from pathlib import Path
p, val = Path(sys.argv[1]), sys.argv[2]
content = f"InpHFTMode={val}||1||0||2||N\r\n"
p.write_text("\ufeff" + content, encoding="utf-16-le")
PYSET
        expert_params_line="ExpertParameters=hft_demo.set"
        echo "  -> Prepared MQL5/Presets/hft_demo.set (InpHFTMode=$HFT_MODE [$mode_num])"
    fi

    echo "[Step 4.1] Generating Demo autostart INI (Expert=$EA_NAME, Mode=$HFT_MODE, Symbol=$MT5_SYMBOL, Period=M1)..."
    mkdir -p "$PROJECT_DIR/config" "$MT5_CONFIG_DIR"

    {
        echo "; Auto-generated by deploy_mt5_mac.sh — gitignored, Demo Only"
        if [ -n "$MT5_DEMO_LOGIN" ] && [ -n "$MT5_DEMO_PASSWORD" ] && [ -n "$MT5_DEMO_SERVER" ]; then
            echo "[Common]"
            echo "Login=$MT5_DEMO_LOGIN"
            echo "Password=$MT5_DEMO_PASSWORD"
            echo "Server=$MT5_DEMO_SERVER"
            echo "KeepPrivate=1"
            echo "NewsEnable=0"
            echo ""
        fi
        echo "[Experts]"
        echo "Enabled=1"
        echo "AllowLiveTrading=1"
        echo "AllowDllImport=0"
        echo "Account=0"
        echo "Profile=0"
        echo ""
        echo "[StartUp]"
        echo "Expert=$EA_NAME"
        if [ -n "$expert_params_line" ]; then
            echo "$expert_params_line"
        fi
        echo "Symbol=$MT5_SYMBOL"
        echo "Period=M1"
        echo "ShutdownTerminal=0"
    } > "$LOCAL_INI"
    chmod 600 "$LOCAL_INI"
    cp -f "$LOCAL_INI" "$MT5_CONFIG_DIR/mrdgs_demo_autostart.ini"
    chmod 600 "$MT5_CONFIG_DIR/mrdgs_demo_autostart.ini"

    if [ -n "$MT5_DEMO_LOGIN" ] && [ -n "$MT5_DEMO_PASSWORD" ] && [ -n "$MT5_DEMO_SERVER" ]; then
        echo "  -> Configured automatic Demo login for Login=$MT5_DEMO_LOGIN Server=$MT5_DEMO_SERVER (password masked)"
    else
        echo "  -> .env Demo credentials blank: preserving existing manual MT5 login session"
    fi

    echo "[Step 4.2] Stopping existing MT5 terminal (graceful TERM)..."
    pkill -TERM -f "terminal64.exe" >/dev/null 2>&1 || true
    sleep 4
    if pgrep -f "terminal64.exe" >/dev/null 2>&1; then
        pkill -KILL -f "terminal64.exe" >/dev/null 2>&1 || true
        sleep 2
    fi
    # Harden config & remove stale charts AFTER old terminal exits so shutdown cannot rewrite them!
    harden_mt5_stability

    (
        cd "$MT5_DIR"
        nohup env WINEPREFIX="$WINEPREFIX_DIR" WINEDEBUG=-all \
            "$WINE_BIN" terminal64.exe \
            /portable \
            /config:'config\mrdgs_demo_autostart.ini' \
            >/tmp/mrdgs_mt5_wine_launch.log 2>&1 &
    )

    echo "  -> Launched MT5 terminal64.exe in background ($EA_NAME on $MT5_SYMBOL M1)."
}

verify_logs() {
    local wait_secs="${1:-75}"
    check_mt5_installed
    if [ "$wait_secs" -gt 0 ]; then
        echo "[Step 5.1] Waiting ${wait_secs}s for MT5 Demo connection, tick warmup & live HFT Heartbeat/Funnel..."
        sleep "$wait_secs"
    fi

    "$PYTHON_BIN" - "$MT5_TERM_LOGS_DIR" "$MT5_MQL_LOGS_DIR" "$MT5_FILES_DIR" "$EA_NAME" <<'PY'
import csv
import sys
from pathlib import Path

term_dir, mql_dir, files_dir, ea_name = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4]

def read_latest_log(d: Path) -> tuple[str, list[str]]:
    if not d.exists():
        return ("(missing)", [])
    logs = sorted(d.glob("20*.log"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not logs:
        return ("(none)", [])
    p = logs[0]
    raw = p.read_bytes()
    txt = raw.decode("utf-16-le", errors="replace") if b"\x00" in raw[:128] else raw.decode("utf-8", errors="replace")
    return (p.name, [ln.strip() for ln in txt.lstrip("\ufeff").splitlines() if ln.strip()])

t_name, t_lines = read_latest_log(term_dir)
m_name, m_lines = read_latest_log(mql_dir)

print(f"\n================ MT5 LIVE DEMO ACCEPTANCE REPORT ({ea_name}) ================")
print(f"Terminal Log : {t_name} ({len(t_lines)} lines)")
print(f"Experts Log  : {m_name} ({len(m_lines)} lines)")

conn_lines = [l for l in t_lines if "authorized on" in l.lower() or "connected" in l.lower()]
print("\n[1] Broker Demo Connection:")
for l in conn_lines[-5:]:
    print("   ", l)

init_lines = [l for l in m_lines if ("[HFT-XAUUSD" in l or "[MR-DGS" in l) and ("Init OK" in l or "Loaded" in l or "WARNING" in l or "SAFETY" in l or "DEMO .std" in l)]
ea_load_lines = [l for l in t_lines if ea_name in l]
print(f"\n[2] {ea_name}.ex5 Load & Initialization:")
for l in ea_load_lines[-4:]:
    print("   [Terminal]", l)
for l in init_lines[-6:]:
    print("   [Experts] ", l)

hb_lines = [l for l in m_lines if ("[HFT-XAUUSD] Heartbeat" in l or "[MR-DGS] Heartbeat" in l)]
print(f"\n[3] Live Experts Heartbeats ({len(hb_lines)} captured):")
for l in hb_lines[-4:]:
    print("   ", l)

entry_lines = [l for l in m_lines if ("[HFT-XAUUSD] ENTRY" in l or "[HFT-JOURNAL]" in l or "[HFT-XAUUSD] Closed" in l or "Order rejected" in l)]
if entry_lines:
    print(f"\n[3b] Live HFT Trade Events ({len(entry_lines)} captured):")
    for l in entry_lines[-8:]:
        print("   ", l)

hb_file = files_dir / "mrdgs_live_heartbeat.txt"
print("\n[4] Flushed Live Heartbeat Snapshot (mrdgs_live_heartbeat.txt):")
if hb_file.exists():
    print("   ", hb_file.read_text(encoding="utf-8", errors="ignore").strip())
else:
    print("    (not written yet)")

funnel_file = files_dir / "signal_funnel.csv"
print("\n[5] Signal Funnel Telemetry (signal_funnel.csv):")
if funnel_file.exists():
    with funnel_file.open("r", encoding="utf-8", errors="ignore") as fh:
        rows = list(csv.DictReader(fh))
    if rows:
        r = rows[-1]
        print(f"    Rows={len(rows)} | Latest={r.get('timestamp_utc')} | Mode={r.get('mode')} | Ticks={r.get('ticks_5m')} ({r.get('ticks_per_sec')} t/s) | Eval={r.get('eval_count')} | PassSpread={r.get('passed_spread')} | Sig(H1/H2/H3)={r.get('signals_h1')}/{r.get('signals_h2')}/{r.get('signals_h3')} | Orders={r.get('orders_sent')} | Spread={r.get('spread_bps')}bps | MinTP=${r.get('min_tp_usd')}")
    else:
        print("    (header only; awaiting first 60s flush)")
else:
    print("    (not created yet)")

print("=============================================================================\n")
PY
}

MODE="${1:---compile-only}"
case "$MODE" in
    --compile-only)
        deploy_and_compile
        ;;
    --launch)
        launch_demo_mt5
        ;;
    --verify-logs)
        verify_logs "${2:-75}"
        ;;
    --all)
        deploy_and_compile
        launch_demo_mt5
        verify_logs "${2:-75}"
        ;;
    *)
        echo "Usage: $0 [--compile-only | --launch | --verify-logs [seconds] | --all [seconds]]"
        exit 2
        ;;
esac
