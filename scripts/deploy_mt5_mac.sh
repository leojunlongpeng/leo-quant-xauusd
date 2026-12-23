#!/usr/bin/env bash
# ==============================================================================
# MR-DGS v1.0 macOS Desktop MetaTrader 5 Auto-Deploy, Compile & Demo Launch
# Project: xauusd leo
#
# Usage:
#   ./scripts/deploy_mt5_mac.sh --compile-only   # Step 3: Deploy files & compile to 0 errors
#   ./scripts/deploy_mt5_mac.sh --launch         # Step 4: Safety-checked Demo autostart launch
#   ./scripts/deploy_mt5_mac.sh --verify-logs 75 # Step 5: Wait & verify live Demo logs
#   ./scripts/deploy_mt5_mac.sh --all            # Run compile -> launch -> verify-logs
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
VENV_PY="$PROJECT_DIR/.venv/bin/python"
PYTHON_BIN="$( [ -x "$VENV_PY" ] && echo "$VENV_PY" || command -v python3 )"

MT5_APP="/Applications/MetaTrader 5.app"
WINE_BIN="$MT5_APP/Contents/SharedSupport/wine/bin/wine"
WINESERVER_BIN="$MT5_APP/Contents/SharedSupport/wine/bin/wineserver"
WINEPREFIX_DIR="$HOME/Library/Application Support/net.metaquotes.wine.metatrader5"
MT5_DIR="$WINEPREFIX_DIR/drive_c/Program Files/MetaTrader 5"

EA_SRC="$PROJECT_DIR/execution/MRDGS_XAUUSD.mq5"
NEWS_CSV="$PROJECT_DIR/execution/news_blackout.csv"
ENV_FILE="$PROJECT_DIR/.env"
LOCAL_INI="$PROJECT_DIR/config/mrdgs_demo_autostart.ini"

MT5_EXPERTS_DIR="$MT5_DIR/MQL5/Experts"
MT5_FILES_DIR="$MT5_DIR/MQL5/Files"
MT5_CONFIG_DIR="$MT5_DIR/config"
MT5_MQL_LOGS_DIR="$MT5_DIR/MQL5/logs"
MT5_TERM_LOGS_DIR="$MT5_DIR/logs"

WIN_MT5_ROOT='C:\Program Files\MetaTrader 5'
WIN_EA_PATH="$WIN_MT5_ROOT\\MQL5\\Experts\\MRDGS_XAUUSD.mq5"
WIN_COMPILE_LOG="$WIN_MT5_ROOT\\MQL5\\logs\\mrdgs_compile.log"
WIN_INI_PATH="$WIN_MT5_ROOT\\config\\mrdgs_demo_autostart.ini"

check_mt5_installed() {
    if [ ! -x "$WINE_BIN" ]; then
        echo "[ERROR] Official macOS Desktop MetaTrader 5 Wine runtime not found at: $WINE_BIN" >&2
        exit 1
    fi
    if [ ! -d "$MT5_DIR" ] || [ ! -f "$MT5_DIR/MetaEditor64.exe" ]; then
        echo "[ERROR] MT5 Wine prefix not initialized yet at: $MT5_DIR" >&2
        echo "        Please launch '/Applications/MetaTrader 5.app' once to unpack its Wine directory." >&2
        exit 1
    fi
}

load_env_safely() {
    # Parse .env key=value lines cleanly without executing arbitrary shell code or printing secrets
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
                # Strip optional surrounding single/double quotes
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
        rm -f "$charts_dir"/chart0[3-9].chr "$charts_dir"/chart[1-9][0-9].chr 2>/dev/null || true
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
seen = set()
for ln in txt.splitlines():
    stripped = ln.strip()
    matched = False
    for k, v in updates.items():
        if stripped.startswith(k + "="):
            out_lines.append(f"{k}={v}")
            seen.add(k)
            matched = True
            break
    if not matched:
        out_lines.append(ln)
ini_p.write_text(("\ufeff" if enc == "utf-16-le" else "") + "\r\n".join(out_lines) + "\r\n", encoding=enc)
PYINI
}

deploy_and_compile() {
    check_mt5_installed
    echo "[Step 3.1] Deploying MRDGS_XAUUSD.mq5 and news_blackout.csv into MT5 Wine Data Folder..."
    mkdir -p "$MT5_EXPERTS_DIR" "$MT5_FILES_DIR" "$MT5_MQL_LOGS_DIR"

    if [ ! -f "$NEWS_CSV" ]; then
        echo "[INFO] news_blackout.csv missing; generating via premarket_check.py..."
        "$PYTHON_BIN" "$PROJECT_DIR/scripts/premarket_check.py" >/dev/null || true
    fi

    cp -f "$EA_SRC" "$MT5_EXPERTS_DIR/MRDGS_XAUUSD.mq5"
    if [ -f "$PROJECT_DIR/execution/ml_policy.json" ]; then
        cp -f "$PROJECT_DIR/execution/ml_policy.json" "$MT5_FILES_DIR/ml_policy.json"
        echo "  -> Copied ml_policy.json into MQL5/Files/"
    fi
    if [ -f "$NEWS_CSV" ]; then
        cp -f "$NEWS_CSV" "$MT5_FILES_DIR/news_blackout.csv"
        echo "  -> Copied news_blackout.csv ($(wc -l < "$NEWS_CSV" | tr -d ' ') events)"
    else
        echo "  -> WARNING: news_blackout.csv not found; EA will run with calendar warning only."
    fi

    rm -f "$MT5_EXPERTS_DIR/MRDGS_XAUUSD.ex5" "$MT5_MQL_LOGS_DIR/mrdgs_compile.log" "$MT5_EXPERTS_DIR/MRDGS_XAUUSD.log"

    echo "[Step 3.2] Running MetaEditor64.exe via bundled Wine (relative space-free paths)..."
    set +e
    (
        cd "$MT5_DIR"
        WINEPREFIX="$WINEPREFIX_DIR" WINEDEBUG=-all \
            "$WINE_BIN" MetaEditor64.exe \
            /compile:'MQL5\Experts\MRDGS_XAUUSD.mq5' \
            /log:'MQL5\logs\mrdgs_compile.log' >/dev/null 2>&1
    )
    COMPILE_RC=$?
    set -e

    LOG_PATH="$MT5_MQL_LOGS_DIR/mrdgs_compile.log"
    if [ ! -f "$LOG_PATH" ] && [ -f "$MT5_EXPERTS_DIR/MRDGS_XAUUSD.log" ]; then
        LOG_PATH="$MT5_EXPERTS_DIR/MRDGS_XAUUSD.log"
    fi

    echo "[Step 3.3] Parsing MetaEditor compile log (rc=$COMPILE_RC)..."
    "$PYTHON_BIN" - "$LOG_PATH" "$MT5_EXPERTS_DIR/MRDGS_XAUUSD.ex5" <<'PY'
import re
import sys
from pathlib import Path

log_p = Path(sys.argv[1])
ex5_p = Path(sys.argv[2])

if not log_p.exists():
    print(f"[ERROR] Compile log not found at {log_p}")
    sys.exit(2)

raw = log_p.read_bytes()
text = raw.decode("utf-16-le", errors="replace") if b"\x00" in raw[:128] else raw.decode("utf-8", errors="replace")
text = text.lstrip("\ufeff")
lines = [ln.strip() for ln in text.splitlines() if ln.strip()]

# Extract the latest MRDGS_XAUUSD compilation lines
mrdgs_lines = [ln for ln in lines if "MRDGS_XAUUSD" in ln or "error" in ln.lower() or "warning" in ln.lower() or "Result:" in ln]
tail_lines = mrdgs_lines[-12:] if mrdgs_lines else lines[-12:]
print("----- MetaEditor64 Compile Log (Latest) -----")
for ln in tail_lines:
    print(ln)
print("---------------------------------------------")

# Match either "MRDGS_XAUUSD.mq5 - 0 errors, 0 warnings" or "Result: 0 errors, 0 warnings"
matches = re.findall(r"(?:MRDGS_XAUUSD\.mq5\s*-|Result:)\s*(\d+)\s+errors?,\s*(\d+)\s+warnings?", text, re.IGNORECASE)
if not matches:
    print("[ERROR] Could not find MRDGS_XAUUSD compilation summary in log.")
    sys.exit(3)

errs, warns = int(matches[-1][0]), int(matches[-1][1])
if errs != 0:
    print(f"[FAIL] Compilation failed with {errs} error(s), {warns} warning(s).")
    sys.exit(4)

if not ex5_p.exists() or ex5_p.stat().st_size == 0:
    print(f"[FAIL] 0 errors reported, but compiled binary missing: {ex5_p}")
    sys.exit(5)

print(f"[SUCCESS] Compiled with 0 errors, {warns} warning(s)! Binary ready: {ex5_p} ({ex5_p.stat().st_size:,} bytes)")
PY
}

launch_demo_mt5() {
    check_mt5_installed
    load_env_safely

    # Safety Guardrail: Refuse Live / Real server names unless explicitly authorized
    SERVER_LOWER="$(echo "$MT5_DEMO_SERVER" | tr '[:upper:]' '[:lower:]')"
    if [[ -n "$SERVER_LOWER" ]] && [[ "$SERVER_LOWER" == *live* || "$SERVER_LOWER" == *real* ]]; then
        if [ "$ALLOW_LIVE_OVERRIDE" != "I_UNDERSTAND_LIVE_RISK" ]; then
            echo "[SAFETY BLOCK] MT5_DEMO_SERVER='$MT5_DEMO_SERVER' appears to be a LIVE/REAL server!" >&2
            echo "               Aborted strictly per .agents/rules/xauusd-quant-rules.md (Demo Only)." >&2
            exit 2
        fi
    fi

    if [ ! -f "$MT5_EXPERTS_DIR/MRDGS_XAUUSD.ex5" ]; then
        echo "[INFO] MRDGS_XAUUSD.ex5 not present yet — compiling first..."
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

    echo "[Step 4.1] Generating Demo autostart INI (Symbol=$MT5_SYMBOL, Period=M1, AllowDllImport=0)..."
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
        echo "Expert=MRDGS_XAUUSD"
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

    harden_mt5_stability
    echo "[Step 4.2] Restarting MT5 terminal with /portable /config autostart (graceful TERM)..."
    pkill -TERM -f "terminal64.exe" >/dev/null 2>&1 || true
    sleep 4
    if pgrep -f "terminal64.exe" >/dev/null 2>&1; then
        pkill -KILL -f "terminal64.exe" >/dev/null 2>&1 || true
        sleep 2
    fi

    (
        cd "$MT5_DIR"
        nohup env WINEPREFIX="$WINEPREFIX_DIR" WINEDEBUG=-all \
            "$WINE_BIN" terminal64.exe \
            /portable \
            /config:'config\mrdgs_demo_autostart.ini' \
            >/tmp/mrdgs_mt5_wine_launch.log 2>&1 &
    )

    echo "  -> Launched MT5 terminal64.exe in background (config\mrdgs_demo_autostart.ini)."
}

verify_logs() {
    local wait_secs="${1:-75}"
    check_mt5_installed
    if [ "$wait_secs" -gt 0 ]; then
        echo "[Step 5.1] Waiting ${wait_secs}s for MT5 Demo connection, M1 bar close & [MR-DGS] Heartbeat..."
        sleep "$wait_secs"
    fi

    "$PYTHON_BIN" - "$MT5_TERM_LOGS_DIR" "$MT5_MQL_LOGS_DIR" <<'PY'
import re
import sys
from pathlib import Path

term_dir = Path(sys.argv[1])
mql_dir = Path(sys.argv[2])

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

print(f"\n================ MT5 LIVE DEMO ACCEPTANCE REPORT ================")
print(f"Terminal Log : {t_name} ({len(t_lines)} lines)")
print(f"Experts Log  : {m_name} ({len(m_lines)} lines)")

# 1. Server connection
conn_lines = [l for l in t_lines if "authorized on" in l.lower() or "connected" in l.lower() or "network" in l.lower()]
print("\n[1] Broker Demo Connection:")
for l in conn_lines[-6:]:
    print("   ", l)
if not conn_lines:
    print("    (No broker authorization line found yet — check if Demo account is logged in)")

# 2. EA Load & Init OK
init_lines = [l for l in m_lines if "[MR-DGS" in l and ("Init OK" in l or "Loaded" in l or "WARNING" in l or "SAFETY" in l or "Failed" in l)]
ea_load_lines = [l for l in t_lines if "MRDGS_XAUUSD" in l]
print("\n[2] MRDGS_XAUUSD.ex5 Load & Timezone Alignment:")
for l in ea_load_lines[-5:]:
    print("   [Terminal]", l)
for l in init_lines[-6:]:
    print("   [Experts] ", l)
if not init_lines and not ea_load_lines:
    print("    (EA initialization log not seen yet)")

# 3. Heartbeat & Live Spread
hb_lines = [l for l in m_lines if "[MR-DGS] Heartbeat" in l]
print(f"\n[3] Live M1 Heartbeats ({len(hb_lines)} captured):")
for l in hb_lines[-5:]:
    print("   ", l)

# 4. Spread Diagnosis
print("\n[4] Spread & RiskStatus Diagnosis:")
if hb_lines:
    last_hb = hb_lines[-1]
    if "BLOCKED_BY_SPREAD" in last_hb:
        print("    STATUS: ALIVE — Waiting for spread <= cap (BLOCKED_BY_SPREAD).")
        print("    EXPLANATION: Standard accounts (e.g. XAUUSD.std) often quote $0.45-$0.90/oz (>1.20 bps at $3,600).")
        print("    RECOMMENDATION:")
        print("      a) Switch to a Raw ECN Demo symbol (e.g. XAUUSD.raw, ~$0.15-$0.30/oz = 0.4-0.8 bps), OR")
        print("      b) For connectivity testing on XAUUSD.std only, temporarily widen EA input `InpMaxSpreadBps` (e.g. 2.50).")
    elif "RiskStatus=OK" in last_hb:
        print("    STATUS: HEALTHY & ARMED (RiskStatus=OK — spread within 1.20 bps cap, actively monitoring signals).")
    else:
        print("    STATUS: ALIVE — Latest gate state:", last_hb)
else:
    print("    STATUS: No M1 Heartbeat captured yet (ensure Algo Trading is enabled and symbol is receiving live ticks).")
print("=================================================================\n")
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
