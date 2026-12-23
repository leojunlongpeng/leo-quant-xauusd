//+------------------------------------------------------------------+
//|                                                 MRDGS_XAUUSD.mq5 |
//|     MR-DGS v2.00 — Macro-Regime Dual-Engine Gold Scalper         |
//|     Anti-Crash Hardened | 26-Col Trade Journal | ML Meta-Filter  |
//+------------------------------------------------------------------+
#property copyright "xauusd leo — MR-DGS v2.00"
#property version   "2.00"
#property description "MR-DGS v2.00: Anti-Crash Hardened, MFE/MAE Trade Journal, Native ml_policy.json Filter"

#include <Trade\Trade.mqh>

//--- Safety & Account Controls
input group "=== Safety & Identity ==="
input ulong   InpMagicNumber         = 20261223; // EA Magic Number
input bool    InpDemoOnlySafety      = true;     // Block Real Account Execution (Safety Lock)
input int     InpBrokerUtcOffsetHrs  = 2;        // Broker Server UTC Offset (Tester fallback)
input double  InpCommissionPerLotRT  = 7.0;      // Round-Trip Commission USD / Standard Lot

//--- Macro & Volatility Regime Gate
input group "=== Layer 1: Macro & Volatility Gate ==="
input int     InpH4EmaPeriod         = 50;       // H4 Completed-Bar EMA Period
input int     InpVwap5DBars          = 6900;     // 5-Trading-Day Rolling VWAP M1 Bars (~5*1380)
input int     InpAtr1mPeriod         = 14;       // M1 ATR(14) Period
input int     InpAtr15mPeriod        = 14;       // M15 Completed-Bar ATR(14) Period
input int     InpAtr15mSmaPeriod     = 200;      // M15 ATR Baseline SMA(200)
input double  InpVolRatioMin         = 0.35;     // Min Volatility Ratio (Dead Market Cutoff)
input double  InpVolRatioMax         = 2.80;     // Max Volatility Ratio (Black Swan Cutoff)
input double  InpMaxSpreadBps        = 1.20;     // Hard Max Spread Threshold (bps)
input double  InpSpreadMedMult       = 1.60;     // Max Spread vs 60m Rolling Median Multiplier
input bool    InpHolidayHalfRisk     = true;     // Auto 0.5x Risk during Dec 23 - Jan 2 Holiday Window

//--- Layer 2: OFI Microstructure Engine
input group "=== Layer 2: OFI Z-Score (CKS 2014 Proxy) ==="
input int     InpCofiBars            = 3;        // Cumulative OFI Window (M1 Bars)
input int     InpOfiZWindow          = 60;       // OFI Z-Score Rolling Window (M1 Bars)

//--- Layer 3A: Engine A (Session ORB-Momentum)
input group "=== Layer 3A: Engine A (Session ORB) ==="
input bool    InpEnableEngineA       = true;     // Enable Engine A (London & NY COMEX ORB)
input double  InpOrWidthMinAtr15m    = 0.35;     // Min OR Width / ATR15m
input double  InpOrWidthMaxAtr15m    = 1.80;     // Max OR Width / ATR15m
input double  InpOrbBufferAtr1m      = 0.15;     // Breakout Buffer * ATR1m
input double  InpEngineAOfiZ         = 1.50;     // Min |OFI Z-Score| for Engine A
input double  InpEngineASlAtrMult    = 1.60;     // Initial SL * ATR1m
input double  InpEngineASlMinBps     = 8.0;      // Initial SL Floor (bps)
input double  InpEngineASlMaxBps     = 35.0;     // Initial SL Cap (bps)
input double  InpPartialTpR          = 1.50;     // Partial Take-Profit Trigger (R-multiple)
input double  InpPartialCloseFrac    = 0.50;     // Partial Close Fraction
input double  InpBreakevenBps        = 2.0;      // Breakeven Offset after Partial TP (bps)
input double  InpChandelierAtrMult   = 2.00;     // Chandelier Trailing Multiplier * ATR1m
input int     InpEngineATimeStopMin  = 45;       // Engine A Momentum Decay Time Stop (Minutes)
input double  InpEngineATimeStopMinR = 0.30;     // Min Unrealized R Required at Time Stop

//--- Layer 3B: Engine B (Liquidity Sweep Reversion)
input group "=== Layer 3B: Engine B (Liquidity Sweep MR) ==="
input bool    InpEnableEngineB       = true;     // Enable Engine B (Liquidity Sweep Reversion)
input double  InpVwapSweepSigma      = 2.20;     // VWAP Over-Extension Sweep Band (Sigma)
input double  InpVwapReclaimSigma    = 2.00;     // VWAP Reclaim Band (Sigma)
input int     InpHL120Lookback       = 120;      // Prior High/Low Sweep Lookback (M1 Bars)
input int     InpReclaimMaxBars      = 3;        // Max Bars Allowed for Reclaim (1-3)
input double  InpEngineBOfiZ         = 0.80;     // Min |OFI Z-Score| Reversal Confirmation
input double  InpEngineBSlBufAtr1m   = 0.50;     // SL Buffer beyond Sweep Extreme * ATR1m
input double  InpEngineBSlMinBps     = 6.0;      // Engine B SL Floor (bps)
input double  InpEngineBSlMaxBps     = 40.0;     // Engine B SL Cap (bps)
input double  InpEngineBMinNetRR     = 1.50;     // Min Pre-Trade Net R:R after Spread+Comm
input int     InpEngineBTimeStopMin  = 20;       // Engine B Reversion Time Stop (Minutes)
input double  InpEngineBMinProg      = 0.50;     // Min Progress Toward VWAP at Time Stop

//--- Layer 4: Risk & 5 Hard Kill-Switches
input group "=== Layer 4: Risk & Kill-Switches ==="
input double  InpBaseRiskPct         = 0.0035;   // Base Risk per Trade (0.35%)
input double  InpCounterRiskMult     = 0.50;     // Counter-Trend Risk Multiplier (Engine B only)
input double  InpDailyMaxDDPct       = 0.0150;   // Daily Max Drawdown Hard Lock (1.50%)
input int     InpMaxConsecLosses     = 3;        // Consecutive Losses -> Cooldown Trigger
input int     InpLossCooldownMin     = 90;       // Cooldown Duration (Minutes)
input int     InpMaxTradesPerDay     = 8;        // Max New Entries per UTC Day
input string  InpNewsCsvFile         = "news_blackout.csv"; // CSV in MQL5/Files
input string  InpMlPolicyFile        = "ml_policy.json";    // ML policy JSON in MQL5/Files
input string  InpJournalCsvFile      = "trade_journal.csv"; // 26-column journal in MQL5/Files
input int     InpNewsBeforeMin       = 15;       // Force Flat Minutes Before Tier-1 USD News
input int     InpNewsAfterMin        = 5;        // Resume Minutes After Tier-1 USD News
input int     InpRolloverNoEntryMin  = 1290;     // 21:30 UTC Stop New Entries
input int     InpRolloverFlatMin     = 1305;     // 21:45 UTC Mandatory Flat
input int     InpRolloverEndMin      = 1350;     // 22:30 UTC End Rollover Blackout

#define MAX_CHART_OBJECTS 50
#define POS_CTX_FILE      "mrdgs_active_pos_ctx.csv"
#define ML_FEAT_COUNT     11

//--- Global Handles & State
CTrade g_trade;
int    g_h4_ema_handle  = INVALID_HANDLE;
int    g_m1_atr_handle  = INVALID_HANDLE;
int    g_m15_atr_handle = INVALID_HANDLE;

datetime g_last_m1_bar_time = 0;
int      g_current_utc_day  = -1;
double   g_day_start_equity = 0.0;
int      g_daily_trades     = 0;
bool     g_daily_locked     = false;
int      g_consec_losses    = 0;
datetime g_cooldown_until   = 0;
bool     g_orb_backfilled   = false;

// Cached 5D VWAP (refreshed every 15 minutes to prevent Wine M1 copy churn)
double   g_cached_vwap5d    = 0.0;
datetime g_vwap5d_cache_ts  = 0;

// Spread 60m rolling buffer
double   g_spread_bps_ring[60];
int      g_spread_ring_count = 0;
int      g_spread_ring_idx   = 0;

// Session ORB state
int      g_ldn_orb_day = -1;
double   g_ldn_or_hi = -1.0, g_ldn_or_lo = 1e9;
int      g_ldn_or_cnt = 0;
bool     g_ldn_traded_today = false;

int      g_ny_orb_day = -1;
double   g_ny_or_hi = -1.0, g_ny_or_lo = 1e9;
int      g_ny_or_cnt = 0;
bool     g_ny_traded_today = false;

// Engine B sweep trackers
bool     g_hi_sweep_active = false;
int      g_hi_sweep_age    = 0;
double   g_hi_sweep_ext    = 0.0;
bool     g_hi_swept_vwap   = false;
bool     g_hi_swept_h120   = false;
double   g_hi_ref_h120     = 0.0;
double   g_hi_peak_ofi     = -1e9;

bool     g_lo_sweep_active = false;
int      g_lo_sweep_age    = 0;
double   g_lo_sweep_ext    = 1e9;
bool     g_lo_swept_vwap   = false;
bool     g_lo_swept_l120   = false;
double   g_lo_ref_l120     = 0.0;
double   g_lo_peak_ofi     = 1e9;

// Open position forensic context (for Module 2 trade_journal.csv)
ulong    g_pos_ticket       = 0;
string   g_pos_engine       = "";
int      g_pos_direction    = 0;
double   g_pos_init_lots    = 0.0;
double   g_pos_entry_price  = 0.0;
double   g_pos_init_sl      = 0.0;
double   g_pos_init_tp      = 0.0;
bool     g_pos_partial_done = false;
double   g_pos_init_sl_dist = 0.0;
double   g_pos_partial_tp   = 0.0;
double   g_pos_best_fav     = 0.0;
double   g_pos_risk_usd     = 0.0;
datetime g_pos_open_utc     = 0;
double   g_pos_spread_in_bps = 0.0;
double   g_pos_slippage_usd  = 0.0;
int      g_pos_h4_bias       = 0;
double   g_pos_vwap_dist_atr = 0.0;
double   g_pos_ofi_z         = 0.0;
double   g_pos_atr1m         = 0.0;
double   g_pos_vol_ratio     = 1.0;
string   g_pos_session       = "";
double   g_pos_mfe_r         = 0.0;
double   g_pos_mae_r         = 0.0;
string   g_pos_last_exit_rsn = "MANUAL_OR_SERVER_SLTP";
double   g_pos_partial_pnl   = 0.0;

// News blackout timestamps (UTC unix seconds)
datetime g_news_times[];

// Module 3: Native ML Meta-Labeling Policy state (zero Python runtime dependency)
bool     g_ml_loaded          = false;
bool     g_ml_enabled         = false;
double   g_ml_min_prob        = 0.45;
double   g_ml_max_spread_bps  = 1.20;
double   g_ml_intercept       = 0.0;
string   g_ml_blocked_sess    = "";
datetime g_ml_last_reload_ts  = 0;
string   g_ml_feat_names[ML_FEAT_COUNT] = {
   "is_engine_a", "direction", "spread_entry_bps", "h4_trend_bias",
   "counter_trend_flag", "abs_vwap_dist_atr", "abs_ofi_zscore",
   "signed_ofi_zscore", "vol_ratio", "is_london_orb", "is_ny_orb"
};
double   g_ml_mean[ML_FEAT_COUNT];
double   g_ml_std[ML_FEAT_COUNT];
double   g_ml_weight[ML_FEAT_COUNT];

//+------------------------------------------------------------------+
//| Lightweight JSON Parsing Helpers for MQL5/Files/ml_policy.json   |
//+------------------------------------------------------------------+
double JsonExtractNumber(const string &json, const string &key, double def_val, int start_pos = 0)
{
   string pat = "\"" + key + "\"";
   int p = StringFind(json, pat, start_pos);
   if(p < 0) return def_val;
   int colon = StringFind(json, ":", p + StringLen(pat));
   if(colon < 0) return def_val;
   int i = colon + 1;
   int n = StringLen(json);
   while(i < n)
   {
      ushort ch = StringGetCharacter(json, i);
      if(ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n') i++;
      else break;
   }
   int s = i;
   while(i < n)
   {
      ushort ch = StringGetCharacter(json, i);
      if((ch >= '0' && ch <= '9') || ch == '-' || ch == '+' || ch == '.' || ch == 'e' || ch == 'E') i++;
      else break;
   }
   if(i <= s) return def_val;
   return StringToDouble(StringSubstr(json, s, i - s));
}

bool JsonExtractBool(const string &json, const string &key, bool def_val)
{
   string pat = "\"" + key + "\"";
   int p = StringFind(json, pat, 0);
   if(p < 0) return def_val;
   int colon = StringFind(json, ":", p + StringLen(pat));
   if(colon < 0) return def_val;
   string tail = StringSubstr(json, colon + 1, 16);
   StringToLower(tail);
   if(StringFind(tail, "true") >= 0) return true;
   if(StringFind(tail, "false") >= 0) return false;
   return def_val;
}

string JsonExtractArrayRaw(const string &json, const string &key)
{
   string pat = "\"" + key + "\"";
   int p = StringFind(json, pat, 0);
   if(p < 0) return "";
   int b0 = StringFind(json, "[", p + StringLen(pat));
   if(b0 < 0) return "";
   int b1 = StringFind(json, "]", b0 + 1);
   if(b1 < 0) return "";
   return StringSubstr(json, b0 + 1, b1 - b0 - 1);
}

void LoadMlPolicyIfNeeded(datetime now_utc, bool force = false)
{
   if(!force && g_ml_loaded && (now_utc - g_ml_last_reload_ts) < 300) return;
   g_ml_last_reload_ts = now_utc;

   if(!FileIsExist(InpMlPolicyFile))
   {
      if(!g_ml_loaded)
      {
         g_ml_enabled = false;
         g_ml_max_spread_bps = InpMaxSpreadBps;
         g_ml_loaded = true;
         PrintFormat("[MR-DGS-ML] No 'MQL5/Files/%s' found; ML filter disabled.", InpMlPolicyFile);
      }
      return;
   }

   int fh = FileOpen(InpMlPolicyFile, FILE_READ | FILE_BIN);
   if(fh == INVALID_HANDLE) return;
   ulong sz = FileSize(fh);
   if(sz == 0 || sz > 262144) { FileClose(fh); return; }
   uchar buf[];
   ArrayResize(buf, (int)sz);
   FileReadArray(fh, buf, 0, (int)sz);
   FileClose(fh);
   string json = CharArrayToString(buf, 0, WHOLE_ARRAY, CP_UTF8);
   ArrayFree(buf);

   g_ml_enabled        = JsonExtractBool(json, "enabled", false);
   g_ml_min_prob       = JsonExtractNumber(json, "min_win_prob", 0.45);
   g_ml_max_spread_bps = MathMin(InpMaxSpreadBps, JsonExtractNumber(json, "max_spread_bps_override", InpMaxSpreadBps));
   g_ml_intercept      = JsonExtractNumber(json, "intercept", 0.0);
   g_ml_blocked_sess   = JsonExtractArrayRaw(json, "blocked_sessions");

   int feats_pos = StringFind(json, "\"features\"");
   for(int i = 0; i < ML_FEAT_COUNT; i++)
   {
      g_ml_mean[i]   = 0.0;
      g_ml_std[i]    = 1.0;
      g_ml_weight[i] = 0.0;
      if(feats_pos >= 0)
      {
         int fp = StringFind(json, "\"" + g_ml_feat_names[i] + "\"", feats_pos);
         if(fp >= 0)
         {
            g_ml_mean[i]   = JsonExtractNumber(json, "mean", 0.0, fp);
            double sd      = JsonExtractNumber(json, "std", 1.0, fp);
            g_ml_std[i]    = (sd > 1e-6) ? sd : 1.0;
            g_ml_weight[i] = JsonExtractNumber(json, "weight", 0.0, fp);
         }
      }
   }

   if(force || !g_ml_loaded)
   {
      PrintFormat("[MR-DGS-ML] Loaded %s | enabled=%s | min_prob=%.2f | max_spread=%.2f bps | blocked=[%s]",
                  InpMlPolicyFile, g_ml_enabled ? "TRUE" : "FALSE(SHADOW)", g_ml_min_prob, g_ml_max_spread_bps, g_ml_blocked_sess);
   }
   g_ml_loaded = true;
}

double ScoreMlWinProb(
   bool is_engine_a, int direction, double spread_bps, int h4_bias,
   double vwap_dist_atr, double ofi_z, double vol_ratio, string sess_label)
{
   double x[ML_FEAT_COUNT];
   x[0]  = is_engine_a ? 1.0 : 0.0;
   x[1]  = (double)direction;
   x[2]  = spread_bps;
   x[3]  = (double)h4_bias;
   x[4]  = ((direction * h4_bias) < 0) ? 1.0 : 0.0;
   x[5]  = MathAbs(vwap_dist_atr);
   x[6]  = MathAbs(ofi_z);
   x[7]  = ofi_z * (double)direction;
   x[8]  = vol_ratio;
   x[9]  = (StringFind(sess_label, "LONDON") >= 0) ? 1.0 : 0.0;
   x[10] = (StringFind(sess_label, "NY") >= 0) ? 1.0 : 0.0;

   double logit = g_ml_intercept;
   for(int i = 0; i < ML_FEAT_COUNT; i++)
      logit += g_ml_weight[i] * ((x[i] - g_ml_mean[i]) / MathMax(g_ml_std[i], 1e-6));

   if(logit > 15.0) return 0.9999;
   if(logit < -15.0) return 0.0001;
   return 1.0 / (1.0 + MathExp(-logit));
}

bool CheckMlGate(
   bool is_engine_a, int direction, double spread_bps, int h4_bias,
   double vwap_dist_atr, double ofi_z, double vol_ratio, string sess_label)
{
   if(StringLen(g_ml_blocked_sess) > 0 && StringFind(g_ml_blocked_sess, "\"" + sess_label + "\"") >= 0)
   {
      PrintFormat("[MR-DGS-ML] Filtered out by blocked_sessions (%s)", sess_label);
      return false;
   }
   double prob = ScoreMlWinProb(is_engine_a, direction, spread_bps, h4_bias, vwap_dist_atr, ofi_z, vol_ratio, sess_label);
   if(g_ml_enabled && prob < g_ml_min_prob)
   {
      PrintFormat("[MR-DGS-ML] Filtered out (prob=%.2f < %.2f) | %s Dir=%+d",
                  prob, g_ml_min_prob, is_engine_a ? "EngineA" : "EngineB", direction);
      return false;
   }
   PrintFormat("[MR-DGS-ML] Score=%.2f (thresh=%.2f, mode=%s) | %s Dir=%+d",
               prob, g_ml_min_prob, g_ml_enabled ? "ACTIVE" : "SHADOW", is_engine_a ? "EngineA" : "EngineB", direction);
   return true;
}

//+------------------------------------------------------------------+
//| Module 2: Persistent Active-Position Context & 26-Col Journal    |
//+------------------------------------------------------------------+
void SaveActivePosContext()
{
   int fh = FileOpen(POS_CTX_FILE, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, StringFormat("%I64u,%s,%d,%.2f,%.5f,%.5f,%.5f,%d,%.5f,%.5f,%.5f,%.2f,%d,%.4f,%.4f,%d,%.4f,%.4f,%.4f,%.4f,%s,%.4f,%.4f,%.4f\n",
      g_pos_ticket, g_pos_engine, g_pos_direction, g_pos_init_lots, g_pos_entry_price,
      g_pos_init_sl, g_pos_init_tp, g_pos_partial_done ? 1 : 0, g_pos_init_sl_dist,
      g_pos_partial_tp, g_pos_best_fav, g_pos_risk_usd, (long)g_pos_open_utc,
      g_pos_spread_in_bps, g_pos_slippage_usd, g_pos_h4_bias, g_pos_vwap_dist_atr,
      g_pos_ofi_z, g_pos_atr1m, g_pos_vol_ratio, g_pos_session, g_pos_mfe_r, g_pos_mae_r, g_pos_partial_pnl));
   FileClose(fh);
}

void LoadActivePosContext()
{
   if(!FileIsExist(POS_CTX_FILE)) return;
   int fh = FileOpen(POS_CTX_FILE, FILE_READ | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   string line = FileReadString(fh);
   FileClose(fh);
   string parts[];
   if(StringSplit(line, ',', parts) < 24) { ArrayFree(parts); return; }
   g_pos_ticket        = (ulong)StringToInteger(parts[0]);
   g_pos_engine        = parts[1];
   g_pos_direction     = (int)StringToInteger(parts[2]);
   g_pos_init_lots     = StringToDouble(parts[3]);
   g_pos_entry_price   = StringToDouble(parts[4]);
   g_pos_init_sl       = StringToDouble(parts[5]);
   g_pos_init_tp       = StringToDouble(parts[6]);
   g_pos_partial_done  = (StringToInteger(parts[7]) != 0);
   g_pos_init_sl_dist  = StringToDouble(parts[8]);
   g_pos_partial_tp    = StringToDouble(parts[9]);
   g_pos_best_fav      = StringToDouble(parts[10]);
   g_pos_risk_usd      = StringToDouble(parts[11]);
   g_pos_open_utc      = (datetime)StringToInteger(parts[12]);
   g_pos_spread_in_bps = StringToDouble(parts[13]);
   g_pos_slippage_usd  = StringToDouble(parts[14]);
   g_pos_h4_bias       = (int)StringToInteger(parts[15]);
   g_pos_vwap_dist_atr = StringToDouble(parts[16]);
   g_pos_ofi_z         = StringToDouble(parts[17]);
   g_pos_atr1m         = StringToDouble(parts[18]);
   g_pos_vol_ratio     = StringToDouble(parts[19]);
   g_pos_session       = parts[20];
   g_pos_mfe_r         = StringToDouble(parts[21]);
   g_pos_mae_r         = StringToDouble(parts[22]);
   g_pos_partial_pnl   = StringToDouble(parts[23]);
   ArrayFree(parts);
}

void ClearActivePosContext()
{
   g_pos_ticket = 0; g_pos_engine = ""; g_pos_direction = 0; g_pos_partial_done = false;
   g_pos_mfe_r = 0.0; g_pos_mae_r = 0.0; g_pos_partial_pnl = 0.0; g_pos_last_exit_rsn = "MANUAL_OR_SERVER_SLTP";
   if(FileIsExist(POS_CTX_FILE)) FileDelete(POS_CTX_FILE);
}

void EnsureJournalHeader()
{
   if(FileIsExist(InpJournalCsvFile)) return;
   int fh = FileOpen(InpJournalCsvFile, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, "trade_id,open_time_utc,close_time_utc,symbol,engine,direction,lots,entry_price,exit_price,sl_price,tp_price,spread_entry_bps,spread_exit_bps,slippage_usd,h4_trend_bias,vwap_dist_atr,ofi_zscore,atr_1m,vol_ratio,session_name,hold_minutes,mfe_r,mae_r,exit_reason,pnl_usd,r_multiple\n");
   FileClose(fh);
}

void AppendTradeJournalRow(
   ulong deal_ticket, datetime close_utc, double exit_price, double total_pnl_usd,
   double spread_exit_bps, string exit_reason)
{
   EnsureJournalHeader();
   int fh = FileOpen(InpJournalCsvFile, FILE_READ | FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileSeek(fh, 0, SEEK_END);

   double hold_min = (g_pos_open_utc > 0) ? (double)(close_utc - g_pos_open_utc) / 60.0 : 0.0;
   double r_mult   = (g_pos_risk_usd > 1e-6) ? (total_pnl_usd / g_pos_risk_usd) : 0.0;
   string row = StringFormat("%I64u,%s,%s,%s,%s,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.3f,%.3f,%.4f,%d,%.3f,%.3f,%.3f,%.3f,%s,%.2f,%.3f,%.3f,%s,%.2f,%.3f\n",
      deal_ticket,
      TimeToString(g_pos_open_utc > 0 ? g_pos_open_utc : close_utc, TIME_DATE | TIME_SECONDS),
      TimeToString(close_utc, TIME_DATE | TIME_SECONDS),
      _Symbol,
      StringLen(g_pos_engine) > 0 ? g_pos_engine : "UNKNOWN",
      g_pos_direction,
      g_pos_init_lots,
      g_pos_entry_price,
      exit_price,
      g_pos_init_sl,
      g_pos_init_tp,
      g_pos_spread_in_bps,
      spread_exit_bps,
      g_pos_slippage_usd,
      g_pos_h4_bias,
      g_pos_vwap_dist_atr,
      g_pos_ofi_z,
      g_pos_atr1m,
      g_pos_vol_ratio,
      StringLen(g_pos_session) > 0 ? g_pos_session : "UNKNOWN",
      hold_min,
      g_pos_mfe_r,
      g_pos_mae_r,
      exit_reason,
      total_pnl_usd,
      r_mult);
   FileWriteString(fh, row);
   FileClose(fh);
}

//+------------------------------------------------------------------+
//| Utility: Strict UTC Time & Rounded Server-GMT Offset             |
//+------------------------------------------------------------------+
datetime GetNowUTC()
{
   if(MQLInfoInteger(MQL_TESTER))
      return TimeCurrent() - (InpBrokerUtcOffsetHrs * 3600);
   return TimeGMT();
}

int GetServerMinusGmtSeconds()
{
   if(MQLInfoInteger(MQL_TESTER))
      return InpBrokerUtcOffsetHrs * 3600;
   long diff = (long)(TimeCurrent() - TimeGMT());
   return (int)((long)MathRound((double)diff / 900.0) * 900);
}

bool IsUKDST(datetime utc_time)
{
   MqlDateTime dt;
   TimeToStruct(utc_time, dt);
   if(dt.mon < 3 || dt.mon > 10) return false;
   if(dt.mon > 3 && dt.mon < 10) return true;
   int prev_sun = dt.day - dt.day_of_week;
   if(dt.mon == 3) return (prev_sun >= 25) && (dt.day_of_week > 0 || dt.hour >= 1);
   return (prev_sun < 25) || (dt.day_of_week == 0 && dt.hour < 1);
}

bool IsUSDST(datetime utc_time)
{
   MqlDateTime dt;
   TimeToStruct(utc_time, dt);
   if(dt.mon < 3 || dt.mon > 11) return false;
   if(dt.mon > 3 && dt.mon < 11) return true;
   int prev_sun = dt.day - dt.day_of_week;
   if(dt.mon == 3) return (prev_sun >= 8) && (dt.day_of_week > 0 || dt.hour >= 7);
   return (prev_sun < 1) || (dt.day_of_week == 0 && dt.hour < 6);
}

bool IsHolidayWindow(datetime utc_time)
{
   if(!InpHolidayHalfRisk) return false;
   MqlDateTime dt;
   TimeToStruct(utc_time, dt);
   int mmdd = dt.mon * 100 + dt.day;
   return (mmdd >= 1223 || mmdd <= 102);
}

void LoadNewsBlackoutFile()
{
   ArrayResize(g_news_times, 0);
   int fh = FileOpen(InpNewsCsvFile, FILE_READ | FILE_CSV | FILE_ANSI, ',');
   if(fh == INVALID_HANDLE)
   {
      PrintFormat("[MR-DGS] WARNING: News file 'MQL5/Files/%s' missing (err=%d). Continuing without calendar blocks.", InpNewsCsvFile, GetLastError());
      return;
   }
   while(!FileIsEnding(fh))
   {
      string col1 = FileReadString(fh);
      string col2 = FileReadString(fh);
      long ts = StringToInteger(col1);
      if(ts > 1600000000)
      {
         int sz = ArraySize(g_news_times);
         ArrayResize(g_news_times, sz + 1);
         g_news_times[sz] = (datetime)ts;
      }
   }
   FileClose(fh);
   PrintFormat("[MR-DGS] Loaded %d Tier-1 USD macro news blackout events.", ArraySize(g_news_times));
}

bool IsInNewsBlackout(datetime utc_time)
{
   int n = ArraySize(g_news_times);
   for(int i = 0; i < n; i++)
      if(utc_time >= (g_news_times[i] - InpNewsBeforeMin * 60) && utc_time <= (g_news_times[i] + InpNewsAfterMin * 60))
         return true;
   return false;
}

//+------------------------------------------------------------------+
//| Spread bps & Rolling 60m Median Firewall                         |
//+------------------------------------------------------------------+
double GetCurrentSpreadUsd()
{
   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double pt  = SymbolInfoDouble(_Symbol, SYMBOL_POINT);
   return MathMax(ask - bid, pt > 0.0 ? pt : 0.01);
}

double GetCurrentSpreadBps()
{
   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   return (mid > 0.0) ? (((ask - bid) / mid) * 10000.0) : 999.0;
}

void RecordSpreadSample(double spread_bps)
{
   g_spread_bps_ring[g_spread_ring_idx] = spread_bps;
   g_spread_ring_idx = (g_spread_ring_idx + 1) % 60;
   if(g_spread_ring_count < 60) g_spread_ring_count++;
}

double GetEffectiveSpreadCapBps()
{
   double hard_cap = (g_ml_loaded && g_ml_max_spread_bps > 0.0) ? MathMin(InpMaxSpreadBps, g_ml_max_spread_bps) : InpMaxSpreadBps;
   if(g_spread_ring_count < 5) return hard_cap;
   double tmp[];
   ArrayResize(tmp, g_spread_ring_count);
   for(int i = 0; i < g_spread_ring_count; i++) tmp[i] = g_spread_bps_ring[i];
   ArraySort(tmp);
   int mid = g_spread_ring_count / 2;
   double med = ((g_spread_ring_count % 2) == 1) ? tmp[mid] : 0.5 * (tmp[mid - 1] + tmp[mid]);
   ArrayFree(tmp);
   return MathMin(hard_cap, InpSpreadMedMult * med);
}

//+------------------------------------------------------------------+
//| Completed-Bar Indicator Helpers (Strictly Zero Look-Ahead)       |
//+------------------------------------------------------------------+
bool GetCompletedH4Ema50(double &val)
{
   double buf[1];
   if(CopyBuffer(g_h4_ema_handle, 0, 1, 1, buf) != 1) return false;
   val = buf[0];
   return (val > 0.0 && MathIsValidNumber(val));
}

bool GetCompletedAtr1m(double &val)
{
   double buf[1];
   if(CopyBuffer(g_m1_atr_handle, 0, 1, 1, buf) != 1) return false;
   val = buf[0];
   return (val > 0.0 && MathIsValidNumber(val));
}

bool GetCompletedAtr15mAndVolRatio(double &atr15, double &vol_ratio)
{
   double buf[];
   ArraySetAsSeries(buf, true);
   if(CopyBuffer(g_m15_atr_handle, 0, 1, InpAtr15mSmaPeriod, buf) != InpAtr15mSmaPeriod) { ArrayFree(buf); return false; }
   atr15 = buf[0];
   double sum = 0.0;
   for(int i = 0; i < InpAtr15mSmaPeriod; i++) sum += buf[i];
   ArrayFree(buf);
   double sma = sum / (double)InpAtr15mSmaPeriod;
   if(sma <= 1e-9 || atr15 <= 0.0) return false;
   vol_ratio = atr15 / sma;
   return true;
}

bool ComputeIntradayVwap(datetime now_utc, double &vwap, double &vwap_std, int &bar_cnt)
{
   MqlRates rates[];
   ArraySetAsSeries(rates, true);
   int copied = CopyRates(_Symbol, PERIOD_M1, 1, 1440, rates);
   if(copied < 10) { ArrayFree(rates); return false; }

   int srv_offset_sec = GetServerMinusGmtSeconds();
   MqlDateTime dt_now;
   TimeToStruct(now_utc, dt_now);
   int target_day = dt_now.year * 10000 + dt_now.mon * 100 + dt_now.day;

   int day_start_idx = -1;
   for(int i = 0; i < copied; i++)
   {
      MqlDateTime bdt;
      TimeToStruct(rates[i].time - srv_offset_sec, bdt);
      int bday = bdt.year * 10000 + bdt.mon * 100 + bdt.day;
      if(bday == target_day) day_start_idx = i;
      else if(day_start_idx >= 0) break;
   }
   if(day_start_idx < 0) { ArrayFree(rates); return false; }

   double tp0 = (rates[day_start_idx].high + rates[day_start_idx].low + rates[day_start_idx].close) / 3.0;
   double cum_v = 0.0, cum_dxv = 0.0, cum_dx2v = 0.0;
   bar_cnt = 0;
   for(int i = day_start_idx; i >= 0; i--)
   {
      double tp = (rates[i].high + rates[i].low + rates[i].close) / 3.0;
      double v  = MathMax((double)rates[i].tick_volume, 1.0);
      double dx = tp - tp0;
      cum_v += v; cum_dxv += dx * v; cum_dx2v += dx * dx * v; bar_cnt++;
   }
   ArrayFree(rates);
   if(cum_v <= 0.0) return false;
   double mean_dx = cum_dxv / cum_v;
   vwap = tp0 + mean_dx;
   vwap_std = MathSqrt(MathMax((cum_dx2v / cum_v) - mean_dx * mean_dx, 0.0));
   return true;
}

bool ComputeVwap5DCached(datetime now_utc, double &vwap_5d)
{
   // Anti-crash optimization: refresh 6,900-bar rolling VWAP every 15 minutes instead of every 1 minute
   if(g_cached_vwap5d > 0.0 && (now_utc - g_vwap5d_cache_ts) < 900)
   {
      vwap_5d = g_cached_vwap5d;
      return true;
   }
   MqlRates rates[];
   ArraySetAsSeries(rates, true);
   int copied = CopyRates(_Symbol, PERIOD_M1, 1, InpVwap5DBars, rates);
   if(copied < 1380) { ArrayFree(rates); return false; }

   double tp0 = (rates[copied - 1].high + rates[copied - 1].low + rates[copied - 1].close) / 3.0;
   double cum_v = 0.0, cum_dxv = 0.0;
   for(int i = 0; i < copied; i++)
   {
      double tp = (rates[i].high + rates[i].low + rates[i].close) / 3.0;
      double v  = MathMax((double)rates[i].tick_volume, 1.0);
      cum_v += v; cum_dxv += (tp - tp0) * v;
   }
   ArrayFree(rates);
   if(cum_v <= 0.0) return false;
   g_cached_vwap5d   = tp0 + (cum_dxv / cum_v);
   g_vwap5d_cache_ts = now_utc;
   vwap_5d           = g_cached_vwap5d;
   return true;
}

bool ComputeOfiZScore(double &ofi_z, double &recent_max_5, double &recent_min_5)
{
   int need = InpOfiZWindow + InpCofiBars + 10;
   MqlRates rates[];
   ArraySetAsSeries(rates, true);
   int copied = CopyRates(_Symbol, PERIOD_M1, 1, need, rates);
   if(copied < InpOfiZWindow + InpCofiBars + 5) { ArrayFree(rates); return false; }

   double ofi[];
   ArrayResize(ofi, copied);
   for(int i = 0; i < copied; i++)
   {
      double rng = MathMax(rates[i].high - rates[i].low, 1e-9);
      double clv = ((rates[i].close - rates[i].low) - (rates[i].high - rates[i].close)) / rng;
      ofi[i] = MathMax((double)rates[i].tick_volume, 1.0) * clv;
   }
   ArrayFree(rates);

   int n_cofi = copied - InpCofiBars;
   double cofi[];
   ArrayResize(cofi, n_cofi);
   for(int i = 0; i < n_cofi; i++)
   {
      double s = 0.0;
      for(int k = 0; k < InpCofiBars; k++) s += ofi[i + k];
      cofi[i] = s;
   }
   ArrayFree(ofi);

   recent_max_5 = -1e9;
   recent_min_5 = 1e9;
   for(int offset = 0; offset < 5; offset++)
   {
      double sum = 0.0;
      for(int j = 0; j < InpOfiZWindow; j++) sum += cofi[offset + j];
      double mean = sum / (double)InpOfiZWindow;
      double var_sum = 0.0;
      for(int j = 0; j < InpOfiZWindow; j++) { double d = cofi[offset + j] - mean; var_sum += d * d; }
      double sd = MathSqrt(var_sum / MathMax(InpOfiZWindow - 1, 1));
      double z = (cofi[offset] - mean) / MathMax(sd, 1e-9);
      if(offset == 0) ofi_z = z;
      if(z > recent_max_5) recent_max_5 = z;
      if(z < recent_min_5) recent_min_5 = z;
   }
   ArrayFree(cofi);
   return MathIsValidNumber(ofi_z);
}

//+------------------------------------------------------------------+
//| Position Helpers & Dynamic Lot Formula                           |
//+------------------------------------------------------------------+
bool HasOurPosition(ulong &ticket, int &dir, double &lots, double &open_px, double &sl, double &tp, double &profit)
{
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0) continue;
      if(PositionGetString(POSITION_SYMBOL) != _Symbol) continue;
      if((ulong)PositionGetInteger(POSITION_MAGIC) != InpMagicNumber) continue;
      ticket  = t;
      dir     = (PositionGetInteger(POSITION_TYPE) == POSITION_TYPE_BUY) ? 1 : -1;
      lots    = PositionGetDouble(POSITION_VOLUME);
      open_px = PositionGetDouble(POSITION_PRICE_OPEN);
      sl      = PositionGetDouble(POSITION_SL);
      tp      = PositionGetDouble(POSITION_TP);
      profit  = PositionGetDouble(POSITION_PROFIT) + PositionGetDouble(POSITION_SWAP);
      return true;
   }
   return false;
}

double ComputeDynamicLots(double sl_dist_usd, double risk_mult_bias, double risk_mult_liq)
{
   double equity   = AccountInfoDouble(ACCOUNT_EQUITY);
   double contract = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE);
   if(contract <= 0.0) contract = 100.0;
   double vol_step = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP);
   double vol_min  = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN);
   double vol_max  = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MAX);
   if(vol_step <= 0.0) vol_step = 0.01;
   double risk_usd = equity * InpBaseRiskPct * risk_mult_bias * risk_mult_liq;
   if(sl_dist_usd <= 0.0 || risk_usd <= 0.0) return 0.0;
   double lots = MathFloor((risk_usd / (sl_dist_usd * contract)) / vol_step + 1e-12) * vol_step;
   if(lots < vol_min) return 0.0;
   return NormalizeDouble(MathMin(lots, vol_max), 2);
}

void RollDayIfNeeded(datetime now_utc)
{
   MqlDateTime dt;
   TimeToStruct(now_utc, dt);
   int day_key = dt.year * 10000 + dt.mon * 100 + dt.day;
   if(day_key != g_current_utc_day)
   {
      g_current_utc_day  = day_key;
      g_day_start_equity = AccountInfoDouble(ACCOUNT_EQUITY);
      g_daily_trades     = 0;
      g_daily_locked     = false;
      g_orb_backfilled   = false;
   }
}

void CloseOurPosition(ulong ticket, string reason)
{
   g_pos_last_exit_rsn = reason;
   if(g_trade.PositionClose(ticket))
      PrintFormat("[MR-DGS] Closed position #%I64u (%s) | Reason=%s", ticket, _Symbol, reason);
}

string GetSessionLabel(bool lc, bool lt, bool nc, bool nt, bool mr, bool rob, bool rof)
{
   if(rof) return "ROLLOVER_FLAT";
   if(rob) return "ROLLOVER_NO_ENTRY";
   if(lc)  return "LONDON_ORB_COLLECT";
   if(lt)  return "LONDON_ORB";
   if(nc)  return "NY_ORB_COLLECT";
   if(nt)  return "NY_ORB";
   if(mr)  return "MR_WINDOW";
   return "OFF_SESSION";
}

void BackfillSessionOrbsIfNeeded(datetime now_utc)
{
   if(g_orb_backfilled) return;
   MqlRates rates[];
   ArraySetAsSeries(rates, true);
   int copied = CopyRates(_Symbol, PERIOD_M1, 1, 960, rates);
   if(copied < 30) { ArrayFree(rates); return; }

   int srv_offset = GetServerMinusGmtSeconds();
   MqlDateTime dt_now;
   TimeToStruct(now_utc, dt_now);
   int today_key = dt_now.year * 10000 + dt_now.mon * 100 + dt_now.day;
   double l_hi = -1.0, l_lo = 1e9; int l_cnt = 0;
   double n_hi = -1.0, n_lo = 1e9; int n_cnt = 0;

   for(int i = 0; i < copied; i++)
   {
      datetime bar_utc = rates[i].time - srv_offset;
      MqlDateTime bdt;
      TimeToStruct(bar_utc, bdt);
      if((bdt.year * 10000 + bdt.mon * 100 + bdt.day) != today_key) continue;
      int u = bdt.hour * 60 + bdt.min;
      int lt = (u + (IsUKDST(bar_utc) ? 60 : 0)) % 1440;
      int nt = (u + (IsUSDST(bar_utc) ? -240 : -300) + 1440) % 1440;
      if(lt >= 480 && lt < 495) { l_hi = MathMax(l_hi, rates[i].high); l_lo = MathMin(l_lo, rates[i].low); l_cnt++; }
      if(nt >= 500 && nt < 515) { n_hi = MathMax(n_hi, rates[i].high); n_lo = MathMin(n_lo, rates[i].low); n_cnt++; }
   }
   ArrayFree(rates);

   if(l_cnt >= 5 && g_ldn_or_cnt < l_cnt)
   {
      g_ldn_orb_day = today_key; g_ldn_or_hi = l_hi; g_ldn_or_lo = l_lo; g_ldn_or_cnt = l_cnt;
      PrintFormat("[MR-DGS] Backfilled LONDON ORB (causal): [%.2f, %.2f] (%d bars, width=$%.2f)", l_lo, l_hi, l_cnt, l_hi - l_lo);
   }
   if(n_cnt >= 5 && g_ny_or_cnt < n_cnt)
   {
      g_ny_orb_day = today_key; g_ny_or_hi = n_hi; g_ny_or_lo = n_lo; g_ny_or_cnt = n_cnt;
      PrintFormat("[MR-DGS] Backfilled NY_COMEX ORB (causal): [%.2f, %.2f] (%d bars, width=$%.2f)", n_lo, n_hi, n_cnt, n_hi - n_lo);
   }
   g_orb_backfilled = true;
}

void DumpTodayDealsSnapshot()
{
   if(!HistorySelect(TimeGMT() - 86400, TimeGMT() + 86400)) return;
   int total = HistoryDealsTotal();
   int fh = FileOpen("mrdgs_history_check.txt", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, StringFormat("ACCOUNT=%I64d|SERVER=%s|EQUITY=%.2f|DEALS=%d|ALGO_TERM=%s|ALGO_EA=%s|GMT=%s\n",
      AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoString(ACCOUNT_SERVER), AccountInfoDouble(ACCOUNT_EQUITY),
      total, TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "ON" : "OFF",
      MQLInfoInteger(MQL_TRADE_ALLOWED) ? "ON" : "OFF", TimeToString(TimeGMT(), TIME_DATE | TIME_SECONDS)));
   for(int i = 0; i < total; i++)
   {
      ulong d = HistoryDealGetTicket(i);
      if(d == 0) continue;
      long dtype  = HistoryDealGetInteger(d, DEAL_TYPE);
      long dentry = HistoryDealGetInteger(d, DEAL_ENTRY);
      string ts = (dtype == DEAL_TYPE_BUY ? "BUY" : (dtype == DEAL_TYPE_SELL ? "SELL" : (dtype == DEAL_TYPE_BALANCE ? "BALANCE" : "OTHER")));
      string es = (dentry == DEAL_ENTRY_IN ? "IN" : (dentry == DEAL_ENTRY_OUT ? "OUT" : "NA"));
      FileWriteString(fh, StringFormat("DEAL=#%I64u|TIME=%s|TYPE=%s|ENTRY=%s|SYM=%s|VOL=%.2f|PX=%.2f|PNL=%.2f|MAGIC=%I64d|CMT=%s\n",
         d, TimeToString((datetime)HistoryDealGetInteger(d, DEAL_TIME), TIME_DATE | TIME_SECONDS), ts, es,
         HistoryDealGetString(d, DEAL_SYMBOL), HistoryDealGetDouble(d, DEAL_VOLUME), HistoryDealGetDouble(d, DEAL_PRICE),
         HistoryDealGetDouble(d, DEAL_PROFIT), HistoryDealGetInteger(d, DEAL_MAGIC), HistoryDealGetString(d, DEAL_COMMENT)));
   }
   FileClose(fh);
}

void RecordEntryContext(
   ulong ticket, string engine, int direction, double lots, double fill_px, double ref_px,
   double sl_px, double tp_px, double sl_dist, double ptp_px, double sp_in_bps,
   int h4_bias, double vwap_dist_atr, double ofi_z, double atr1m, double vol_ratio,
   string sess_label, datetime now_utc)
{
   g_pos_ticket        = ticket;
   g_pos_engine        = engine;
   g_pos_direction     = direction;
   g_pos_init_lots     = lots;
   g_pos_entry_price   = fill_px;
   g_pos_init_sl       = sl_px;
   g_pos_init_tp       = tp_px;
   g_pos_partial_done  = false;
   g_pos_init_sl_dist  = sl_dist;
   g_pos_partial_tp    = ptp_px;
   g_pos_best_fav      = fill_px;
   g_pos_risk_usd      = sl_dist * lots * MathMax(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 100.0);
   g_pos_open_utc      = now_utc;
   g_pos_spread_in_bps = sp_in_bps;
   g_pos_slippage_usd  = direction * (fill_px - ref_px);
   g_pos_h4_bias       = h4_bias;
   g_pos_vwap_dist_atr = vwap_dist_atr;
   g_pos_ofi_z         = ofi_z;
   g_pos_atr1m         = atr1m;
   g_pos_vol_ratio     = vol_ratio;
   g_pos_session       = sess_label;
   g_pos_mfe_r         = 0.0;
   g_pos_mae_r         = 0.0;
   g_pos_partial_pnl   = 0.0;
   g_pos_last_exit_rsn = "SERVER_SL_OR_TP";
   SaveActivePosContext();
}

//+------------------------------------------------------------------+
//| Expert Initialization & Deinitialization                         |
//+------------------------------------------------------------------+
int OnInit()
{
   long trade_mode = AccountInfoInteger(ACCOUNT_TRADE_MODE);
   if(InpDemoOnlySafety && trade_mode == ACCOUNT_TRADE_MODE_REAL)
   {
      Print("[MR-DGS] SAFETY BLOCK: InpDemoOnlySafety=true refuses execution on REAL account!");
      return INIT_FAILED;
   }

   g_trade.SetExpertMagicNumber(InpMagicNumber);
   g_trade.SetDeviationInPoints(25);
   g_trade.SetTypeFillingBySymbol(_Symbol);

   g_h4_ema_handle  = iMA(_Symbol, PERIOD_H4, InpH4EmaPeriod, 0, MODE_EMA, PRICE_CLOSE);
   g_m1_atr_handle  = iATR(_Symbol, PERIOD_M1, InpAtr1mPeriod);
   g_m15_atr_handle = iATR(_Symbol, PERIOD_M15, InpAtr15mPeriod);
   if(g_h4_ema_handle == INVALID_HANDLE || g_m1_atr_handle == INVALID_HANDLE || g_m15_atr_handle == INVALID_HANDLE)
   {
      PrintFormat("[MR-DGS] Failed to create indicator handles for %s (err=%d).", _Symbol, GetLastError());
      return INIT_FAILED;
   }

   // Anti-crash: keep chart objects capped
   if(ObjectsTotal(0) > MAX_CHART_OBJECTS) ObjectsDeleteAll(0, "MRDGS_");

   LoadNewsBlackoutFile();
   LoadMlPolicyIfNeeded(GetNowUTC(), true);
   LoadActivePosContext();
   EnsureJournalHeader();

   datetime srv_now = TimeCurrent();
   datetime gmt_now = GetNowUTC();
   RollDayIfNeeded(gmt_now);

   string mode_str = (trade_mode == ACCOUNT_TRADE_MODE_DEMO) ? "DEMO" :
                     (trade_mode == ACCOUNT_TRADE_MODE_CONTEST ? "CONTEST" : "REAL");

   PrintFormat("[MR-DGS v2.00] Init OK | Symbol=%s | AccountMode=%s | Login=%I64d | Equity=%.2f | AlgoTerm=%s | AlgoEA=%s | Server=%s | ServerTime=%s | GMTTime=%s | Offset=%+.2fh | MaxSpread=%.2f bps | ML=%s",
               _Symbol, mode_str, AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoDouble(ACCOUNT_EQUITY),
               TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "ON" : "OFF",
               MQLInfoInteger(MQL_TRADE_ALLOWED) ? "ON" : "OFF",
               AccountInfoString(ACCOUNT_SERVER),
               TimeToString(srv_now, TIME_DATE | TIME_SECONDS), TimeToString(gmt_now, TIME_DATE | TIME_SECONDS),
               (double)GetServerMinusGmtSeconds() / 3600.0, InpMaxSpreadBps,
               g_ml_enabled ? "ACTIVE" : "SHADOW");
   DumpTodayDealsSnapshot();
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   if(g_h4_ema_handle  != INVALID_HANDLE) { IndicatorRelease(g_h4_ema_handle);  g_h4_ema_handle  = INVALID_HANDLE; }
   if(g_m1_atr_handle  != INVALID_HANDLE) { IndicatorRelease(g_m1_atr_handle);  g_m1_atr_handle  = INVALID_HANDLE; }
   if(g_m15_atr_handle != INVALID_HANDLE) { IndicatorRelease(g_m15_atr_handle); g_m15_atr_handle = INVALID_HANDLE; }
   PrintFormat("[MR-DGS v2.00] Deinitialized cleanly on %s (reason=%d).", _Symbol, reason);
}

//+------------------------------------------------------------------+
//| Module 2: OnTradeTransaction -> 26-Col trade_journal.csv         |
//+------------------------------------------------------------------+
void OnTradeTransaction(const MqlTradeTransaction &trans, const MqlTradeRequest &request, const MqlTradeResult &result)
{
   if(trans.type != TRADE_TRANSACTION_DEAL_ADD) return;
   if(!HistoryDealSelect(trans.deal)) return;
   if(HistoryDealGetString(trans.deal, DEAL_SYMBOL) != _Symbol) return;
   if((ulong)HistoryDealGetInteger(trans.deal, DEAL_MAGIC) != InpMagicNumber) return;

   long entry_type = HistoryDealGetInteger(trans.deal, DEAL_ENTRY);
   if(entry_type != DEAL_ENTRY_OUT && entry_type != DEAL_ENTRY_OUT_BY) return;

   double leg_pnl = HistoryDealGetDouble(trans.deal, DEAL_PROFIT)
                  + HistoryDealGetDouble(trans.deal, DEAL_COMMISSION)
                  + HistoryDealGetDouble(trans.deal, DEAL_SWAP);
   double exit_px = HistoryDealGetDouble(trans.deal, DEAL_PRICE);

   ulong t; int d; double l, op, sl, tp, pf;
   if(HasOurPosition(t, d, l, op, sl, tp, pf))
   {
      // Intermediate partial TP leg — accumulate realized PnL
      g_pos_partial_pnl += leg_pnl;
      SaveActivePosContext();
      return;
   }

   double total_pnl = g_pos_partial_pnl + leg_pnl;
   double sp_exit_bps = GetCurrentSpreadBps();
   AppendTradeJournalRow(trans.deal, GetNowUTC(), exit_px, total_pnl, sp_exit_bps, g_pos_last_exit_rsn);
   DumpTodayDealsSnapshot();

   PrintFormat("[MR-DGS JOURNAL] Trade closed #%I64u | %s | PnL=$%.2f | MFE=%.2fR | MAE=%.2fR | Reason=%s",
               trans.deal, g_pos_engine, total_pnl, g_pos_mfe_r, g_pos_mae_r, g_pos_last_exit_rsn);

   if(total_pnl < 0.0)
   {
      g_consec_losses++;
      if(g_consec_losses >= InpMaxConsecLosses)
      {
         g_cooldown_until = GetNowUTC() + InpLossCooldownMin * 60;
         g_consec_losses  = 0;
         PrintFormat("[MR-DGS] KILL-SWITCH: %d consecutive losses -> %dm cooldown active.", InpMaxConsecLosses, InpLossCooldownMin);
      }
   }
   else if(total_pnl > 0.0)
   {
      g_consec_losses = 0;
   }

   ClearActivePosContext();
}

//+------------------------------------------------------------------+
//| Main Tick Handler (Fast Kill-Switches + MFE/MAE + M1 Bar Close)  |
//+------------------------------------------------------------------+
void OnTick()
{
   datetime now_utc = GetNowUTC();
   RollDayIfNeeded(now_utc);

   MqlDateTime dt_utc;
   TimeToStruct(now_utc, dt_utc);
   int utc_tod = dt_utc.hour * 60 + dt_utc.min;

   ulong pos_ticket = 0; int pos_dir = 0;
   double pos_lots = 0.0, pos_open = 0.0, pos_sl = 0.0, pos_tp = 0.0, pos_profit = 0.0;
   bool has_pos = HasOurPosition(pos_ticket, pos_dir, pos_lots, pos_open, pos_sl, pos_tp, pos_profit);

   // Lightweight MFE / MAE tracking while in trade (zero allocations!)
   if(has_pos && g_pos_risk_usd > 1e-6)
   {
      double cur_r = (g_pos_partial_pnl + pos_profit) / g_pos_risk_usd;
      if(cur_r > g_pos_mfe_r) g_pos_mfe_r = cur_r;
      if(cur_r < g_pos_mae_r) g_pos_mae_r = cur_r;
   }

   // 1. Account-level Daily 1.5% Drawdown Hard Lock
   double cur_eq = AccountInfoDouble(ACCOUNT_EQUITY);
   if(g_day_start_equity > 0.0 && (cur_eq - g_day_start_equity) <= -InpDailyMaxDDPct * g_day_start_equity)
   {
      if(!g_daily_locked)
      {
         g_daily_locked = true;
         Print("[MR-DGS] KILL-SWITCH: Daily 1.5% max drawdown hit -> locked until 00:00 UTC.");
      }
      if(has_pos) { CloseOurPosition(pos_ticket, "DAILY_DD_KILLSWITCH"); return; }
   }

   // 2. Macro News Blackout & 21:45 UTC Rollover Mandatory Flat
   bool in_news          = IsInNewsBlackout(now_utc);
   bool in_rollover_flat = (utc_tod >= InpRolloverFlatMin && utc_tod < InpRolloverEndMin);
   bool in_rollover_blk  = (utc_tod >= InpRolloverNoEntryMin && utc_tod < InpRolloverEndMin);

   if(has_pos && in_news)          { CloseOurPosition(pos_ticket, "NEWS_BLACKOUT_FLAT"); return; }
   if(has_pos && in_rollover_flat) { CloseOurPosition(pos_ticket, "ROLLOVER_2145_FLAT"); return; }

   // 3. Process strictly once per completed M1 bar
   datetime bar0_time = iTime(_Symbol, PERIOD_M1, 0);
   if(bar0_time == 0 || bar0_time == g_last_m1_bar_time) return;
   g_last_m1_bar_time = bar0_time;

   LoadMlPolicyIfNeeded(now_utc, false);
   if(ObjectsTotal(0) > MAX_CHART_OBJECTS) ObjectsDeleteAll(0, "MRDGS_");
   if(has_pos) SaveActivePosContext();

   double cur_sp_usd = GetCurrentSpreadUsd();
   double cur_sp_bps = GetCurrentSpreadBps();
   RecordSpreadSample(cur_sp_bps);
   double sp_cap_bps = GetEffectiveSpreadCapBps();
   bool   sp_ok      = (cur_sp_bps <= sp_cap_bps + 1e-9);

   int ldn_tod = (utc_tod + (IsUKDST(now_utc) ? 60 : 0)) % 1440;
   int ny_tod  = (utc_tod + (IsUSDST(now_utc) ? -240 : -300) + 1440) % 1440;
   bool is_ldn_collect = (ldn_tod >= 480 && ldn_tod < 495);
   bool is_ldn_trade   = (ldn_tod >= 495 && ldn_tod < 615);
   bool is_ny_collect  = (ny_tod  >= 500 && ny_tod  < 515);
   bool is_ny_trade    = (ny_tod  >= 515 && ny_tod  < 660);
   bool is_any_orb     = is_ldn_collect || is_ldn_trade || is_ny_collect || is_ny_trade;
   bool is_mr_window   = (((utc_tod >= 645 && utc_tod < 765) || (utc_tod >= 930 && utc_tod < 1170)) && !is_any_orb);
   string sess_label   = GetSessionLabel(is_ldn_collect, is_ldn_trade, is_ny_collect, is_ny_trade, is_mr_window, in_rollover_blk, in_rollover_flat);

   MqlRates bar1[];
   if(CopyRates(_Symbol, PERIOD_M1, 1, 1, bar1) != 1) { ArrayFree(bar1); return; }
   double c1 = bar1[0].close, h1 = bar1[0].high, l1 = bar1[0].low;
   ArrayFree(bar1);

   double h4_ema = 0.0, atr1m = 0.0, atr15m = 0.0, vol_ratio = 0.0;
   double vwap_day = 0.0, vwap_std = 0.0, vwap_5d = 0.0, ofi_z = 0.0, ofi_max5 = 0.0, ofi_min5 = 0.0;
   int vwap_cnt = 0;

   bool ind_ok = GetCompletedH4Ema50(h4_ema)
              && GetCompletedAtr1m(atr1m)
              && GetCompletedAtr15mAndVolRatio(atr15m, vol_ratio)
              && ComputeIntradayVwap(now_utc, vwap_day, vwap_std, vwap_cnt)
              && ComputeVwap5DCached(now_utc, vwap_5d)
              && ComputeOfiZScore(ofi_z, ofi_max5, ofi_min5);

   string risk_status = "OK";
   if(has_pos)                                        risk_status = "IN_POSITION(" + g_pos_engine + ")";
   else if(g_daily_locked)                            risk_status = "BLOCKED_BY_DAILY_DD_LOCK";
   else if(now_utc < g_cooldown_until)                risk_status = "BLOCKED_BY_COOLDOWN";
   else if(g_daily_trades >= InpMaxTradesPerDay)      risk_status = "BLOCKED_BY_MAX_TRADES_DAY";
   else if(in_news)                                   risk_status = "BLOCKED_BY_NEWS_BLACKOUT";
   else if(in_rollover_blk)                           risk_status = "BLOCKED_BY_ROLLOVER";
   else if(!sp_ok)                                    risk_status = "BLOCKED_BY_SPREAD";
   else if(!ind_ok)                                   risk_status = "WARMING_UP_INDICATORS";
   else if(vol_ratio < InpVolRatioMin || vol_ratio > InpVolRatioMax) risk_status = "BLOCKED_BY_VOL_RATIO";

   int trend_bias = 0;
   if(ind_ok)
   {
      if(c1 < h4_ema && c1 < vwap_5d) trend_bias = -1;
      else if(c1 > h4_ema && c1 > vwap_5d) trend_bias = 1;
   }

   bool hb_algo = (TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) != 0) && (MQLInfoInteger(MQL_TRADE_ALLOWED) != 0);
   DumpTodayDealsSnapshot();
   int _hbf = FileOpen("mrdgs_live_heartbeat.txt", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(_hbf != INVALID_HANDLE)
   {
      FileWriteString(_hbf, StringFormat("SYMBOL=%s|SPREAD=$%.2f (%.2f bps)|SESSION=%s|RISK=%s|ALGO=%s|EQ=%.2f|GMT=%s|BIAS=%d|VOLRATIO=%.2f|OFI_Z=%.2f|TRADES=%d/%d|ML=%s\n",
         _Symbol, cur_sp_usd, cur_sp_bps, sess_label, risk_status, hb_algo ? "ON" : "OFF",
         cur_eq, TimeToString(now_utc, TIME_DATE | TIME_SECONDS), trend_bias, vol_ratio, ofi_z,
         g_daily_trades, InpMaxTradesPerDay, g_ml_enabled ? "ACTIVE" : "SHADOW"));
      FileClose(_hbf);
   }

   PrintFormat("[MR-DGS] Heartbeat | Symbol=%s | Spread=$%.2f (%.2f bps, cap=%.2f) | Session=%s | RiskStatus=%s | Algo=%s | Eq=%.2f | GMT=%s | Bias=%d | VolRatio=%.2f | OFI_Z=%.2f | Trades=%d/%d | ML=%s",
               _Symbol, cur_sp_usd, cur_sp_bps, sp_cap_bps, sess_label, risk_status, hb_algo ? "ON" : "OFF",
               cur_eq, TimeToString(now_utc, TIME_MINUTES), trend_bias, vol_ratio, ofi_z, g_daily_trades, InpMaxTradesPerDay,
               g_ml_enabled ? "ACTIVE" : "SHADOW");

   // Manage open position
   if(has_pos && ind_ok)
   {
      double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
      double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
      double mark = (pos_dir == 1) ? bid : ask;
      double held_min = (double)(now_utc - g_pos_open_utc) / 60.0;
      double stops_min = (double)SymbolInfoInteger(_Symbol, SYMBOL_TRADE_STOPS_LEVEL) * SymbolInfoDouble(_Symbol, SYMBOL_POINT);

      if(g_pos_engine == "EngineA")
      {
         if(!g_pos_partial_done && g_pos_partial_tp > 0.0)
         {
            bool hit_ptp = (pos_dir == 1 && mark >= g_pos_partial_tp) || (pos_dir == -1 && mark <= g_pos_partial_tp);
            if(hit_ptp)
            {
               double step = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP), 0.01);
               double p_lots = MathFloor((pos_lots * InpPartialCloseFrac) / step + 1e-12) * step;
               double rem = NormalizeDouble(pos_lots - p_lots, 2);
               if(p_lots >= SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN) && rem >= SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN))
               {
                  if(g_trade.PositionClosePartial(pos_ticket, p_lots))
                  {
                     g_pos_partial_done = true;
                     double be_sl = NormalizeDouble(pos_open * (1.0 + pos_dir * (InpBreakevenBps / 10000.0)), _Digits);
                     double new_sl = (pos_dir == 1) ? MathMax(pos_sl, be_sl) : MathMin(pos_sl, be_sl);
                     bool ok_sl = (pos_dir == 1) ? (bid - new_sl > stops_min) : (new_sl - ask > stops_min);
                     if(ok_sl) { g_trade.PositionModify(pos_ticket, new_sl, pos_tp); pos_sl = new_sl; }
                     SaveActivePosContext();
                  }
               }
            }
         }
         if(held_min >= InpEngineATimeStopMin && !g_pos_partial_done && g_pos_risk_usd > 0.0 && (pos_profit / g_pos_risk_usd) < InpEngineATimeStopMinR)
         {
            CloseOurPosition(pos_ticket, "TIME_STOP_A");
            return;
         }
         if(pos_dir == 1)
         {
            g_pos_best_fav = MathMax(g_pos_best_fav, h1);
            if(g_pos_partial_done)
            {
               double cand = NormalizeDouble(g_pos_best_fav - InpChandelierAtrMult * atr1m, _Digits);
               if(cand > pos_sl + 0.05 && (bid - cand) > stops_min) { g_trade.PositionModify(pos_ticket, cand, pos_tp); g_pos_last_exit_rsn = "TRAILING_SL"; }
            }
         }
         else
         {
            g_pos_best_fav = MathMin(g_pos_best_fav, l1);
            if(g_pos_partial_done)
            {
               double cand = NormalizeDouble(g_pos_best_fav + InpChandelierAtrMult * atr1m, _Digits);
               if(cand < pos_sl - 0.05 && (cand - ask) > stops_min) { g_trade.PositionModify(pos_ticket, cand, pos_tp); g_pos_last_exit_rsn = "TRAILING_SL"; }
            }
         }
      }
      else if(g_pos_engine == "EngineB" && held_min >= InpEngineBTimeStopMin && pos_tp > 0.0)
      {
         double prog = (pos_dir * (mark - pos_open)) / MathMax(MathAbs(pos_tp - pos_open), 1e-9);
         if(prog < InpEngineBMinProg) { CloseOurPosition(pos_ticket, "TIME_STOP_B"); return; }
      }
      return;
   }

   if(!ind_ok) return;

   BackfillSessionOrbsIfNeeded(now_utc);
   if(is_ldn_collect)
   {
      if(g_ldn_orb_day != g_current_utc_day) { g_ldn_orb_day = g_current_utc_day; g_ldn_or_hi = h1; g_ldn_or_lo = l1; g_ldn_or_cnt = 1; g_ldn_traded_today = false; }
      else { g_ldn_or_hi = MathMax(g_ldn_or_hi, h1); g_ldn_or_lo = MathMin(g_ldn_or_lo, l1); g_ldn_or_cnt++; }
   }
   if(is_ny_collect)
   {
      if(g_ny_orb_day != g_current_utc_day) { g_ny_orb_day = g_current_utc_day; g_ny_or_hi = h1; g_ny_or_lo = l1; g_ny_or_cnt = 1; g_ny_traded_today = false; }
      else { g_ny_or_hi = MathMax(g_ny_or_hi, h1); g_ny_or_lo = MathMin(g_ny_or_lo, l1); g_ny_or_cnt++; }
   }

   double vwap_u22 = vwap_day + InpVwapSweepSigma * vwap_std;
   double vwap_l22 = vwap_day - InpVwapSweepSigma * vwap_std;
   double vwap_u20 = vwap_day + InpVwapReclaimSigma * vwap_std;
   double vwap_l20 = vwap_day - InpVwapReclaimSigma * vwap_std;

   double prev_h120 = 0.0, prev_l120 = 1e9;
   MqlRates hl_bars[];
   if(CopyRates(_Symbol, PERIOD_M1, 2, InpHL120Lookback, hl_bars) == InpHL120Lookback)
   {
      for(int k = 0; k < InpHL120Lookback; k++)
      {
         if(hl_bars[k].high > prev_h120) prev_h120 = hl_bars[k].high;
         if(hl_bars[k].low  < prev_l120) prev_l120 = hl_bars[k].low;
      }
   }
   ArrayFree(hl_bars);

   if(!is_mr_window) { g_hi_sweep_active = false; g_lo_sweep_active = false; }
   else if(vwap_cnt >= 30 && vwap_std > 0.0)
   {
      if(g_hi_sweep_active) { g_hi_sweep_age++; if(g_hi_sweep_age > InpReclaimMaxBars) g_hi_sweep_active = false; }
      if(g_lo_sweep_active) { g_lo_sweep_age++; if(g_lo_sweep_age > InpReclaimMaxBars) g_lo_sweep_active = false; }

      bool sw_u22 = (h1 > vwap_u22), sw_h120 = (prev_h120 > 0.0 && h1 > prev_h120);
      if(sw_u22 || sw_h120)
      {
         if(!g_hi_sweep_active) { g_hi_sweep_active = true; g_hi_sweep_age = 0; g_hi_sweep_ext = h1; g_hi_swept_vwap = sw_u22; g_hi_swept_h120 = sw_h120; g_hi_ref_h120 = prev_h120; g_hi_peak_ofi = ofi_max5; }
         else { g_hi_sweep_ext = MathMax(g_hi_sweep_ext, h1); g_hi_swept_vwap = g_hi_swept_vwap || sw_u22; g_hi_peak_ofi = MathMax(g_hi_peak_ofi, ofi_z); }
      }
      bool sw_l22 = (l1 < vwap_l22), sw_l120 = (prev_l120 < 1e8 && l1 < prev_l120);
      if(sw_l22 || sw_l120)
      {
         if(!g_lo_sweep_active) { g_lo_sweep_active = true; g_lo_sweep_age = 0; g_lo_sweep_ext = l1; g_lo_swept_vwap = sw_l22; g_lo_swept_l120 = sw_l120; g_lo_ref_l120 = prev_l120; g_lo_peak_ofi = ofi_min5; }
         else { g_lo_sweep_ext = MathMin(g_lo_sweep_ext, l1); g_lo_swept_vwap = g_lo_swept_vwap || sw_l22; g_lo_peak_ofi = MathMin(g_lo_peak_ofi, ofi_z); }
      }
   }

   if(risk_status != "OK") return;

   double m_liq = IsHolidayWindow(now_utc) ? 0.5 : 1.0;
   double vwap_dist_atr = (atr1m > 1e-6) ? ((c1 - vwap_day) / atr1m) : 0.0;

   // Engine A (Session ORB-Momentum)
   if(InpEnableEngineA && (is_ldn_trade || is_ny_trade))
   {
      bool use_ldn = is_ldn_trade && (g_ldn_orb_day == g_current_utc_day) && (g_ldn_or_cnt >= 5) && (!g_ldn_traded_today);
      bool use_ny  = is_ny_trade  && (g_ny_orb_day  == g_current_utc_day) && (g_ny_or_cnt  >= 5) && (!g_ny_traded_today);
      if(use_ldn || use_ny)
      {
         double or_hi = use_ldn ? g_ldn_or_hi : g_ny_or_hi;
         double or_lo = use_ldn ? g_ldn_or_lo : g_ny_or_lo;
         double or_w  = or_hi - or_lo;
         if(or_w >= InpOrWidthMinAtr15m * atr15m && or_w <= InpOrWidthMaxAtr15m * atr15m)
         {
            double buf = InpOrbBufferAtr1m * atr1m;
            int dir = 0;
            if(trend_bias <= 0 && c1 < (or_lo - buf) && c1 < vwap_day && ofi_z <= -InpEngineAOfiZ) dir = -1;
            else if(trend_bias >= 0 && c1 > (or_hi + buf) && c1 > vwap_day && ofi_z >= InpEngineAOfiZ) dir = 1;

            if(dir != 0 && CheckMlGate(true, dir, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, vol_ratio, sess_label))
            {
               double sl_dist = MathMax(c1 * (InpEngineASlMinBps / 10000.0), MathMin(c1 * (InpEngineASlMaxBps / 10000.0), InpEngineASlAtrMult * atr1m));
               double lots = ComputeDynamicLots(sl_dist, 1.0, m_liq);
               if(lots > 0.0)
               {
                  double px = (dir == 1) ? SymbolInfoDouble(_Symbol, SYMBOL_ASK) : SymbolInfoDouble(_Symbol, SYMBOL_BID);
                  double sl = NormalizeDouble(px - dir * sl_dist, _Digits);
                  bool ok = (dir == 1) ? g_trade.Buy(lots, _Symbol, px, sl, 0.0, "MRDGS_EngineA")
                                       : g_trade.Sell(lots, _Symbol, px, sl, 0.0, "MRDGS_EngineA");
                  if(ok)
                  {
                     g_daily_trades++;
                     if(use_ldn) g_ldn_traded_today = true; else g_ny_traded_today = true;
                     double ptp = NormalizeDouble(px + dir * InpPartialTpR * sl_dist, _Digits);
                     RecordEntryContext(g_trade.ResultOrder(), "EngineA", dir, lots, g_trade.ResultPrice(), px, sl, 0.0,
                                        sl_dist, ptp, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, atr1m, vol_ratio, sess_label, now_utc);
                     PrintFormat("[MR-DGS] ENTRY EngineA | %s Dir=%+d Lots=%.2f Fill=%.2f SL=%.2f PTP=%.2f",
                                 _Symbol, dir, lots, g_trade.ResultPrice(), sl, ptp);
                     return;
                  }
               }
            }
         }
      }
   }

   // Engine B (Liquidity Sweep Reversion)
   if(InpEnableEngineB && is_mr_window && vwap_cnt >= 30 && vwap_std > 0.0)
   {
      double half_sp  = 0.5 * cur_sp_usd;
      double contract = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 100.0);
      double comm_oz  = InpCommissionPerLotRT / contract;
      double sl_min   = c1 * (InpEngineBSlMinBps / 10000.0);
      double sl_max   = c1 * (InpEngineBSlMaxBps / 10000.0);

      if(g_hi_sweep_active)
      {
         bool rec_h = g_hi_swept_h120 && (c1 < g_hi_ref_h120);
         bool rec_v = g_hi_swept_vwap && (c1 < vwap_u20);
         if((rec_h || rec_v) && c1 > vwap_day && ofi_z <= -InpEngineBOfiZ && ofi_z < g_hi_peak_ofi)
         {
            double sl_dist = (g_hi_sweep_ext + InpEngineBSlBufAtr1m * atr1m) - c1;
            if(sl_dist <= sl_max)
            {
               sl_dist = MathMax(sl_dist, sl_min);
               double sl_px = NormalizeDouble(c1 + sl_dist, _Digits);
               double entry_bid = c1 - half_sp;
               double net_rew = (entry_bid - (vwap_day + half_sp)) - comm_oz;
               double net_rsk = ((sl_px + half_sp) - entry_bid) + comm_oz;
               if(net_rew > 0.0 && net_rsk > 0.0 && (net_rew / net_rsk) >= InpEngineBMinNetRR &&
                  CheckMlGate(false, -1, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, vol_ratio, sess_label))
               {
                  double lots = ComputeDynamicLots(sl_dist, (trend_bias == 1) ? InpCounterRiskMult : 1.0, m_liq);
                  if(lots > 0.0)
                  {
                     double px = SymbolInfoDouble(_Symbol, SYMBOL_BID);
                     double tp = NormalizeDouble(vwap_day, _Digits);
                     if(g_trade.Sell(lots, _Symbol, px, sl_px, tp, "MRDGS_EngineB"))
                     {
                        g_daily_trades++; g_hi_sweep_active = false;
                        RecordEntryContext(g_trade.ResultOrder(), "EngineB", -1, lots, g_trade.ResultPrice(), px, sl_px, tp,
                                           sl_dist, 0.0, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, atr1m, vol_ratio, sess_label, now_utc);
                        PrintFormat("[MR-DGS] ENTRY EngineB SHORT | Lots=%.2f Fill=%.2f SL=%.2f TP=%.2f NetRR=%.2f", lots, g_trade.ResultPrice(), sl_px, tp, net_rew / net_rsk);
                        return;
                     }
                  }
               }
            }
         }
      }

      if(g_lo_sweep_active)
      {
         bool rec_l = g_lo_swept_l120 && (c1 > g_lo_ref_l120);
         bool rec_v = g_lo_swept_vwap && (c1 > vwap_l20);
         if((rec_l || rec_v) && c1 < vwap_day && ofi_z >= InpEngineBOfiZ && ofi_z > g_lo_peak_ofi)
         {
            double sl_dist = c1 - (g_lo_sweep_ext - InpEngineBSlBufAtr1m * atr1m);
            if(sl_dist <= sl_max)
            {
               sl_dist = MathMax(sl_dist, sl_min);
               double sl_px = NormalizeDouble(c1 - sl_dist, _Digits);
               double entry_ask = c1 + half_sp;
               double net_rew = ((vwap_day - half_sp) - entry_ask) - comm_oz;
               double net_rsk = (entry_ask - (sl_px - half_sp)) + comm_oz;
               if(net_rew > 0.0 && net_rsk > 0.0 && (net_rew / net_rsk) >= InpEngineBMinNetRR &&
                  CheckMlGate(false, 1, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, vol_ratio, sess_label))
               {
                  double lots = ComputeDynamicLots(sl_dist, (trend_bias == -1) ? InpCounterRiskMult : 1.0, m_liq);
                  if(lots > 0.0)
                  {
                     double px = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
                     double tp = NormalizeDouble(vwap_day, _Digits);
                     if(g_trade.Buy(lots, _Symbol, px, sl_px, tp, "MRDGS_EngineB"))
                     {
                        g_daily_trades++; g_lo_sweep_active = false;
                        RecordEntryContext(g_trade.ResultOrder(), "EngineB", 1, lots, g_trade.ResultPrice(), px, sl_px, tp,
                                           sl_dist, 0.0, cur_sp_bps, trend_bias, vwap_dist_atr, ofi_z, atr1m, vol_ratio, sess_label, now_utc);
                        PrintFormat("[MR-DGS] ENTRY EngineB LONG | Lots=%.2f Fill=%.2f SL=%.2f TP=%.2f NetRR=%.2f", lots, g_trade.ResultPrice(), sl_px, tp, net_rew / net_rsk);
                        return;
                     }
                  }
               }
            }
         }
      }
   }
}
//+------------------------------------------------------------------+
