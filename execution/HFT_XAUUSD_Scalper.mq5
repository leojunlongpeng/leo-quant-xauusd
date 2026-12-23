//+------------------------------------------------------------------+
//|                                          HFT_XAUUSD_Scalper.mq5  |
//|     XAUUSD Tick-Driven HFT Scalper v2.00                         |
//|     O(1) 600-Tick Ring Buffer | H1/H2/H3 Microstructure Engines  |
//|     Cost-Covered SL/TP | Lightning BE/Trail | Scratch Time-Exit  |
//|     100% Compatible w/ Watchdog, Postmortem, ML Policy, Monitor  |
//+------------------------------------------------------------------+
#property copyright "xauusd leo — HFT XAUUSD Scalper v2.00"
#property version   "2.00"
#property description "Tick-Driven HFT Scalper v2.00: Pure OnTick O(1) Ring Buffer, H1/H2/H3 Engines, Anti-Spam, 29-Col Journal & Signal Funnel"

#include <Trade\Trade.mqh>

//--- HFT Speed Preset Enum
enum ENUM_HFT_MODE
{
   MODE_CONSERVATIVE = 0, // Conservative HFT (~15-35 trades/day, high SNR)
   MODE_STANDARD     = 1, // Standard HFT (~40-80 trades/day, recommended)
   MODE_TURBO_DEMO   = 2  // Turbo Demo HFT (~80-150 trades/day, fast sample capture)
};

//--- Safety & Mode Inputs
input group "=== Safety, Identity & Speed Mode ==="
input ENUM_HFT_MODE InpHFTMode             = MODE_STANDARD; // HFT Speed Mode Preset
input ulong         InpMagicNumber         = 20261224;      // HFT EA Magic Number
input bool          InpDemoOnlySafety      = true;          // Block Real Account Execution (Safety Lock)
input bool          InpUseAsyncOrders      = false;         // Async Non-Blocking OrderSendAsync()
input int           InpBrokerUtcOffsetHrs  = 2;             // Broker UTC Offset (Strategy Tester fallback)
input double        InpCommissionPerLotRT  = 7.0;           // Round-Trip Commission USD / Standard Lot

//--- Sub-Engine Switches
input group "=== Three Microstructure Engines (All-Session) ==="
input bool          InpEnableEngineH1      = true;          // H1: Tick-Velocity Impulse + Tick-OFI
input bool          InpEnableEngineH2      = true;          // H2: 15s-60s Micro-Squeeze Breakout
input bool          InpEnableEngineH3      = true;          // H3: 3m Tick-VWAP Snapback Reversion

//--- Micro Risk & Cost Coverage
input group "=== Micro Risk, Cost-Covered SL/TP & Fast Exits ==="
input double        InpRiskPct             = 0.0010;        // Micro Risk per Trade (0.10%)
input double        InpMaxLotsCap          = 2.00;          // Absolute Hard Max Lots per Order
input double        InpMaxSpreadBps        = 1.20;          // Strict Spread Cap (bps, Live enforced)
input bool          InpAllowStdDemoSpread  = true;          // DEMO-ONLY: Allow .std spread & widen SL/TP
input double        InpStdDemoMaxSpreadBps = 4.50;          // DEMO-ONLY Sanity Ceiling for .std Spread (bps)
input double        InpSlMicroAtrMult      = 1.40;          // Initial SL >= 1.40 * MicroATR_60s
input double        InpSlCostMult          = 2.00;          // Initial SL >= 2.00 * C_rt
input double        InpTpSlMult            = 1.80;          // Initial TP >= 1.80 * SL
input double        InpTpCostMult          = 2.50;          // Initial TP >= 2.50 * C_rt
input double        InpMinCostRR           = 2.20;          // Min Expected Target / C_rt Guard
input double        InpBeTriggerR          = 0.80;          // Lightning Breakeven Trigger (+0.80R)
input double        InpTrailStartR         = 1.10;          // Tight Tick Trailing Trigger (+1.10R)
input double        InpTrailPullbackR      = 0.45;          // Trailing Pullback Distance (0.45R)
input double        InpScratchMinR         = 0.25;          // Min Unrealized R at Scratch Timeout

//--- Circuit Breakers & Anti-Spam
input group "=== Circuit Breakers, Blackouts & Anti-Spam ==="
input int           InpMaxTradesPerDay     = 120;           // Max New Entries per UTC Day
input double        InpDailyMaxDDPct       = 0.0200;        // Daily Max Drawdown Hard Lock (2.0%)
input int           InpShortLossStreak     = 3;             // Losses -> Short Cooldown (3 min)
input int           InpShortCooldownSec    = 180;           // Short Cooldown Duration (Seconds)
input int           InpLongLossStreak      = 5;             // Losses -> Long Cooldown (15 min)
input int           InpLongCooldownSec     = 900;           // Long Cooldown Duration (Seconds)
input int           InpOrderMinIntervalMs  = 3000;          // Anti-Spam: Min ms Between Order Sends
input int           InpSlModMinIntervalMs  = 1000;          // Anti-Spam: Min ms Between SL Modifies
input double        InpSlModMinDeltaUsd    = 0.15;          // Anti-Spam: Min SL Move ($/oz) to Modify
input int           InpNewsBeforeMin       = 15;            // Force Flat Minutes Before Tier-1 News
input int           InpNewsAfterMin        = 5;             // Resume Minutes After Tier-1 News
input int           InpRolloverFlatMin     = 1305;          // 21:45 UTC Mandatory Flat & Blackout Start
input int           InpRolloverEndMin      = 1335;          // 22:15 UTC End Rollover Blackout

//--- Ecosystem Files (MQL5/Files)
input group "=== Ecosystem Integration Files ==="
input string        InpNewsCsvFile         = "news_blackout.csv";
input string        InpMlPolicyFile        = "ml_policy.json";
input string        InpJournalCsvFile      = "trade_journal.csv";
input string        InpFunnelCsvFile       = "signal_funnel.csv";

//--- Static Ring Constants (Zero Heap Allocations in OnTick!)
#define TICK_RING_SIZE    600
#define SEC_RING_SIZE     180
#define BOX45_RING_SIZE   20
#define ML_FEAT_COUNT     11
#define MAX_CHART_OBJECTS 40
#define HFT_POS_CTX_FILE  "hft_active_pos_ctx.csv"

struct TickRec
{
   long   time_msc;
   double bid;
   double ask;
   double mid;
   double spread;
   double delta;
   int    dir;
};

struct SecBucket
{
   long   sec_epoch;
   int    count;
   double hi;
   double lo;
   double sum_p;
   double sum_p2;
};

//--- Static In-Memory Ring Buffers (Zero ArrayResize in OnTick!)
TickRec   g_ticks[TICK_RING_SIZE];
int       g_tick_head         = 0;
int       g_tick_count        = 0;
double    g_prev_mid          = 0.0;
long      g_first_tick_msc    = 0;
long      g_last_tick_msc     = 0;

SecBucket g_sec[SEC_RING_SIZE];
double    g_vwap_ref_price    = 0.0;

// 45-second completed box history (20 x 45s = 15 minutes)
double    g_box45_rng[BOX45_RING_SIZE];
double    g_box45_sort[BOX45_RING_SIZE];
int       g_box45_head        = 0;
int       g_box45_count       = 0;
long      g_cur_box_id        = -1;
double    g_cur_box_hi        = 0.0;
double    g_cur_box_lo        = 1e9;
double    g_prev_box_hi       = 0.0;
double    g_prev_box_lo       = 0.0;
double    g_prev_box_w        = 0.0;
long      g_prev_box_id       = -1;
long      g_last_h2_box_id    = -1;

//--- Trade Engine & Cached Slow Handles (Refreshed ONLY in OnTimer!)
CTrade    g_trade;
int       g_h4_ema_handle     = INVALID_HANDLE;
int       g_m1_atr_handle     = INVALID_HANDLE;
double    g_cached_h4_ema     = 0.0;
double    g_cached_atr1m      = 2.0;
double    g_cached_vol_ratio  = 1.0;

//--- Mode-Tuned Thresholds (Resolved Once in OnInit!)
double    g_h1_vel_ratio      = 1.80;
int       g_h1_min_ticks_8s   = 8;
double    g_h1_ofi_thresh     = 0.68;
double    g_h2_squeeze_ratio  = 0.55;
double    g_h2_vel_ratio      = 1.30;
double    g_h2_mom_thresh     = 0.60;
double    g_h3_sigma_mult     = 2.20;
int       g_h3_rev_ticks      = 4;
int       g_mode_scratch_sec  = 180;
string    g_mode_name         = "MODE_STANDARD";

//--- Account & Risk State
bool      g_is_demo_account   = true;
int       g_current_utc_day   = -1;
double    g_day_start_equity  = 0.0;
int       g_daily_trades      = 0;
bool      g_daily_locked      = false;
int       g_consec_losses     = 0;
datetime  g_cooldown_until    = 0;
ulong     g_last_order_ms     = 0;
ulong     g_last_mod_ms       = 0;
ulong     g_pending_send_us   = 0;
bool      g_pending_order     = false;
bool      g_pos_ctx_dirty     = false;

//--- Telemetry & Funnel Counters (Flushed ONLY in OnTimer!)
long      g_fn_ticks_5m       = 0;
long      g_fn_eval_count     = 0;
long      g_fn_passed_spread  = 0;
long      g_fn_passed_regime  = 0;
long      g_fn_sig_h1         = 0;
long      g_fn_sig_h2         = 0;
long      g_fn_sig_h3         = 0;
long      g_fn_blk_spread     = 0;
long      g_fn_blk_cost_rr    = 0;
long      g_fn_blk_cooldown   = 0;
long      g_fn_blk_ml         = 0;
long      g_fn_blk_antispam   = 0;
long      g_fn_orders_sent    = 0;
datetime  g_last_funnel_ts    = 0;
datetime  g_last_log_hb_ts    = 0;
datetime  g_init_utc          = 0;
bool      g_first_funnel_done = false;
bool      g_std_warn_logged   = false;

// Live cached snapshot metrics (updated in RAM, written in OnTimer)
double    g_last_tps_8s       = 0.0;
double    g_last_base_tps     = 0.0;
double    g_last_vel_ratio    = 0.0;
double    g_last_ofi_ratio    = 0.0;
double    g_last_micro_atr60  = 0.0;
double    g_last_c_rt         = 0.0;
double    g_last_min_sl       = 0.0;
double    g_last_min_tp       = 0.0;
double    g_last_tick_vwap    = 0.0;
double    g_last_tick_sigma   = 0.0;
string    g_last_risk_status  = "WARMING_UP_TICKS";

//--- Active Position Forensic Context (29-Col Journal)
ulong     g_pos_ticket        = 0;
string    g_pos_engine        = "";
int       g_pos_direction     = 0;
double    g_pos_init_lots     = 0.0;
double    g_pos_entry_price   = 0.0;
double    g_pos_init_sl       = 0.0;
double    g_pos_init_tp       = 0.0;
double    g_pos_init_sl_dist  = 0.0;
double    g_pos_best_fav      = 0.0;
double    g_pos_risk_usd      = 0.0;
double    g_pos_c_rt_entry    = 0.0;
bool      g_pos_be_done       = false;
bool      g_pos_trail_active  = false;
datetime  g_pos_open_utc      = 0;
long      g_pos_open_msc      = 0;
double    g_pos_spread_in_bps = 0.0;
double    g_pos_slippage_usd  = 0.0;
int       g_pos_h4_bias       = 0;
double    g_pos_vwap_dist_atr = 0.0;
double    g_pos_ofi_z         = 0.0;
double    g_pos_atr1m         = 0.0;
double    g_pos_vol_ratio     = 1.0;
string    g_pos_session       = "";
double    g_pos_mfe_r         = 0.0;
double    g_pos_mae_r         = 0.0;
double    g_pos_exec_lat_ms   = 0.0;
double    g_pos_vel_ratio     = 0.0;
string    g_pos_last_exit_rsn = "SERVER_SL_OR_TP";

//--- News Blackout Timestamps
datetime  g_news_times[];

//--- Native ML Meta-Labeling Policy (Compatible with ml_policy.json)
bool      g_ml_loaded         = false;
bool      g_ml_enabled        = false;
double    g_ml_min_prob       = 0.45;
double    g_ml_max_spread_bps = 1.20;
double    g_ml_intercept      = 0.0;
string    g_ml_blocked_sess   = "";
datetime  g_ml_last_reload_ts = 0;
string    g_ml_feat_names[ML_FEAT_COUNT] = {
   "is_engine_a", "direction", "spread_entry_bps", "h4_trend_bias",
   "counter_trend_flag", "abs_vwap_dist_atr", "abs_ofi_zscore",
   "signed_ofi_zscore", "vol_ratio", "is_london_orb", "is_ny_orb"
};
double    g_ml_mean[ML_FEAT_COUNT];
double    g_ml_std[ML_FEAT_COUNT];
double    g_ml_weight[ML_FEAT_COUNT];

//+------------------------------------------------------------------+
//| Utility: Time & Session Classification (Strict UTC)              |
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

string GetHftSessionName(int utc_tod)
{
   if(utc_tod >= InpRolloverFlatMin && utc_tod < InpRolloverEndMin) return "ROLLOVER_BLACKOUT";
   if(utc_tod >= 0 && utc_tod < 420)   return "ASIAN";             // 00:00-07:00 UTC
   if(utc_tod >= 420 && utc_tod < 750) return "LONDON";            // 07:00-12:30 UTC
   if(utc_tod >= 750 && utc_tod < 990) return "LONDON_NY_OVERLAP"; // 12:30-16:30 UTC
   if(utc_tod >= 990 && utc_tod < 1260) return "NEW_YORK";         // 16:30-21:00 UTC
   return "LATE_NY_ASIA_HANDOFF";                                  // 21:00-24:00 UTC (excl. 21:45-22:15)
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
      g_consec_losses    = 0;
      g_cooldown_until   = 0;
      g_std_warn_logged  = false;
   }
}

//+------------------------------------------------------------------+
//| Mode Preset Resolver                                             |
//+------------------------------------------------------------------+
void ApplyModePresets()
{
   if(InpHFTMode == MODE_CONSERVATIVE)
   {
      g_mode_name        = "MODE_CONSERVATIVE";
      g_h1_vel_ratio     = 2.20;
      g_h1_min_ticks_8s  = 10;
      g_h1_ofi_thresh    = 0.74;
      g_h2_squeeze_ratio = 0.48;
      g_h2_vel_ratio     = 1.50;
      g_h2_mom_thresh    = 0.66;
      g_h3_sigma_mult    = 2.50;
      g_h3_rev_ticks     = 4;
      g_mode_scratch_sec = 240;
   }
   else if(InpHFTMode == MODE_TURBO_DEMO)
   {
      g_mode_name        = "MODE_TURBO_DEMO";
      g_h1_vel_ratio     = 1.40;
      g_h1_min_ticks_8s  = 6;
      g_h1_ofi_thresh    = 0.60;
      g_h2_squeeze_ratio = 0.65;
      g_h2_vel_ratio     = 1.15;
      g_h2_mom_thresh    = 0.55;
      g_h3_sigma_mult    = 1.85;
      g_h3_rev_ticks     = 3;
      g_mode_scratch_sec = 90;
   }
   else
   {
      g_mode_name        = "MODE_STANDARD";
      g_h1_vel_ratio     = 1.80;
      g_h1_min_ticks_8s  = 8;
      g_h1_ofi_thresh    = 0.68;
      g_h2_squeeze_ratio = 0.55;
      g_h2_vel_ratio     = 1.30;
      g_h2_mom_thresh    = 0.60;
      g_h3_sigma_mult    = 2.20;
      g_h3_rev_ticks     = 4;
      g_mode_scratch_sec = 180;
   }
}

//+------------------------------------------------------------------+
//| News Blackout Shield                                             |
//+------------------------------------------------------------------+
void LoadNewsBlackoutFile()
{
   ArrayResize(g_news_times, 0);
   int fh = FileOpen(InpNewsCsvFile, FILE_READ | FILE_CSV | FILE_ANSI, ',');
   if(fh == INVALID_HANDLE)
   {
      PrintFormat("[HFT-XAUUSD] WARNING: News file 'MQL5/Files/%s' missing (err=%d). Running without calendar blocks.", InpNewsCsvFile, GetLastError());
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
   PrintFormat("[HFT-XAUUSD] Loaded %d Tier-1 USD macro news blackout events.", ArraySize(g_news_times));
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
//| Native JSON ML Policy Loader (Called ONLY in OnInit / OnTimer!)  |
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
      PrintFormat("[MR-DGS-ML] Loaded %s | enabled=%s | min_prob=%.2f | max_spread=%.2f bps",
                  InpMlPolicyFile, g_ml_enabled ? "TRUE" : "FALSE(SHADOW)", g_ml_min_prob, g_ml_max_spread_bps);
   }
   g_ml_loaded = true;
}

double ScoreMlWinProb(
   bool is_momentum, int direction, double spread_bps, int h4_bias,
   double vwap_dist_atr, double ofi_proxy, double vol_ratio, string sess_label)
{
   double x[ML_FEAT_COUNT];
   x[0]  = is_momentum ? 1.0 : 0.0;
   x[1]  = (double)direction;
   x[2]  = spread_bps;
   x[3]  = (double)h4_bias;
   x[4]  = ((direction * h4_bias) < 0) ? 1.0 : 0.0;
   x[5]  = MathAbs(vwap_dist_atr);
   x[6]  = MathAbs(ofi_proxy);
   x[7]  = ofi_proxy * (double)direction;
   x[8]  = vol_ratio;
   x[9]  = (StringFind(sess_label, "LONDON") >= 0) ? 1.0 : 0.0;
   x[10] = (StringFind(sess_label, "NY") >= 0 || StringFind(sess_label, "YORK") >= 0) ? 1.0 : 0.0;

   double logit = g_ml_intercept;
   for(int i = 0; i < ML_FEAT_COUNT; i++)
      logit += g_ml_weight[i] * ((x[i] - g_ml_mean[i]) / MathMax(g_ml_std[i], 1e-6));

   if(logit > 15.0) return 0.9999;
   if(logit < -15.0) return 0.0001;
   return 1.0 / (1.0 + MathExp(-logit));
}

bool CheckMlGate(
   string engine_name, int direction, double spread_bps, int h4_bias,
   double vwap_dist_atr, double ofi_proxy, double vol_ratio, string sess_label)
{
   if(StringLen(g_ml_blocked_sess) > 0 && StringFind(g_ml_blocked_sess, "\"" + sess_label + "\"") >= 0)
      return false;
   bool is_mom = (engine_name != "H3_TickVwapSnap");
   double prob = ScoreMlWinProb(is_mom, direction, spread_bps, h4_bias, vwap_dist_atr, ofi_proxy, vol_ratio, sess_label);
   if(g_ml_enabled && prob < g_ml_min_prob)
   {
      PrintFormat("[MR-DGS-ML] Filtered out (prob=%.2f < %.2f) | %s Dir=%+d", prob, g_ml_min_prob, engine_name, direction);
      return false;
   }
   return true;
}

//+------------------------------------------------------------------+
//| Ecosystem Files: 29-Col Journal, Signal Funnel, Heartbeat, Deals |
//+------------------------------------------------------------------+
void EnsureJournalHeader29()
{
   string hdr29 = "trade_id,open_time_utc,close_time_utc,symbol,engine,direction,lots,entry_price,exit_price,sl_price,tp_price,spread_entry_bps,spread_exit_bps,slippage_usd,h4_trend_bias,vwap_dist_atr,ofi_zscore,atr_1m,vol_ratio,session_name,hold_minutes,mfe_r,mae_r,exit_reason,pnl_usd,r_multiple,exec_latency_ms,tick_velocity_ratio,hold_seconds\n";
   if(!FileIsExist(InpJournalCsvFile))
   {
      int fh = FileOpen(InpJournalCsvFile, FILE_WRITE | FILE_TXT | FILE_ANSI);
      if(fh != INVALID_HANDLE) { FileWriteString(fh, hdr29); FileClose(fh); }
      return;
   }
   // If existing journal has ONLY the old 26-col header and 0 data rows, upgrade header cleanly to 29 columns
   int rfh = FileOpen(InpJournalCsvFile, FILE_READ | FILE_TXT | FILE_ANSI);
   if(rfh == INVALID_HANDLE) return;
   string first_line = FileReadString(rfh);
   bool has_second = !FileIsEnding(rfh);
   string second_line = has_second ? FileReadString(rfh) : "";
   FileClose(rfh);
   if(StringFind(first_line, "exec_latency_ms") < 0 && StringLen(second_line) < 5)
   {
      int wfh = FileOpen(InpJournalCsvFile, FILE_WRITE | FILE_TXT | FILE_ANSI);
      if(wfh != INVALID_HANDLE) { FileWriteString(wfh, hdr29); FileClose(wfh); }
   }
}

void AppendTradeJournalRow(
   ulong deal_ticket, datetime close_utc, double exit_price, double total_pnl_usd,
   double spread_exit_bps, string exit_reason)
{
   EnsureJournalHeader29();
   int fh = FileOpen(InpJournalCsvFile, FILE_READ | FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileSeek(fh, 0, SEEK_END);

   double hold_sec = (g_pos_open_utc > 0) ? MathMax(0.0, (double)(close_utc - g_pos_open_utc)) : 0.0;
   double hold_min = hold_sec / 60.0;
   double r_mult   = (g_pos_risk_usd > 1e-6) ? (total_pnl_usd / g_pos_risk_usd) : 0.0;
   string row = StringFormat("%I64u,%s,%s,%s,%s,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%.3f,%.3f,%.4f,%d,%.3f,%.3f,%.3f,%.3f,%s,%.2f,%.3f,%.3f,%s,%.2f,%.3f,%.2f,%.3f,%.1f\n",
      deal_ticket,
      TimeToString(g_pos_open_utc > 0 ? g_pos_open_utc : close_utc, TIME_DATE | TIME_SECONDS),
      TimeToString(close_utc, TIME_DATE | TIME_SECONDS),
      _Symbol,
      StringLen(g_pos_engine) > 0 ? g_pos_engine : "HFT_UNKNOWN",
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
      r_mult,
      g_pos_exec_lat_ms,
      g_pos_vel_ratio,
      hold_sec);
   FileWriteString(fh, row);
   FileClose(fh);
}

void EnsureFunnelHeader()
{
   if(FileIsExist(InpFunnelCsvFile)) return;
   int fh = FileOpen(InpFunnelCsvFile, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, "timestamp_utc,ea_name,mode,symbol,ticks_5m,ticks_per_sec,eval_count,passed_spread,passed_regime,signals_h1,signals_h2,signals_h3,blocked_spread,blocked_cost_rr,blocked_cooldown,blocked_ml,blocked_antispam,orders_sent,spread_bps,min_tp_usd\n");
   FileClose(fh);
}

void FlushSignalFunnelRow(datetime now_utc, double window_sec)
{
   EnsureFunnelHeader();
   int fh = FileOpen(InpFunnelCsvFile, FILE_READ | FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileSeek(fh, 0, SEEK_END);

   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   double sp_bps = (mid > 0.0) ? ((ask - bid) / mid * 10000.0) : 0.0;
   double tps_win = (window_sec > 1.0) ? ((double)g_fn_ticks_5m / window_sec) : 0.0;

   string row = StringFormat("%s,HFT_XAUUSD_Scalper,%s,%s,%I64d,%.3f,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%I64d,%.3f,%.3f\n",
      TimeToString(now_utc, TIME_DATE | TIME_SECONDS),
      g_mode_name, _Symbol,
      g_fn_ticks_5m, tps_win, g_fn_eval_count, g_fn_passed_spread, g_fn_passed_regime,
      g_fn_sig_h1, g_fn_sig_h2, g_fn_sig_h3,
      g_fn_blk_spread, g_fn_blk_cost_rr, g_fn_blk_cooldown, g_fn_blk_ml, g_fn_blk_antispam,
      g_fn_orders_sent, sp_bps, g_last_min_tp);
   FileWriteString(fh, row);
   FileClose(fh);

   g_fn_ticks_5m = 0; g_fn_eval_count = 0; g_fn_passed_spread = 0; g_fn_passed_regime = 0;
   g_fn_sig_h1 = 0; g_fn_sig_h2 = 0; g_fn_sig_h3 = 0;
   g_fn_blk_spread = 0; g_fn_blk_cost_rr = 0; g_fn_blk_cooldown = 0; g_fn_blk_ml = 0;
   g_fn_blk_antispam = 0; g_fn_orders_sent = 0;
   g_last_funnel_ts = now_utc;
}

void SaveActivePosContext()
{
   int fh = FileOpen(HFT_POS_CTX_FILE, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, StringFormat("%I64u,%s,%d,%.2f,%.5f,%.5f,%.5f,%.5f,%.5f,%.2f,%.5f,%d,%d,%d,%.4f,%.4f,%d,%.4f,%.4f,%.4f,%.4f,%s,%.4f,%.4f,%.2f,%.3f\n",
      g_pos_ticket, g_pos_engine, g_pos_direction, g_pos_init_lots, g_pos_entry_price,
      g_pos_init_sl, g_pos_init_tp, g_pos_init_sl_dist, g_pos_best_fav, g_pos_risk_usd,
      g_pos_c_rt_entry, g_pos_be_done ? 1 : 0, g_pos_trail_active ? 1 : 0, (long)g_pos_open_utc,
      g_pos_spread_in_bps, g_pos_slippage_usd, g_pos_h4_bias, g_pos_vwap_dist_atr,
      g_pos_ofi_z, g_pos_atr1m, g_pos_vol_ratio, g_pos_session, g_pos_mfe_r, g_pos_mae_r,
      g_pos_exec_lat_ms, g_pos_vel_ratio));
   FileClose(fh);
   g_pos_ctx_dirty = false;
}

void LoadActivePosContext()
{
   if(!FileIsExist(HFT_POS_CTX_FILE)) return;
   int fh = FileOpen(HFT_POS_CTX_FILE, FILE_READ | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   string line = FileReadString(fh);
   FileClose(fh);
   string parts[];
   if(StringSplit(line, ',', parts) < 26) { ArrayFree(parts); return; }
   g_pos_ticket        = (ulong)StringToInteger(parts[0]);
   g_pos_engine        = parts[1];
   g_pos_direction     = (int)StringToInteger(parts[2]);
   g_pos_init_lots     = StringToDouble(parts[3]);
   g_pos_entry_price   = StringToDouble(parts[4]);
   g_pos_init_sl       = StringToDouble(parts[5]);
   g_pos_init_tp       = StringToDouble(parts[6]);
   g_pos_init_sl_dist  = StringToDouble(parts[7]);
   g_pos_best_fav      = StringToDouble(parts[8]);
   g_pos_risk_usd      = StringToDouble(parts[9]);
   g_pos_c_rt_entry    = StringToDouble(parts[10]);
   g_pos_be_done       = (StringToInteger(parts[11]) != 0);
   g_pos_trail_active  = (StringToInteger(parts[12]) != 0);
   g_pos_open_utc      = (datetime)StringToInteger(parts[13]);
   g_pos_spread_in_bps = StringToDouble(parts[14]);
   g_pos_slippage_usd  = StringToDouble(parts[15]);
   g_pos_h4_bias       = (int)StringToInteger(parts[16]);
   g_pos_vwap_dist_atr = StringToDouble(parts[17]);
   g_pos_ofi_z         = StringToDouble(parts[18]);
   g_pos_atr1m         = StringToDouble(parts[19]);
   g_pos_vol_ratio     = StringToDouble(parts[20]);
   g_pos_session       = parts[21];
   g_pos_mfe_r         = StringToDouble(parts[22]);
   g_pos_mae_r         = StringToDouble(parts[23]);
   g_pos_exec_lat_ms   = StringToDouble(parts[24]);
   g_pos_vel_ratio     = StringToDouble(parts[25]);
   ArrayFree(parts);
}

void ClearActivePosContext()
{
   g_pos_ticket = 0; g_pos_engine = ""; g_pos_direction = 0;
   g_pos_be_done = false; g_pos_trail_active = false;
   g_pos_mfe_r = 0.0; g_pos_mae_r = 0.0; g_pos_exec_lat_ms = 0.0; g_pos_vel_ratio = 0.0;
   g_pos_last_exit_rsn = "SERVER_SL_OR_TP"; g_pos_ctx_dirty = false;
   if(FileIsExist(HFT_POS_CTX_FILE)) FileDelete(HFT_POS_CTX_FILE);
}

void DumpTodayDealsSnapshot()
{
   if(!HistorySelect(TimeGMT() - 86400, TimeGMT() + 86400)) return;
   int total = HistoryDealsTotal();
   int fh = FileOpen("mrdgs_history_check.txt", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE) return;
   FileWriteString(fh, StringFormat("ACCOUNT=%I64d|SERVER=%s|EQUITY=%.2f|DEALS=%d|ALGO_TERM=%s|ALGO_EA=%s|EA=HFT_XAUUSD_Scalper|MODE=%s|GMT=%s\n",
      AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoString(ACCOUNT_SERVER), AccountInfoDouble(ACCOUNT_EQUITY),
      total, TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "ON" : "OFF",
      MQLInfoInteger(MQL_TRADE_ALLOWED) ? "ON" : "OFF", g_mode_name,
      TimeToString(TimeGMT(), TIME_DATE | TIME_SECONDS)));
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

//+------------------------------------------------------------------+
//| O(1) In-Memory Tick Ring & Per-Second / 45s-Box Updaters         |
//+------------------------------------------------------------------+
void ResetBuffers()
{
   g_tick_head = 0; g_tick_count = 0; g_prev_mid = 0.0;
   g_first_tick_msc = 0; g_last_tick_msc = 0; g_vwap_ref_price = 0.0;
   for(int i = 0; i < TICK_RING_SIZE; i++)
   {
      g_ticks[i].time_msc = 0; g_ticks[i].bid = 0.0; g_ticks[i].ask = 0.0;
      g_ticks[i].mid = 0.0; g_ticks[i].spread = 0.0; g_ticks[i].delta = 0.0; g_ticks[i].dir = 0;
   }
   for(int i = 0; i < SEC_RING_SIZE; i++)
   {
      g_sec[i].sec_epoch = -1; g_sec[i].count = 0;
      g_sec[i].hi = 0.0; g_sec[i].lo = 1e9; g_sec[i].sum_p = 0.0; g_sec[i].sum_p2 = 0.0;
   }
   for(int i = 0; i < BOX45_RING_SIZE; i++) { g_box45_rng[i] = 0.0; g_box45_sort[i] = 0.0; }
   g_box45_head = 0; g_box45_count = 0;
   g_cur_box_id = -1; g_cur_box_hi = 0.0; g_cur_box_lo = 1e9;
   g_prev_box_hi = 0.0; g_prev_box_lo = 0.0; g_prev_box_w = 0.0; g_prev_box_id = -1;
}

void PushTickO1(long t_msc, double bid, double ask)
{
   double mid = 0.5 * (bid + ask);
   double sp  = MathMax(ask - bid, SymbolInfoDouble(_Symbol, SYMBOL_POINT));
   double dlt = (g_prev_mid > 0.0) ? (mid - g_prev_mid) : 0.0;
   int    dir = (dlt > 1e-9) ? 1 : ((dlt < -1e-9) ? -1 : 0);

   if(g_first_tick_msc == 0) g_first_tick_msc = t_msc;
   if(g_vwap_ref_price <= 0.0) g_vwap_ref_price = mid;

   g_ticks[g_tick_head].time_msc = t_msc;
   g_ticks[g_tick_head].bid      = bid;
   g_ticks[g_tick_head].ask      = ask;
   g_ticks[g_tick_head].mid      = mid;
   g_ticks[g_tick_head].spread   = sp;
   g_ticks[g_tick_head].delta    = dlt;
   g_ticks[g_tick_head].dir      = dir;

   g_tick_head = (g_tick_head + 1) % TICK_RING_SIZE;
   if(g_tick_count < TICK_RING_SIZE) g_tick_count++;
   g_prev_mid = mid;
   g_last_tick_msc = t_msc;

   // Update O(1) 1-second rolling bucket (covers exact 180s regardless of tick speed!)
   long sec_ep = t_msc / 1000;
   int  slot   = (int)(sec_ep % SEC_RING_SIZE);
   double dx   = mid - g_vwap_ref_price;
   if(g_sec[slot].sec_epoch != sec_ep)
   {
      g_sec[slot].sec_epoch = sec_ep;
      g_sec[slot].count     = 1;
      g_sec[slot].hi        = mid;
      g_sec[slot].lo        = mid;
      g_sec[slot].sum_p     = dx;
      g_sec[slot].sum_p2    = dx * dx;
   }
   else
   {
      g_sec[slot].count++;
      if(mid > g_sec[slot].hi) g_sec[slot].hi = mid;
      if(mid < g_sec[slot].lo) g_sec[slot].lo = mid;
      g_sec[slot].sum_p  += dx;
      g_sec[slot].sum_p2 += dx * dx;
   }

   // Update O(1) 45-second micro-box ring buffer (20 boxes = 15 minutes)
   long box_id = sec_ep / 45;
   if(g_cur_box_id < 0)
   {
      g_cur_box_id = box_id;
      g_cur_box_hi = mid;
      g_cur_box_lo = mid;
   }
   else if(box_id != g_cur_box_id)
   {
      double closed_w = MathMax(g_cur_box_hi - g_cur_box_lo, 0.0);
      g_prev_box_hi = g_cur_box_hi;
      g_prev_box_lo = g_cur_box_lo;
      g_prev_box_w  = closed_w;
      g_prev_box_id = g_cur_box_id;

      if(closed_w > 0.0)
      {
         g_box45_rng[g_box45_head] = closed_w;
         g_box45_head = (g_box45_head + 1) % BOX45_RING_SIZE;
         if(g_box45_count < BOX45_RING_SIZE) g_box45_count++;
      }

      g_cur_box_id = box_id;
      g_cur_box_hi = mid;
      g_cur_box_lo = mid;
   }
   else
   {
      if(mid > g_cur_box_hi) g_cur_box_hi = mid;
      if(mid < g_cur_box_lo) g_cur_box_lo = mid;
   }
}

double ComputeMedianBox45Range()
{
   if(g_box45_count < 4) return 0.0;
   for(int i = 0; i < g_box45_count; i++) g_box45_sort[i] = g_box45_rng[i];
   // Insertion sort on <= 20 elements (zero heap allocations, O(1) bounded)
   for(int i = 1; i < g_box45_count; i++)
   {
      double key = g_box45_sort[i];
      int j = i - 1;
      while(j >= 0 && g_box45_sort[j] > key)
      {
         g_box45_sort[j + 1] = g_box45_sort[j];
         j--;
      }
      g_box45_sort[j + 1] = key;
   }
   int m = g_box45_count / 2;
   return ((g_box45_count % 2) == 1) ? g_box45_sort[m] : 0.5 * (g_box45_sort[m - 1] + g_box45_sort[m]);
}

//+------------------------------------------------------------------+
//| Position Helpers & Micro Lot Sizing                              |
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

double ComputeHftLots(double sl_dist_usd)
{
   double equity   = AccountInfoDouble(ACCOUNT_EQUITY);
   double contract = SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE);
   if(contract <= 0.0) contract = 100.0;
   double vol_step = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_STEP);
   double vol_min  = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN);
   double vol_max  = SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MAX);
   if(vol_step <= 0.0) vol_step = 0.01;
   if(vol_min  <= 0.0) vol_min  = 0.01;

   double risk_usd = equity * InpRiskPct;
   if(sl_dist_usd <= 0.0 || risk_usd <= 0.0) return 0.0;
   double raw_lots = risk_usd / (sl_dist_usd * contract);
   double lots     = MathFloor(raw_lots / vol_step + 1e-12) * vol_step;
   if(lots < vol_min)
   {
      // Allow min lot (0.01) if its dollar risk stays <= 0.50% of equity
      if((vol_min * sl_dist_usd * contract) <= (equity * 0.0050))
         lots = vol_min;
      else
         return 0.0;
   }
   double cap = MathMin(vol_max, InpMaxLotsCap);
   return NormalizeDouble(MathMin(lots, cap), 2);
}

void CloseOurPosition(ulong ticket, string reason)
{
   g_pos_last_exit_rsn = reason;
   if(g_trade.PositionClose(ticket))
      PrintFormat("[HFT-XAUUSD] Closed #%I64u (%s) | Reason=%s", ticket, _Symbol, reason);
}

//+------------------------------------------------------------------+
//| Refresh Slow Indicators & Flush Telemetry (Strictly in OnTimer)  |
//+------------------------------------------------------------------+
void RefreshSlowIndicators()
{
   double buf[1];
   if(g_h4_ema_handle != INVALID_HANDLE && CopyBuffer(g_h4_ema_handle, 0, 1, 1, buf) == 1 && buf[0] > 0.0)
      g_cached_h4_ema = buf[0];
   if(g_m1_atr_handle != INVALID_HANDLE && CopyBuffer(g_m1_atr_handle, 0, 1, 1, buf) == 1 && buf[0] > 0.0)
      g_cached_atr1m = buf[0];
}

void OnTimer()
{
   datetime now_utc = GetNowUTC();
   RollDayIfNeeded(now_utc);
   RefreshSlowIndicators();
   LoadMlPolicyIfNeeded(now_utc, false);

   if(ObjectsTotal(0) > MAX_CHART_OBJECTS) ObjectsDeleteAll(0, "HFT_");
   if(g_pos_ctx_dirty) SaveActivePosContext();

   MqlDateTime dt_utc;
   TimeToStruct(now_utc, dt_utc);
   int utc_tod = dt_utc.hour * 60 + dt_utc.min;
   string sess_label = GetHftSessionName(utc_tod);

   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   double sp_usd = MathMax(ask - bid, SymbolInfoDouble(_Symbol, SYMBOL_POINT));
   double sp_bps = (mid > 0.0) ? (sp_usd / mid * 10000.0) : 999.0;
   double cur_eq = AccountInfoDouble(ACCOUNT_EQUITY);
   int h4_bias = (g_cached_h4_ema > 0.0 && mid > 0.0) ? ((mid > g_cached_h4_ema) ? 1 : -1) : 0;
   bool hb_algo = (TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) != 0) && (MQLInfoInteger(MQL_TRADE_ALLOWED) != 0);

   // Keep cost & min SL/TP metrics fresh even on quiet ticks
   double contract = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 100.0);
   double c_rt = sp_usd + (InpCommissionPerLotRT / contract);
   double m_atr = MathMax(g_last_micro_atr60, 0.35 * g_cached_atr1m);
   double min_sl = MathMax(InpSlMicroAtrMult * m_atr, InpSlCostMult * c_rt);
   double min_tp = MathMax(InpTpSlMult * min_sl, InpTpCostMult * c_rt);
   g_last_c_rt = c_rt; g_last_min_sl = min_sl; g_last_min_tp = min_tp;

   // Flush read-only snapshots for Watchdog & Mobile Monitor every 15s
   DumpTodayDealsSnapshot();
   int hbf = FileOpen("mrdgs_live_heartbeat.txt", FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(hbf != INVALID_HANDLE)
   {
      FileWriteString(hbf, StringFormat("SYMBOL=%s|EA=HFT_XAUUSD_Scalper|MODE=%s|SPREAD=$%.2f (%.2f bps)|TPS=%.2f|BASE_TPS=%.2f|MIN_SL=$%.2f|MIN_TP=$%.2f|SESSION=%s|RISK=%s|ALGO=%s|EQ=%.2f|GMT=%s|BIAS=%d|VOLRATIO=%.2f|OFI_Z=%.2f|TRADES=%d/%d|ML=%s\n",
         _Symbol, g_mode_name, sp_usd, sp_bps, g_last_tps_8s, g_last_base_tps, min_sl, min_tp,
         sess_label, g_last_risk_status, hb_algo ? "ON" : "OFF",
         cur_eq, TimeToString(now_utc, TIME_DATE | TIME_SECONDS), h4_bias,
         g_last_vel_ratio, g_last_ofi_ratio, g_daily_trades, InpMaxTradesPerDay,
         g_ml_enabled ? "ACTIVE" : "SHADOW"));
      FileClose(hbf);
   }

   // Print clean Experts heartbeat every 60s (anti-log-spam!)
   if((now_utc - g_last_log_hb_ts) >= 60 || g_last_log_hb_ts == 0)
   {
      g_last_log_hb_ts = now_utc;
      PrintFormat("[HFT-XAUUSD] Heartbeat | Mode=%s | Symbol=%s | Ticks/s=%.2f (base=%.2f, ratio=%.2fx) | Spread=$%.2f (%.2f bps) | C_rt=$%.2f | MinSL=$%.2f | MinTP=$%.2f | Session=%s | RiskStatus=%s | Algo=%s | Eq=%.2f | Trades=%d/%d | Eval=%I64d | Sig(H1/H2/H3)=%I64d/%I64d/%I64d",
                  g_mode_name, _Symbol, g_last_tps_8s, g_last_base_tps, g_last_vel_ratio,
                  sp_usd, sp_bps, c_rt, min_sl, min_tp, sess_label, g_last_risk_status,
                  hb_algo ? "ON" : "OFF", cur_eq, g_daily_trades, InpMaxTradesPerDay,
                  g_fn_eval_count, g_fn_sig_h1, g_fn_sig_h2, g_fn_sig_h3);
   }

   // Flush signal_funnel.csv: initial 60s verification row, then strictly every 5 minutes (300s)
   long elapsed_fn = (long)(now_utc - g_last_funnel_ts);
   if((!g_first_funnel_done && (now_utc - g_init_utc) >= 60) || elapsed_fn >= 300)
   {
      g_first_funnel_done = true;
      FlushSignalFunnelRow(now_utc, MathMax((double)elapsed_fn, 1.0));
   }
}

//+------------------------------------------------------------------+
//| Expert Init & Deinit (Strict Handle Lifecycle!)                  |
//+------------------------------------------------------------------+
int OnInit()
{
   long trade_mode = AccountInfoInteger(ACCOUNT_TRADE_MODE);
   g_is_demo_account = (trade_mode == ACCOUNT_TRADE_MODE_DEMO || trade_mode == ACCOUNT_TRADE_MODE_CONTEST);

   if(InpDemoOnlySafety && trade_mode == ACCOUNT_TRADE_MODE_REAL)
   {
      Print("[HFT-XAUUSD] SAFETY BLOCK: InpDemoOnlySafety=true refuses execution on REAL account!");
      return INIT_FAILED;
   }

   ApplyModePresets();
   ResetBuffers();

   // Configure low-latency broker filling & optional async execution
   g_trade.SetExpertMagicNumber(InpMagicNumber);
   g_trade.SetDeviationInPoints(20);
   g_trade.SetAsyncMode(InpUseAsyncOrders);
   long fill_flags = SymbolInfoInteger(_Symbol, SYMBOL_FILLING_MODE);
   if((fill_flags & SYMBOL_FILLING_IOC) != 0)      g_trade.SetTypeFilling(ORDER_FILLING_IOC);
   else if((fill_flags & SYMBOL_FILLING_FOK) != 0) g_trade.SetTypeFilling(ORDER_FILLING_FOK);
   else                                            g_trade.SetTypeFillingBySymbol(_Symbol);

   // Create slow context handles ONCE in OnInit (released cleanly in OnDeinit)
   g_h4_ema_handle = iMA(_Symbol, PERIOD_H4, 50, 0, MODE_EMA, PRICE_CLOSE);
   g_m1_atr_handle = iATR(_Symbol, PERIOD_M1, 14);
   if(g_h4_ema_handle == INVALID_HANDLE || g_m1_atr_handle == INVALID_HANDLE)
   {
      PrintFormat("[HFT-XAUUSD] Failed to create indicator handles on %s (err=%d).", _Symbol, GetLastError());
      return INIT_FAILED;
   }

   if(ObjectsTotal(0) > MAX_CHART_OBJECTS) ObjectsDeleteAll(0, "HFT_");

   datetime now_utc = GetNowUTC();
   g_init_utc       = now_utc;
   g_last_funnel_ts = now_utc;
   RollDayIfNeeded(now_utc);
   LoadNewsBlackoutFile();
   LoadMlPolicyIfNeeded(now_utc, true);
   LoadActivePosContext();
   EnsureJournalHeader29();
   EnsureFunnelHeader();
   RefreshSlowIndicators();

   EventSetTimer(15);

   string mode_str = (trade_mode == ACCOUNT_TRADE_MODE_DEMO) ? "DEMO" :
                     (trade_mode == ACCOUNT_TRADE_MODE_CONTEST ? "CONTEST" : "REAL");
   PrintFormat("[HFT-XAUUSD v2.00] Init OK | Mode=%s | Symbol=%s | AccountMode=%s | Login=%I64d | Equity=%.2f | Async=%s | Risk=%.2f%% | MaxDay=%d | Scratch=%ds | Server=%s | Offset=%+.2fh | AlgoTerm=%s | AlgoEA=%s | StdDemoSpread=%s",
               g_mode_name, _Symbol, mode_str, AccountInfoInteger(ACCOUNT_LOGIN), AccountInfoDouble(ACCOUNT_EQUITY),
               InpUseAsyncOrders ? "ON" : "OFF", InpRiskPct * 100.0, InpMaxTradesPerDay, g_mode_scratch_sec,
               AccountInfoString(ACCOUNT_SERVER), (double)GetServerMinusGmtSeconds() / 3600.0,
               TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) ? "ON" : "OFF",
               MQLInfoInteger(MQL_TRADE_ALLOWED) ? "ON" : "OFF",
               (g_is_demo_account && InpAllowStdDemoSpread) ? "DEMO_ON" : "STRICT_OFF");

   OnTimer();
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   EventKillTimer();
   if(g_pos_ctx_dirty) SaveActivePosContext();
   if(g_h4_ema_handle != INVALID_HANDLE) { IndicatorRelease(g_h4_ema_handle); g_h4_ema_handle = INVALID_HANDLE; }
   if(g_m1_atr_handle != INVALID_HANDLE) { IndicatorRelease(g_m1_atr_handle); g_m1_atr_handle = INVALID_HANDLE; }
   PrintFormat("[HFT-XAUUSD v2.00] Deinitialized cleanly on %s (reason=%d).", _Symbol, reason);
}

//+------------------------------------------------------------------+
//| Trade Transaction Listener -> Latency + 29-Col Journal + Streaks |
//+------------------------------------------------------------------+
void OnTradeTransaction(const MqlTradeTransaction &trans, const MqlTradeRequest &request, const MqlTradeResult &result)
{
   if(trans.type != TRADE_TRANSACTION_DEAL_ADD) return;
   if(!HistoryDealSelect(trans.deal)) return;
   if(HistoryDealGetString(trans.deal, DEAL_SYMBOL) != _Symbol) return;
   if((ulong)HistoryDealGetInteger(trans.deal, DEAL_MAGIC) != InpMagicNumber) return;

   long entry_type = HistoryDealGetInteger(trans.deal, DEAL_ENTRY);
   if(entry_type == DEAL_ENTRY_IN)
   {
      if(g_pending_send_us > 0)
      {
         g_pos_exec_lat_ms = (double)(GetMicrosecondCount() - g_pending_send_us) / 1000.0;
         g_pending_send_us = 0;
      }
      g_pending_order   = false;
      g_pos_entry_price = HistoryDealGetDouble(trans.deal, DEAL_PRICE);
      g_pos_best_fav    = g_pos_entry_price;
      g_pos_ctx_dirty   = true;
      DumpTodayDealsSnapshot();
      return;
   }

   if(entry_type != DEAL_ENTRY_OUT && entry_type != DEAL_ENTRY_OUT_BY) return;

   double total_pnl = HistoryDealGetDouble(trans.deal, DEAL_PROFIT)
                    + HistoryDealGetDouble(trans.deal, DEAL_COMMISSION)
                    + HistoryDealGetDouble(trans.deal, DEAL_SWAP);
   double exit_px = HistoryDealGetDouble(trans.deal, DEAL_PRICE);

   ulong t; int d; double l, op, sl, tp, pf;
   if(HasOurPosition(t, d, l, op, sl, tp, pf)) return;

   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   double sp_exit_bps = (mid > 0.0) ? ((ask - bid) / mid * 10000.0) : 0.0;

   AppendTradeJournalRow(trans.deal, GetNowUTC(), exit_px, total_pnl, sp_exit_bps, g_pos_last_exit_rsn);
   DumpTodayDealsSnapshot();

   PrintFormat("[HFT-JOURNAL] Closed #%I64u | %s | PnL=$%.2f | MFE=%.2fR | MAE=%.2fR | Lat=%.1fms | Vel=%.2fx | Reason=%s",
               trans.deal, g_pos_engine, total_pnl, g_pos_mfe_r, g_pos_mae_r, g_pos_exec_lat_ms, g_pos_vel_ratio, g_pos_last_exit_rsn);

   if(total_pnl < 0.0)
   {
      g_consec_losses++;
      if(g_consec_losses >= InpLongLossStreak)
      {
         g_cooldown_until = GetNowUTC() + InpLongCooldownSec;
         g_consec_losses  = 0;
         PrintFormat("[HFT-XAUUSD] COOLDOWN-LONG: %d consecutive losses -> %ds (15m) pause.", InpLongLossStreak, InpLongCooldownSec);
      }
      else if(g_consec_losses == InpShortLossStreak)
      {
         g_cooldown_until = GetNowUTC() + InpShortCooldownSec;
         PrintFormat("[HFT-XAUUSD] COOLDOWN-SHORT: %d consecutive losses -> %ds (3m) pause.", InpShortLossStreak, InpShortCooldownSec);
      }
   }
   else if(total_pnl > 0.0)
   {
      g_consec_losses = 0;
   }

   ClearActivePosContext();
}

//+------------------------------------------------------------------+
//| Pure In-Memory OnTick() Millisecond Engine (ZERO Disk I/O!)      |
//+------------------------------------------------------------------+
void OnTick()
{
   MqlTick tk;
   if(!SymbolInfoTick(_Symbol, tk)) return;
   if(tk.bid <= 0.0 || tk.ask <= 0.0) return;

   // 1. O(1) Ring Buffer Update (Zero Allocations!)
   PushTickO1(tk.time_msc, tk.bid, tk.ask);
   g_fn_ticks_5m++;

   datetime now_utc = GetNowUTC();
   RollDayIfNeeded(now_utc);

   MqlDateTime dt_utc;
   TimeToStruct(now_utc, dt_utc);
   int utc_tod = dt_utc.hour * 60 + dt_utc.min;
   string sess_label = GetHftSessionName(utc_tod);

   double mid     = 0.5 * (tk.bid + tk.ask);
   double sp_usd  = MathMax(tk.ask - tk.bid, SymbolInfoDouble(_Symbol, SYMBOL_POINT));
   double sp_bps  = (mid > 0.0) ? ((sp_usd / mid) * 10000.0) : 999.0;
   double contract = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 100.0);
   double c_rt    = sp_usd + (InpCommissionPerLotRT / contract);

   ulong pos_ticket = 0; int pos_dir = 0;
   double pos_lots = 0.0, pos_open = 0.0, pos_sl = 0.0, pos_tp = 0.0, pos_profit = 0.0;
   bool has_pos = HasOurPosition(pos_ticket, pos_dir, pos_lots, pos_open, pos_sl, pos_tp, pos_profit);

   // 2. Hard Kill-Switches (2.0% Daily DD, News Shield, 21:45 UTC Rollover Flat)
   double cur_eq = AccountInfoDouble(ACCOUNT_EQUITY);
   if(g_day_start_equity > 0.0 && (cur_eq - g_day_start_equity) <= -InpDailyMaxDDPct * g_day_start_equity)
   {
      if(!g_daily_locked)
      {
         g_daily_locked = true;
         Print("[HFT-XAUUSD] KILL-SWITCH: Daily 2.0% max drawdown hit -> locked until 00:00 UTC.");
      }
      g_last_risk_status = "BLOCKED_BY_DAILY_DD_LOCK";
      if(has_pos) CloseOurPosition(pos_ticket, "DAILY_DD_2PCT_KILLSWITCH");
      return;
   }

   bool in_news     = IsInNewsBlackout(now_utc);
   bool in_rollover = (utc_tod >= InpRolloverFlatMin && utc_tod < InpRolloverEndMin);
   if(has_pos && in_news)     { g_last_risk_status = "BLOCKED_BY_NEWS_BLACKOUT"; CloseOurPosition(pos_ticket, "NEWS_BLACKOUT_FLAT"); return; }
   if(has_pos && in_rollover) { g_last_risk_status = "BLOCKED_BY_ROLLOVER";      CloseOurPosition(pos_ticket, "ROLLOVER_2145_FLAT"); return; }

   // 3. Active Position Management (Lightning BE +0.8R, Tight Trail +1.1R, Scratch Time Exit)
   if(has_pos)
   {
      g_last_risk_status = "IN_POSITION(" + g_pos_engine + ")";
      double mark = (pos_dir == 1) ? tk.bid : tk.ask;
      double sl_dist = (g_pos_init_sl_dist > 1e-6) ? g_pos_init_sl_dist : MathMax(MathAbs(pos_open - pos_sl), 1.0);
      double cur_r   = (pos_dir * (mark - pos_open)) / sl_dist;

      if(cur_r > g_pos_mfe_r) g_pos_mfe_r = cur_r;
      if(cur_r < g_pos_mae_r) g_pos_mae_r = cur_r;
      if(pos_dir == 1 && mark > g_pos_best_fav) g_pos_best_fav = mark;
      if(pos_dir == -1 && (g_pos_best_fav <= 0.0 || mark < g_pos_best_fav)) g_pos_best_fav = mark;

      // Scratch Time Exit (90s Turbo / 180s Standard / 240s Conservative)
      long held_sec = (g_pos_open_utc > 0) ? (long)(now_utc - g_pos_open_utc) : 0;
      if(held_sec >= g_mode_scratch_sec && cur_r < InpScratchMinR)
      {
         CloseOurPosition(pos_ticket, "SCRATCH_TIME_EXIT");
         return;
      }

      // Compute candidate SL (BE at +0.8R, Tight Tick Trail at +1.1R)
      double cand_sl = 0.0;
      string mod_tag = "";
      if(cur_r >= InpTrailStartR)
      {
         g_pos_trail_active = true;
         g_pos_be_done      = true;
         cand_sl = NormalizeDouble(g_pos_best_fav - pos_dir * (InpTrailPullbackR * sl_dist), _Digits);
         mod_tag = "TIGHT_TICK_TRAIL";
      }
      else if(cur_r >= InpBeTriggerR && !g_pos_be_done)
      {
         double be_buf = MathMax(g_pos_c_rt_entry, c_rt);
         cand_sl = NormalizeDouble(pos_open + pos_dir * be_buf, _Digits);
         mod_tag = "LIGHTNING_BE";
      }

      if(cand_sl > 0.0)
      {
         double stops_min = (double)SymbolInfoInteger(_Symbol, SYMBOL_TRADE_STOPS_LEVEL) * SymbolInfoDouble(_Symbol, SYMBOL_POINT);
         bool improves = (pos_dir == 1) ? (cand_sl > pos_sl + InpSlModMinDeltaUsd) : (pos_sl <= 0.0 || cand_sl < pos_sl - InpSlModMinDeltaUsd);
         bool valid_dist = (pos_dir == 1) ? ((tk.bid - cand_sl) > (stops_min + SymbolInfoDouble(_Symbol, SYMBOL_POINT)))
                                          : ((cand_sl - tk.ask) > (stops_min + SymbolInfoDouble(_Symbol, SYMBOL_POINT)));
         ulong now_ms = GetTickCount64();
         if(improves && valid_dist && (now_ms - g_last_mod_ms) >= (ulong)InpSlModMinIntervalMs)
         {
            if(g_trade.PositionModify(pos_ticket, cand_sl, pos_tp))
            {
               g_last_mod_ms = now_ms;
               if(mod_tag == "LIGHTNING_BE") g_pos_be_done = true;
               g_pos_last_exit_rsn = mod_tag;
               g_pos_ctx_dirty = true;
            }
         }
      }
      return;
   }

   // Guard against duplicate in-flight async order
   if(g_pending_order)
   {
      if((GetTickCount64() - g_last_order_ms) > 5000) g_pending_order = false;
      else return;
   }

   // 4. Compute O(1)-Bounded Microstructure Metrics from Static Buffers
   long cur_sec = tk.time_msc / 1000;
   long warmup_sec = (tk.time_msc - g_first_tick_msc) / 1000;
   if(warmup_sec < 20 || g_tick_count < 15)
   {
      g_last_risk_status = "WARMING_UP_TICKS";
      return;
   }

   // Scan 180 static 1-second buckets: 3m baseline TPS, 60s MicroATR, 3m Tick-VWAP & Sigma
   long   total_ticks_180s = 0;
   double v_sum_p = 0.0, v_sum_p2 = 0.0;
   double hi_60s = -1e9, lo_60s = 1e9;
   double hi_15s = -1e9, lo_15s = 1e9;
   double px_15s_ago = mid;
   long   oldest_15s_ep = cur_sec + 1;

   for(int i = 0; i < SEC_RING_SIZE; i++)
   {
      long ep = g_sec[i].sec_epoch;
      if(ep <= 0) continue;
      long age = cur_sec - ep;
      if(age < 0 || age >= SEC_RING_SIZE) continue;

      total_ticks_180s += g_sec[i].count;
      v_sum_p  += g_sec[i].sum_p;
      v_sum_p2 += g_sec[i].sum_p2;

      if(age < 60)
      {
         if(g_sec[i].hi > hi_60s) hi_60s = g_sec[i].hi;
         if(g_sec[i].lo < lo_60s) lo_60s = g_sec[i].lo;
      }
      if(age <= 15)
      {
         if(g_sec[i].hi > hi_15s) hi_15s = g_sec[i].hi;
         if(g_sec[i].lo < lo_15s) lo_15s = g_sec[i].lo;
         if(ep < oldest_15s_ep && g_sec[i].count > 0)
         {
            oldest_15s_ep = ep;
            px_15s_ago = g_vwap_ref_price + (g_sec[i].sum_p / (double)g_sec[i].count);
         }
      }
   }

   double span_base_sec = (double)MathMin(MathMax(warmup_sec, (long)20), (long)180);
   double base_tps = (double)total_ticks_180s / span_base_sec;
   double tick_vwap = (total_ticks_180s > 0) ? (g_vwap_ref_price + (v_sum_p / (double)total_ticks_180s)) : mid;
   double mean_dx   = (total_ticks_180s > 0) ? (v_sum_p / (double)total_ticks_180s) : 0.0;
   double var_dx    = (total_ticks_180s > 1) ? MathMax((v_sum_p2 / (double)total_ticks_180s) - mean_dx * mean_dx, 0.0) : 0.0;
   double sigma_tick = MathSqrt(var_dx);
   double micro_atr60 = (hi_60s > lo_60s) ? (hi_60s - lo_60s) : (0.35 * g_cached_atr1m);
   micro_atr60 = MathMax(micro_atr60, 0.35 * g_cached_atr1m);

   // Scan latest ticks in 600-tick ring buffer for 8s velocity/OFI, 30s micro H/L, and last 4 ticks
   int    ticks_8s = 0, up_8s = 0, dn_8s = 0;
   double sum_delta_8s = 0.0;
   double prev30_hi = -1e9, prev30_lo = 1e9;
   int    prev30_cnt = 0;
   int    last4_dirs[4] = {0, 0, 0, 0};
   double last4_delta_sum = 0.0;
   int    last4_collected = 0;

   for(int k = 0; k < g_tick_count; k++)
   {
      int idx = (g_tick_head - 1 - k + TICK_RING_SIZE) % TICK_RING_SIZE;
      long age_ms = tk.time_msc - g_ticks[idx].time_msc;
      if(age_ms > 30000) break;

      if(last4_collected < 4)
      {
         last4_dirs[last4_collected] = g_ticks[idx].dir;
         last4_delta_sum += g_ticks[idx].delta;
         last4_collected++;
      }
      if(age_ms <= 8000)
      {
         ticks_8s++;
         if(g_ticks[idx].dir > 0) up_8s++;
         else if(g_ticks[idx].dir < 0) dn_8s++;
         sum_delta_8s += g_ticks[idx].delta;
      }
      // Prior 30s range strictly before latest 1s (causal breakout reference!)
      if(age_ms >= 1000 && age_ms <= 30000)
      {
         if(g_ticks[idx].mid > prev30_hi) prev30_hi = g_ticks[idx].mid;
         if(g_ticks[idx].mid < prev30_lo) prev30_lo = g_ticks[idx].mid;
         prev30_cnt++;
      }
   }

   double tps_8s    = (double)ticks_8s / 8.0;
   double vel_ratio = tps_8s / MathMax(base_tps, 0.05);
   int    active_8s = up_8s + dn_8s;
   double ofi_dom   = (active_8s > 0) ? ((double)MathMax(up_8s, dn_8s) / (double)active_8s) : 0.0;
   int    ofi_dir   = (up_8s > dn_8s) ? 1 : ((dn_8s > up_8s) ? -1 : 0);
   double signed_ofi_proxy = (active_8s > 0) ? (((double)(up_8s - dn_8s) / (double)active_8s) * 2.5) : 0.0;

   // Compute dynamic cost-covered SL & TP space
   double sl_dist_base = MathMax(InpSlMicroAtrMult * micro_atr60, InpSlCostMult * c_rt);
   double tp_dist_base = MathMax(InpTpSlMult * sl_dist_base, InpTpCostMult * c_rt);

   // Cache telemetry values for OnTimer()
   g_last_tps_8s      = tps_8s;
   g_last_base_tps    = base_tps;
   g_last_vel_ratio   = vel_ratio;
   g_last_ofi_ratio   = signed_ofi_proxy;
   g_last_micro_atr60 = micro_atr60;
   g_last_c_rt        = c_rt;
   g_last_min_sl      = sl_dist_base;
   g_last_min_tp      = tp_dist_base;
   g_last_tick_vwap   = tick_vwap;
   g_last_tick_sigma  = sigma_tick;

   g_fn_eval_count++;

   // 5. Gate Checks: Daily Lock / Cooldown / Max Trades / News / Rollover
   if(g_daily_locked)                      { g_last_risk_status = "BLOCKED_BY_DAILY_DD_LOCK"; return; }
   if(now_utc < g_cooldown_until)          { g_last_risk_status = "BLOCKED_BY_COOLDOWN"; g_fn_blk_cooldown++; return; }
   if(g_daily_trades >= InpMaxTradesPerDay){ g_last_risk_status = "BLOCKED_BY_MAX_TRADES_DAY"; return; }
   if(in_news)                             { g_last_risk_status = "BLOCKED_BY_NEWS_BLACKOUT"; return; }
   if(in_rollover)                         { g_last_risk_status = "BLOCKED_BY_ROLLOVER"; return; }

   // Spread Gate (Strict on LIVE; optional proportional Demo .std allowance on DEMO ONLY!)
   double strict_cap_bps = (g_ml_loaded && g_ml_max_spread_bps > 0.0) ? MathMin(InpMaxSpreadBps, g_ml_max_spread_bps) : InpMaxSpreadBps;
   bool   using_std_demo = false;
   if(sp_bps > strict_cap_bps + 1e-9)
   {
      if(g_is_demo_account && InpAllowStdDemoSpread && sp_bps <= InpStdDemoMaxSpreadBps)
      {
         using_std_demo = true;
         if(!g_std_warn_logged)
         {
            g_std_warn_logged = true;
            PrintFormat("[HFT-XAUUSD] DEMO .std HIGH-SPREAD MODE: spread=%.2f bps ($%.2f) > %.2f bps -> auto-widening MinSL=$%.2f MinTP=$%.2f (DEMO ONLY; Live strictly locked).",
                        sp_bps, sp_usd, strict_cap_bps, sl_dist_base, tp_dist_base);
         }
      }
      else
      {
         g_last_risk_status = "BLOCKED_BY_SPREAD";
         g_fn_blk_spread++;
         return;
      }
   }
   g_fn_passed_spread++;
   g_fn_passed_regime++;
   g_last_risk_status = using_std_demo ? "OK_DEMO_STD_SPREAD" : "OK";

   // Anti-Spam Order Interval Check (min 3s between sends)
   ulong now_ms = GetTickCount64();
   if(g_last_order_ms > 0 && (now_ms - g_last_order_ms) < (ulong)InpOrderMinIntervalMs)
   {
      g_fn_blk_antispam++;
      return;
   }

   // 6. Evaluate 3 High-Frequency Microstructure Sub-Engines
   int    sig_dir     = 0;
   string sig_engine  = "";
   double sig_sl_dist = sl_dist_base;
   double sig_tp_dist = tp_dist_base;

   // --- Engine H1: Tick-Velocity Impulse + Tick-OFI ---
   if(InpEnableEngineH1 && ticks_8s >= g_h1_min_ticks_8s && active_8s >= 4 && prev30_cnt >= 5)
   {
      if(vel_ratio >= g_h1_vel_ratio && ofi_dom >= g_h1_ofi_thresh)
      {
         if(ofi_dir == 1 && sum_delta_8s > 0.0 && mid > prev30_hi)
         {
            sig_dir = 1; sig_engine = "H1_TickVelocity"; g_fn_sig_h1++;
         }
         else if(ofi_dir == -1 && sum_delta_8s < 0.0 && mid < prev30_lo)
         {
            sig_dir = -1; sig_engine = "H1_TickVelocity"; g_fn_sig_h1++;
         }
      }
   }

   // --- Engine H2: 15s-60s Micro-Squeeze Breakout ---
   if(sig_dir == 0 && InpEnableEngineH2 && g_prev_box_id > 0 && g_prev_box_id != g_last_h2_box_id && g_box45_count >= 4)
   {
      double med_box = ComputeMedianBox45Range();
      if(med_box > 0.0 && g_prev_box_w > 0.0 && g_prev_box_w <= g_h2_squeeze_ratio * med_box)
      {
         double brk_buf = MathMax(0.10 * g_prev_box_w, 0.05);
         if(vel_ratio >= g_h2_vel_ratio && ofi_dom >= g_h2_mom_thresh)
         {
            if(ofi_dir == 1 && mid > (g_prev_box_hi + brk_buf))
            {
               sig_dir = 1; sig_engine = "H2_MicroSqueeze"; g_fn_sig_h2++;
            }
            else if(ofi_dir == -1 && mid < (g_prev_box_lo - brk_buf))
            {
               sig_dir = -1; sig_engine = "H2_MicroSqueeze"; g_fn_sig_h2++;
            }
         }
      }
   }

   // --- Engine H3: 3-Minute Tick-VWAP Snapback ---
   if(sig_dir == 0 && InpEnableEngineH3 && warmup_sec >= 60 && sigma_tick >= MathMax(0.25, sp_usd) && last4_collected >= g_h3_rev_ticks)
   {
      double up_ext_z = (hi_15s - tick_vwap) / sigma_tick;
      double dn_ext_z = (tick_vwap - lo_15s) / sigma_tick;
      double rapid_up = (hi_15s - px_15s_ago) / sigma_tick;
      double rapid_dn = (px_15s_ago - lo_15s) / sigma_tick;

      // Count reversal ticks among the latest g_h3_rev_ticks ticks
      int rev_dn = 0, rev_up = 0;
      for(int j = 0; j < g_h3_rev_ticks; j++)
      {
         if(last4_dirs[j] < 0) rev_dn++;
         if(last4_dirs[j] > 0) rev_up++;
      }

      if(up_ext_z >= g_h3_sigma_mult && rapid_up >= 1.0 && mid < hi_15s && mid > tick_vwap
         && last4_dirs[0] < 0 && rev_dn >= (g_h3_rev_ticks - 1) && last4_delta_sum < 0.0)
      {
         double dist_to_vwap = mid - tick_vwap;
         if(dist_to_vwap >= InpMinCostRR * c_rt)
         {
            sig_dir = -1; sig_engine = "H3_TickVwapSnap";
            sig_tp_dist = MathMax(dist_to_vwap, tp_dist_base);
            g_fn_sig_h3++;
         }
         else
         {
            g_fn_blk_cost_rr++;
         }
      }
      else if(dn_ext_z >= g_h3_sigma_mult && rapid_dn >= 1.0 && mid > lo_15s && mid < tick_vwap
              && last4_dirs[0] > 0 && rev_up >= (g_h3_rev_ticks - 1) && last4_delta_sum > 0.0)
      {
         double dist_to_vwap = tick_vwap - mid;
         if(dist_to_vwap >= InpMinCostRR * c_rt)
         {
            sig_dir = 1; sig_engine = "H3_TickVwapSnap";
            sig_tp_dist = MathMax(dist_to_vwap, tp_dist_base);
            g_fn_sig_h3++;
         }
         else
         {
            g_fn_blk_cost_rr++;
         }
      }
   }

   if(sig_dir == 0) return;

   // 7. Cost R:R Guard (Expected target must cover >= 2.2 * C_rt!)
   if(sig_tp_dist < InpMinCostRR * c_rt)
   {
      g_fn_blk_cost_rr++;
      return;
   }

   // Ensure broker minimum stops distance
   double stops_min = (double)SymbolInfoInteger(_Symbol, SYMBOL_TRADE_STOPS_LEVEL) * SymbolInfoDouble(_Symbol, SYMBOL_POINT);
   sig_sl_dist = MathMax(sig_sl_dist, stops_min + sp_usd + 0.10);
   sig_tp_dist = MathMax(sig_tp_dist, MathMax(InpTpSlMult * sig_sl_dist, InpTpCostMult * c_rt));

   // 8. Native ML Meta-Labeling Gate
   int h4_bias = (g_cached_h4_ema > 0.0) ? ((mid > g_cached_h4_ema) ? 1 : -1) : 0;
   double vwap_dist_atr = (g_cached_atr1m > 1e-6) ? ((mid - tick_vwap) / g_cached_atr1m) : 0.0;
   if(!CheckMlGate(sig_engine, sig_dir, sp_bps, h4_bias, vwap_dist_atr, signed_ofi_proxy, vel_ratio, sess_label))
   {
      g_fn_blk_ml++;
      return;
   }

   // 9. Micro Lot Sizing & Low-Latency Order Execution
   double lots = ComputeHftLots(sig_sl_dist);
   if(lots <= 0.0) return;

   double ref_px = (sig_dir == 1) ? tk.ask : tk.bid;
   double sl_px  = NormalizeDouble(ref_px - sig_dir * sig_sl_dist, _Digits);
   double tp_px  = NormalizeDouble(ref_px + sig_dir * sig_tp_dist, _Digits);
   string cmt    = "HFT_" + sig_engine;

   g_pending_send_us = GetMicrosecondCount();
   bool ok = (sig_dir == 1) ? g_trade.Buy(lots, _Symbol, ref_px, sl_px, tp_px, cmt)
                            : g_trade.Sell(lots, _Symbol, ref_px, sl_px, tp_px, cmt);
   double sync_lat_ms = (double)(GetMicrosecondCount() - g_pending_send_us) / 1000.0;

   if(ok)
   {
      g_last_order_ms     = now_ms;
      g_daily_trades++;
      g_fn_orders_sent++;
      if(sig_engine == "H2_MicroSqueeze") g_last_h2_box_id = g_prev_box_id;
      g_pending_order     = InpUseAsyncOrders;
      if(!InpUseAsyncOrders) g_pending_send_us = 0;

      double fill_px = (g_trade.ResultPrice() > 0.0) ? g_trade.ResultPrice() : ref_px;
      g_pos_ticket        = g_trade.ResultOrder();
      g_pos_engine        = sig_engine;
      g_pos_direction     = sig_dir;
      g_pos_init_lots     = lots;
      g_pos_entry_price   = fill_px;
      g_pos_init_sl       = sl_px;
      g_pos_init_tp       = tp_px;
      g_pos_init_sl_dist  = sig_sl_dist;
      g_pos_best_fav      = fill_px;
      g_pos_risk_usd      = sig_sl_dist * lots * contract;
      g_pos_c_rt_entry    = c_rt;
      g_pos_be_done       = false;
      g_pos_trail_active  = false;
      g_pos_open_utc      = now_utc;
      g_pos_open_msc      = tk.time_msc;
      g_pos_spread_in_bps = sp_bps;
      g_pos_slippage_usd  = sig_dir * (fill_px - ref_px);
      g_pos_h4_bias       = h4_bias;
      g_pos_vwap_dist_atr = vwap_dist_atr;
      g_pos_ofi_z         = signed_ofi_proxy;
      g_pos_atr1m         = g_cached_atr1m;
      g_pos_vol_ratio     = vel_ratio;
      g_pos_session       = sess_label;
      g_pos_mfe_r         = 0.0;
      g_pos_mae_r         = 0.0;
      g_pos_exec_lat_ms   = sync_lat_ms;
      g_pos_vel_ratio     = vel_ratio;
      g_pos_last_exit_rsn = "SERVER_SL_OR_TP";
      g_pos_ctx_dirty     = true; // Flushed in OnTimer() — ZERO disk I/O in OnTick!

      PrintFormat("[HFT-XAUUSD] ENTRY %s | %s Dir=%+d Lots=%.2f Fill=%.2f SL=%.2f (dist=$%.2f) TP=%.2f (dist=$%.2f) | C_rt=$%.2f | Vel=%.2fx | Lat=%.1fms",
                  sig_engine, _Symbol, sig_dir, lots, fill_px, sl_px, sig_sl_dist, tp_px, sig_tp_dist, c_rt, vel_ratio, sync_lat_ms);
   }
   else
   {
      g_last_order_ms = now_ms; // Respect anti-spam even on broker reject!
      g_pending_send_us = 0;
      g_pending_order = false;
      PrintFormat("[HFT-XAUUSD] Order rejected (%s Dir=%+d) | retcode=%u (%s)",
                  sig_engine, sig_dir, g_trade.ResultRetcode(), g_trade.ResultRetcodeDescription());
   }
}
//+------------------------------------------------------------------+
