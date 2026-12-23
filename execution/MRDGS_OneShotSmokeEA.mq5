//+------------------------------------------------------------------+
//|                                         MRDGS_OneShotSmokeEA.mq5 |
//|   ONE-SHOT DEMO-ONLY SMOKE TEST EA (0.01 lot Open -> 3s -> Close)|
//|   Uses MQL5/Files/mrdgs_smoke_done.flag so it runs ONCE max.     |
//+------------------------------------------------------------------+
#property copyright "xauusd leo"
#property version   "1.00"

#include <Trade\Trade.mqh>
#define SMOKE_MAGIC 20261299
#define DONE_FLAG   "mrdgs_smoke_done.flag"

bool g_done = false;

int OnInit()
{
   if(FileIsExist(DONE_FLAG))
   {
      Print("[MR-DGS SMOKE] Guard flag exists; skipping duplicate run.");
      g_done = true;
      return INIT_SUCCEEDED;
   }
   EventSetTimer(1);
   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason) { EventKillTimer(); }

void TryRunSmokeTest()
{
   if(g_done) return;
   if(!TerminalInfoInteger(TERMINAL_CONNECTED)) return;
   if(AccountInfoInteger(ACCOUNT_LOGIN) == 0) return;
   if(!TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) || !MQLInfoInteger(MQL_TRADE_ALLOWED)) return;

   long mode = AccountInfoInteger(ACCOUNT_TRADE_MODE);
   if(mode != ACCOUNT_TRADE_MODE_DEMO)
   {
      Print("[MR-DGS SMOKE] SAFETY ABORT: Account is NOT DEMO!");
      g_done = true;
      return;
   }

   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   if(mid <= 0.0) return;

   double sp_usd = ask - bid;
   double sp_bps = (sp_usd / mid) * 10000.0;
   if(sp_bps > 2.5)
   {
      PrintFormat("[MR-DGS SMOKE] Waiting: spread %.2f bps ($%.2f) > 2.5 bps", sp_bps, sp_usd);
      return;
   }

   // Set persistent flag BEFORE submitting so retries/restarts can NEVER duplicate
   g_done = true;
   int fh = FileOpen(DONE_FLAG, FILE_WRITE | FILE_TXT);
   if(fh != INVALID_HANDLE) { FileWriteString(fh, TimeToString(TimeGMT(), TIME_DATE | TIME_SECONDS)); FileClose(fh); }

   CTrade trade;
   trade.SetExpertMagicNumber(SMOKE_MAGIC);
   trade.SetDeviationInPoints(30);
   trade.SetTypeFillingBySymbol(_Symbol);

   double vol = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN), 0.01);
   double sl  = NormalizeDouble(ask - 5.00, _Digits);
   double tp  = NormalizeDouble(ask + 10.00, _Digits);

   PrintFormat("[MR-DGS SMOKE] Submitting DEMO BUY | Login=%I64d | Symbol=%s | Vol=%.2f | Ask=%.2f | Bid=%.2f | Spread=$%.2f (%.2f bps) | SL=%.2f | TP=%.2f",
               AccountInfoInteger(ACCOUNT_LOGIN), _Symbol, vol, ask, bid, sp_usd, sp_bps, sl, tp);

   if(!trade.Buy(vol, _Symbol, ask, sl, tp, "MRDGS_SMOKE_TEST"))
   {
      PrintFormat("[MR-DGS SMOKE] BUY FAILED | retcode=%u | desc=%s", trade.ResultRetcode(), trade.ResultRetcodeDescription());
      return;
   }

   ulong order_in = trade.ResultOrder();
   ulong deal_in  = trade.ResultDeal();
   double fill_in = trade.ResultPrice();
   PrintFormat("[MR-DGS SMOKE] OPENED OK | Order=#%I64u | Deal=#%I64u | Fill=%.2f | Slippage=$%.3f",
               order_in, deal_in, fill_in, fill_in - ask);

   Sleep(3000);

   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong ticket = PositionGetTicket(i);
      if(ticket == 0) continue;
      if(PositionGetString(POSITION_SYMBOL) != _Symbol) continue;
      if((ulong)PositionGetInteger(POSITION_MAGIC) != SMOKE_MAGIC) continue;
      double bid_now = SymbolInfoDouble(_Symbol, SYMBOL_BID);
      if(trade.PositionClose(ticket))
      {
         double fill_out = trade.ResultPrice();
         double contract = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE), 100.0);
         PrintFormat("[MR-DGS SMOKE] CLOSED OK | Ticket=#%I64u | Deal=#%I64u | CloseFill=%.2f | BidRef=%.2f | GrossPnL=$%.2f",
                     ticket, trade.ResultDeal(), fill_out, bid_now, (fill_out - fill_in) * vol * contract);
      }
      else
      {
         PrintFormat("[MR-DGS SMOKE] CLOSE FAILED | Ticket=#%I64u | retcode=%u | desc=%s",
                     ticket, trade.ResultRetcode(), trade.ResultRetcodeDescription());
      }
   }
}

void OnTick()  { TryRunSmokeTest(); }
void OnTimer() { TryRunSmokeTest(); }
