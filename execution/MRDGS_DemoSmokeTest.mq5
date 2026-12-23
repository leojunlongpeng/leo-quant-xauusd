//+------------------------------------------------------------------+
//|                                          MRDGS_DemoSmokeTest.mq5 |
//|   ONE-SHOT DEMO-ONLY CONNECTIVITY TEST (0.01 lot Open -> Close)  |
//|   Strictly blocked on REAL accounts. Distinct Magic=20261299.    |
//+------------------------------------------------------------------+
#property copyright "xauusd leo"
#property version   "1.00"
#property script_show_inputs false

#include <Trade\Trade.mqh>

#define SMOKE_MAGIC 20261299

void OnStart()
{
   // Wait up to 30s for MT5 terminal to finish broker authorization on startup
   int waited = 0;
   while((!TerminalInfoInteger(TERMINAL_CONNECTED) || AccountInfoInteger(ACCOUNT_LOGIN) == 0) && waited < 30000 && !IsStopped())
   {
      Sleep(500);
      waited += 500;
   }
   if(!TerminalInfoInteger(TERMINAL_CONNECTED) || AccountInfoInteger(ACCOUNT_LOGIN) == 0)
   {
      Print("[MR-DGS SMOKE] ABORT: Timed out waiting for broker connection.");
      return;
   }
   Sleep(1500); // Allow symbol quote & permissions to finish syncing

   long mode = AccountInfoInteger(ACCOUNT_TRADE_MODE);
   if(mode != ACCOUNT_TRADE_MODE_DEMO)
   {
      Print("[MR-DGS SMOKE] SAFETY ABORT: Account is NOT DEMO! Refusing to place test order.");
      return;
   }

   if(!TerminalInfoInteger(TERMINAL_TRADE_ALLOWED) || !MQLInfoInteger(MQL_TRADE_ALLOWED))
   {
      Print("[MR-DGS SMOKE] ABORT: Algo Trading is disabled.");
      return;
   }

   double ask = SymbolInfoDouble(_Symbol, SYMBOL_ASK);
   double bid = SymbolInfoDouble(_Symbol, SYMBOL_BID);
   double mid = 0.5 * (ask + bid);
   if(mid <= 0.0)
   {
      Print("[MR-DGS SMOKE] ABORT: No valid quote for ", _Symbol);
      return;
   }
   double sp_usd = ask - bid;
   double sp_bps = (sp_usd / mid) * 10000.0;
   if(sp_bps > 2.5)
   {
      PrintFormat("[MR-DGS SMOKE] ABORT: Spread %.2f bps ($%.2f) too wide for smoke test.", sp_bps, sp_usd);
      return;
   }

   CTrade trade;
   trade.SetExpertMagicNumber(SMOKE_MAGIC);
   trade.SetDeviationInPoints(30);
   trade.SetTypeFillingBySymbol(_Symbol);

   double vol = MathMax(SymbolInfoDouble(_Symbol, SYMBOL_VOLUME_MIN), 0.01);
   double sl  = NormalizeDouble(ask - 5.00, _Digits);
   double tp  = NormalizeDouble(ask + 10.00, _Digits);

   PrintFormat("[MR-DGS SMOKE] Submitting DEMO test BUY | Login=%I64d | Symbol=%s | Vol=%.2f | Ask=%.2f | Bid=%.2f | Spread=$%.2f (%.2f bps) | SL=%.2f | TP=%.2f",
               AccountInfoInteger(ACCOUNT_LOGIN), _Symbol, vol, ask, bid, sp_usd, sp_bps, sl, tp);

   if(!trade.Buy(vol, _Symbol, ask, sl, tp, "MRDGS_SMOKE_TEST"))
   {
      PrintFormat("[MR-DGS SMOKE] BUY FAILED | retcode=%u | desc=%s", trade.ResultRetcode(), trade.ResultRetcodeDescription());
      return;
   }

   ulong deal_in  = trade.ResultDeal();
   ulong order_in = trade.ResultOrder();
   double fill_in = trade.ResultPrice();
   PrintFormat("[MR-DGS SMOKE] OPENED OK | Order=#%I64u | Deal=#%I64u | Fill=%.2f | Slippage=$%.3f",
               order_in, deal_in, fill_in, fill_in - ask);

   Sleep(3000);

   // Close exact opened smoke-test position so account returns flat cleanly
   bool closed = false;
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
         PrintFormat("[MR-DGS SMOKE] CLOSED OK | Ticket=#%I64u | Deal=#%I64u | CloseFill=%.2f | BidRef=%.2f | NetSpreadTestPnL≈$%.2f",
                     ticket, trade.ResultDeal(), fill_out, bid_now, (fill_out - fill_in) * vol * SymbolInfoDouble(_Symbol, SYMBOL_TRADE_CONTRACT_SIZE));
         closed = true;
      }
      else
      {
         PrintFormat("[MR-DGS SMOKE] CLOSE FAILED | Ticket=#%I64u | retcode=%u | desc=%s",
                     ticket, trade.ResultRetcode(), trade.ResultRetcodeDescription());
      }
   }
   if(!closed)
      Print("[MR-DGS SMOKE] WARNING: No open SMOKE_MAGIC position found to close.");
}
