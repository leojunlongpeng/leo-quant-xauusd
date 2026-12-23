"""Causal Python Reference Engine & Offline Verifier for XAUUSD Tick-Driven HFT Scalper v2.0.

Mirrors the exact in-memory O(1) ring-buffer architecture of `execution/HFT_XAUUSD_Scalper.mq5`:
  - 600-tick ring buffer + 180s rolling 1-second buckets + 20 x 45s micro-box median buffer
  - Three all-session microstructure engines:
      * H1_TickVelocity : 8s tick-velocity burst vs 3m baseline + directional Tick-OFI + 30s breakout
      * H2_MicroSqueeze : 45s compressed box (<55% of 15m median) + momentum breakout
      * H3_TickVwapSnap : 3m Tick-VWAP rapid 15s spike (>2.2 sigma) + reversal exhaustion ticks
  - Cost-covered dynamic SL/TP (C_rt = spread + commission/oz), Demo-only `.std` spread override
  - Lightning BE (+0.8R), Tight Tick Trail (+1.1R / 0.45R pullback), Scratch Time Exit (90s/180s/240s)
  - Anti-spam throttles (3s min order interval, $0.15 & 1s SL modify throttle)
  - Hard risk guards: 0.10% micro risk, 120 trades/day, 3-loss/3m & 5-loss/15m cooldown, 2.0% daily DD, 21:45-22:15 UTC flat.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import IntEnum
from math import floor, sqrt
from typing import Optional


class HftMode(IntEnum):
    MODE_CONSERVATIVE = 0
    MODE_STANDARD = 1
    MODE_TURBO_DEMO = 2


@dataclass(frozen=True)
class ModePresets:
    name: str
    h1_vel_ratio: float
    h1_min_ticks_8s: int
    h1_ofi_thresh: float
    h2_squeeze_ratio: float
    h2_vel_ratio: float
    h2_mom_thresh: float
    h3_sigma_mult: float
    h3_rev_ticks: int
    scratch_sec: int


MODE_PRESETS: dict[HftMode, ModePresets] = {
    HftMode.MODE_CONSERVATIVE: ModePresets(
        name="MODE_CONSERVATIVE",
        h1_vel_ratio=2.20,
        h1_min_ticks_8s=10,
        h1_ofi_thresh=0.74,
        h2_squeeze_ratio=0.48,
        h2_vel_ratio=1.50,
        h2_mom_thresh=0.66,
        h3_sigma_mult=2.50,
        h3_rev_ticks=4,
        scratch_sec=240,
    ),
    HftMode.MODE_STANDARD: ModePresets(
        name="MODE_STANDARD",
        h1_vel_ratio=1.80,
        h1_min_ticks_8s=8,
        h1_ofi_thresh=0.68,
        h2_squeeze_ratio=0.55,
        h2_vel_ratio=1.30,
        h2_mom_thresh=0.60,
        h3_sigma_mult=2.20,
        h3_rev_ticks=4,
        scratch_sec=180,
    ),
    HftMode.MODE_TURBO_DEMO: ModePresets(
        name="MODE_TURBO_DEMO",
        h1_vel_ratio=1.40,
        h1_min_ticks_8s=6,
        h1_ofi_thresh=0.60,
        h2_squeeze_ratio=0.65,
        h2_vel_ratio=1.15,
        h2_mom_thresh=0.55,
        h3_sigma_mult=1.85,
        h3_rev_ticks=3,
        scratch_sec=90,
    ),
}


@dataclass
class HftConfig:
    mode: HftMode = HftMode.MODE_STANDARD
    is_demo: bool = True
    demo_only_safety: bool = True
    risk_pct: float = 0.0010
    max_lots_cap: float = 2.00
    contract_size: float = 100.0
    commission_per_lot_rt: float = 7.0
    max_spread_bps: float = 1.20
    allow_std_demo_spread: bool = True
    std_demo_max_spread_bps: float = 4.50
    sl_micro_atr_mult: float = 1.40
    sl_cost_mult: float = 2.00
    tp_sl_mult: float = 1.80
    tp_cost_mult: float = 2.50
    min_cost_rr: float = 2.20
    be_trigger_r: float = 0.80
    trail_start_r: float = 1.10
    trail_pullback_r: float = 0.45
    scratch_min_r: float = 0.25
    max_trades_per_day: int = 120
    daily_max_dd_pct: float = 0.0200
    short_loss_streak: int = 3
    short_cooldown_sec: int = 180
    long_loss_streak: int = 5
    long_cooldown_sec: int = 900
    order_min_interval_ms: int = 3000
    sl_mod_min_interval_ms: int = 1000
    sl_mod_min_delta_usd: float = 0.15
    rollover_flat_min: int = 1305  # 21:45 UTC
    rollover_end_min: int = 1335   # 22:15 UTC
    enable_h1: bool = True
    enable_h2: bool = True
    enable_h3: bool = True
    fallback_atr1m: float = 1.00
    news_blackout_epochs: tuple[int, ...] = ()
    news_before_sec: int = 900
    news_after_sec: int = 300


@dataclass
class TickRec:
    time_msc: int
    bid: float
    ask: float
    mid: float
    spread: float
    delta: float
    direction: int


@dataclass
class SecBucket:
    sec_epoch: int = -1
    count: int = 0
    hi: float = 0.0
    lo: float = 1e9
    sum_p: float = 0.0
    sum_p2: float = 0.0


@dataclass
class HftPosition:
    engine: str
    direction: int
    lots: float
    entry_price: float
    sl_price: float
    tp_price: float
    init_sl_dist: float
    c_rt_entry: float
    open_time_msc: int
    best_fav: float
    be_done: bool = False
    trail_active: bool = False
    mfe_r: float = 0.0
    mae_r: float = 0.0
    vel_ratio: float = 0.0
    spread_entry_bps: float = 0.0


@dataclass
class ClosedHftTrade:
    engine: str
    direction: int
    lots: float
    entry_price: float
    exit_price: float
    open_time_msc: int
    close_time_msc: int
    hold_seconds: float
    pnl_usd: float
    r_multiple: float
    mfe_r: float
    mae_r: float
    exit_reason: str
    vel_ratio: float
    spread_entry_bps: float


class HftTickEngine:
    """Strictly causal O(1) tick-driven HFT engine matching `HFT_XAUUSD_Scalper.mq5`."""

    TICK_RING_SIZE = 600
    SEC_RING_SIZE = 180
    BOX45_RING_SIZE = 20

    def __init__(self, cfg: Optional[HftConfig] = None, initial_equity: float = 100_000.0) -> None:
        self.cfg = cfg or HftConfig()
        self.preset = MODE_PRESETS[self.cfg.mode]
        self.equity = float(initial_equity)
        self.day_start_equity = float(initial_equity)
        self.current_utc_day = -1

        # Fixed-size O(1) buffers
        self._ticks: list[Optional[TickRec]] = [None] * self.TICK_RING_SIZE
        self._tick_head = 0
        self._tick_count = 0
        self._prev_mid = 0.0
        self._first_tick_msc = 0
        self._vwap_ref = 0.0

        self._sec: list[SecBucket] = [SecBucket() for _ in range(self.SEC_RING_SIZE)]

        self._box45_rng: list[float] = [0.0] * self.BOX45_RING_SIZE
        self._box45_head = 0
        self._box45_count = 0
        self._cur_box_id = -1
        self._cur_box_hi = 0.0
        self._cur_box_lo = 1e9
        self._prev_box_hi = 0.0
        self._prev_box_lo = 0.0
        self._prev_box_w = 0.0
        self._prev_box_id = -1
        self._last_h2_box_id = -1

        # Risk / Anti-spam / Funnel state
        self.daily_trades = 0
        self.daily_locked = False
        self.consec_losses = 0
        self.cooldown_until_sec = 0
        self.last_order_msc = 0
        self.last_sl_mod_msc = 0
        self.position: Optional[HftPosition] = None
        self.closed_trades: list[ClosedHftTrade] = []
        self.sl_modify_count = 0
        self.funnel: dict[str, int] = {
            "ticks": 0,
            "eval_count": 0,
            "passed_spread": 0,
            "signals_h1": 0,
            "signals_h2": 0,
            "signals_h3": 0,
            "blocked_spread": 0,
            "blocked_cost_rr": 0,
            "blocked_cooldown": 0,
            "blocked_antispam": 0,
            "orders_sent": 0,
        }
        self.last_risk_status = "WARMING_UP_TICKS"

    @property
    def tick_count(self) -> int:
        return self._tick_count

    def _roll_day_if_needed(self, sec_epoch: int) -> None:
        dt = datetime.fromtimestamp(sec_epoch, tz=timezone.utc)
        day_key = dt.year * 10000 + dt.month * 100 + dt.day
        if day_key != self.current_utc_day:
            self.current_utc_day = day_key
            self.day_start_equity = self.equity
            self.daily_trades = 0
            self.daily_locked = False
            self.consec_losses = 0
            self.cooldown_until_sec = 0

    def _in_news_blackout(self, sec_epoch: int) -> bool:
        for ts in self.cfg.news_blackout_epochs:
            if (ts - self.cfg.news_before_sec) <= sec_epoch <= (ts + self.cfg.news_after_sec):
                return True
        return False

    def _push_tick(self, time_msc: int, bid: float, ask: float) -> TickRec:
        mid = 0.5 * (bid + ask)
        spread = max(ask - bid, 0.01)
        delta = (mid - self._prev_mid) if self._prev_mid > 0.0 else 0.0
        direction = 1 if delta > 1e-9 else (-1 if delta < -1e-9 else 0)

        if self._first_tick_msc == 0:
            self._first_tick_msc = time_msc
        if self._vwap_ref <= 0.0:
            self._vwap_ref = mid

        rec = TickRec(time_msc=time_msc, bid=bid, ask=ask, mid=mid, spread=spread, delta=delta, direction=direction)
        self._ticks[self._tick_head] = rec
        self._tick_head = (self._tick_head + 1) % self.TICK_RING_SIZE
        if self._tick_count < self.TICK_RING_SIZE:
            self._tick_count += 1
        self._prev_mid = mid

        sec_ep = time_msc // 1000
        slot = sec_ep % self.SEC_RING_SIZE
        dx = mid - self._vwap_ref
        b = self._sec[slot]
        if b.sec_epoch != sec_ep:
            b.sec_epoch = sec_ep
            b.count = 1
            b.hi = mid
            b.lo = mid
            b.sum_p = dx
            b.sum_p2 = dx * dx
        else:
            b.count += 1
            if mid > b.hi:
                b.hi = mid
            if mid < b.lo:
                b.lo = mid
            b.sum_p += dx
            b.sum_p2 += dx * dx

        box_id = sec_ep // 45
        if self._cur_box_id < 0:
            self._cur_box_id = box_id
            self._cur_box_hi = mid
            self._cur_box_lo = mid
        elif box_id != self._cur_box_id:
            closed_w = max(self._cur_box_hi - self._cur_box_lo, 0.0)
            self._prev_box_hi = self._cur_box_hi
            self._prev_box_lo = self._cur_box_lo
            self._prev_box_w = closed_w
            self._prev_box_id = self._cur_box_id
            if closed_w > 0.0:
                self._box45_rng[self._box45_head] = closed_w
                self._box45_head = (self._box45_head + 1) % self.BOX45_RING_SIZE
                if self._box45_count < self.BOX45_RING_SIZE:
                    self._box45_count += 1
            self._cur_box_id = box_id
            self._cur_box_hi = mid
            self._cur_box_lo = mid
        else:
            if mid > self._cur_box_hi:
                self._cur_box_hi = mid
            if mid < self._cur_box_lo:
                self._cur_box_lo = mid

        return rec

    def _median_box45(self) -> float:
        if self._box45_count < 4:
            return 0.0
        vals = sorted(self._box45_rng[: self._box45_count])
        m = len(vals) // 2
        return vals[m] if (len(vals) % 2 == 1) else 0.5 * (vals[m - 1] + vals[m])

    def _compute_lots(self, sl_dist: float) -> float:
        risk_usd = self.equity * self.cfg.risk_pct
        if sl_dist <= 0.0 or risk_usd <= 0.0:
            return 0.0
        raw = risk_usd / (sl_dist * self.cfg.contract_size)
        lots = floor(raw / 0.01 + 1e-12) * 0.01
        if lots < 0.01:
            if (0.01 * sl_dist * self.cfg.contract_size) <= (self.equity * 0.0050):
                lots = 0.01
            else:
                return 0.0
        return round(min(lots, self.cfg.max_lots_cap), 2)

    def _close_position(self, exit_price: float, close_msc: int, reason: str) -> ClosedHftTrade:
        assert self.position is not None
        p = self.position
        comm_usd = self.cfg.commission_per_lot_rt * p.lots
        gross = p.direction * (exit_price - p.entry_price) * p.lots * self.cfg.contract_size
        net_pnl = gross - comm_usd
        risk_usd = max(p.init_sl_dist * p.lots * self.cfg.contract_size, 1e-6)
        r_mult = net_pnl / risk_usd
        self.equity += net_pnl

        trade = ClosedHftTrade(
            engine=p.engine,
            direction=p.direction,
            lots=p.lots,
            entry_price=p.entry_price,
            exit_price=exit_price,
            open_time_msc=p.open_time_msc,
            close_time_msc=close_msc,
            hold_seconds=max(0.0, (close_msc - p.open_time_msc) / 1000.0),
            pnl_usd=round(net_pnl, 2),
            r_multiple=round(r_mult, 3),
            mfe_r=round(p.mfe_r, 3),
            mae_r=round(p.mae_r, 3),
            exit_reason=reason,
            vel_ratio=round(p.vel_ratio, 3),
            spread_entry_bps=round(p.spread_entry_bps, 3),
        )
        self.closed_trades.append(trade)
        self.position = None

        sec_ep = close_msc // 1000
        if net_pnl < 0.0:
            self.consec_losses += 1
            if self.consec_losses >= self.cfg.long_loss_streak:
                self.cooldown_until_sec = sec_ep + self.cfg.long_cooldown_sec
                self.consec_losses = 0
            elif self.consec_losses == self.cfg.short_loss_streak:
                self.cooldown_until_sec = sec_ep + self.cfg.short_cooldown_sec
        elif net_pnl > 0.0:
            self.consec_losses = 0

        return trade

    def on_tick(self, time_msc: int, bid: float, ask: float) -> Optional[str]:
        """Process one causal tick. Returns action tag (e.g. 'ENTRY:H1_TickVelocity', 'EXIT:...', 'SL_MOD:...') or None."""
        if bid <= 0.0 or ask <= 0.0 or ask < bid:
            return None
        if self.cfg.demo_only_safety and (not self.cfg.is_demo):
            self.last_risk_status = "SAFETY_BLOCK_LIVE"
            return "SAFETY_BLOCK_LIVE"

        rec = self._push_tick(time_msc, bid, ask)
        self.funnel["ticks"] += 1

        sec_ep = time_msc // 1000
        self._roll_day_if_needed(sec_ep)
        dt_utc = datetime.fromtimestamp(sec_ep, tz=timezone.utc)
        utc_tod = dt_utc.hour * 60 + dt_utc.minute

        mid = rec.mid
        sp_usd = rec.spread
        sp_bps = (sp_usd / mid) * 10000.0
        c_rt = sp_usd + (self.cfg.commission_per_lot_rt / self.cfg.contract_size)

        # Compute floating equity for 2.0% daily DD hard lock
        flt_pnl = 0.0
        if self.position is not None:
            mark = bid if self.position.direction == 1 else ask
            flt_pnl = self.position.direction * (mark - self.position.entry_price) * self.position.lots * self.cfg.contract_size
        cur_eq = self.equity + flt_pnl

        if self.day_start_equity > 0.0 and (cur_eq - self.day_start_equity) <= -self.cfg.daily_max_dd_pct * self.day_start_equity:
            self.daily_locked = True
            self.last_risk_status = "BLOCKED_BY_DAILY_DD_LOCK"
            if self.position is not None:
                mark = bid if self.position.direction == 1 else ask
                self._close_position(mark, time_msc, "DAILY_DD_2PCT_KILLSWITCH")
                return "EXIT:DAILY_DD_2PCT_KILLSWITCH"
            return None

        in_news = self._in_news_blackout(sec_ep)
        in_rollover = self.cfg.rollover_flat_min <= utc_tod < self.cfg.rollover_end_min

        if self.position is not None:
            p = self.position
            mark = bid if p.direction == 1 else ask
            if in_news:
                self._close_position(mark, time_msc, "NEWS_BLACKOUT_FLAT")
                return "EXIT:NEWS_BLACKOUT_FLAT"
            if in_rollover:
                self._close_position(mark, time_msc, "ROLLOVER_2145_FLAT")
                return "EXIT:ROLLOVER_2145_FLAT"

            # Check server SL / TP hits first (pessimistic SL priority)
            if (p.direction == 1 and bid <= p.sl_price) or (p.direction == -1 and ask >= p.sl_price):
                self._close_position(p.sl_price, time_msc, "STOP_LOSS")
                return "EXIT:STOP_LOSS"
            if (p.direction == 1 and bid >= p.tp_price) or (p.direction == -1 and ask <= p.tp_price):
                self._close_position(p.tp_price, time_msc, "TAKE_PROFIT")
                return "EXIT:TAKE_PROFIT"

            cur_r = (p.direction * (mark - p.entry_price)) / max(p.init_sl_dist, 1e-6)
            p.mfe_r = max(p.mfe_r, cur_r)
            p.mae_r = min(p.mae_r, cur_r)
            if p.direction == 1 and mark > p.best_fav:
                p.best_fav = mark
            elif p.direction == -1 and mark < p.best_fav:
                p.best_fav = mark

            # Scratch Time Exit
            held_sec = (time_msc - p.open_time_msc) / 1000.0
            if held_sec >= self.preset.scratch_sec and cur_r < self.cfg.scratch_min_r:
                self._close_position(mark, time_msc, "SCRATCH_TIME_EXIT")
                return "EXIT:SCRATCH_TIME_EXIT"

            # Lightning BE (+0.8R) and Tight Tick Trail (+1.1R)
            cand_sl = 0.0
            mod_tag = ""
            if cur_r >= self.cfg.trail_start_r:
                p.trail_active = True
                p.be_done = True
                cand_sl = round(p.best_fav - p.direction * (self.cfg.trail_pullback_r * p.init_sl_dist), 2)
                mod_tag = "TIGHT_TICK_TRAIL"
            elif cur_r >= self.cfg.be_trigger_r and not p.be_done:
                be_buf = max(p.c_rt_entry, c_rt)
                cand_sl = round(p.entry_price + p.direction * be_buf, 2)
                mod_tag = "LIGHTNING_BE"

            if cand_sl > 0.0:
                improves = (cand_sl > p.sl_price + self.cfg.sl_mod_min_delta_usd) if p.direction == 1 else (
                    cand_sl < p.sl_price - self.cfg.sl_mod_min_delta_usd
                )
                valid_dist = (bid - cand_sl > 0.01) if p.direction == 1 else (cand_sl - ask > 0.01)
                if improves and valid_dist and (time_msc - self.last_sl_mod_msc) >= self.cfg.sl_mod_min_interval_ms:
                    p.sl_price = cand_sl
                    self.last_sl_mod_msc = time_msc
                    self.sl_modify_count += 1
                    if mod_tag == "LIGHTNING_BE":
                        p.be_done = True
                    return f"SL_MOD:{mod_tag}"
            return None

        # Warmup check
        warmup_sec = (time_msc - self._first_tick_msc) // 1000
        if warmup_sec < 20 or self._tick_count < 15:
            self.last_risk_status = "WARMING_UP_TICKS"
            return None

        # Aggregate 180s static per-second buckets
        total_ticks_180s = 0
        v_sum_p = 0.0
        v_sum_p2 = 0.0
        hi_60s, lo_60s = -1e9, 1e9
        hi_15s, lo_15s = -1e9, 1e9
        px_15s_ago = mid
        oldest_15s_ep = sec_ep + 1

        for b in self._sec:
            if b.sec_epoch <= 0:
                continue
            age = sec_ep - b.sec_epoch
            if age < 0 or age >= self.SEC_RING_SIZE:
                continue
            total_ticks_180s += b.count
            v_sum_p += b.sum_p
            v_sum_p2 += b.sum_p2
            if age < 60:
                hi_60s = max(hi_60s, b.hi)
                lo_60s = min(lo_60s, b.lo)
            if age <= 15:
                hi_15s = max(hi_15s, b.hi)
                lo_15s = min(lo_15s, b.lo)
                if b.sec_epoch < oldest_15s_ep and b.count > 0:
                    oldest_15s_ep = b.sec_epoch
                    px_15s_ago = self._vwap_ref + (b.sum_p / b.count)

        span_base = float(min(max(warmup_sec, 20), 180))
        base_tps = total_ticks_180s / span_base
        mean_dx = (v_sum_p / total_ticks_180s) if total_ticks_180s > 0 else 0.0
        tick_vwap = self._vwap_ref + mean_dx
        var_dx = max((v_sum_p2 / total_ticks_180s) - mean_dx * mean_dx, 0.0) if total_ticks_180s > 1 else 0.0
        sigma_tick = sqrt(var_dx)
        micro_atr60 = max((hi_60s - lo_60s) if hi_60s > lo_60s else 0.0, 0.35 * self.cfg.fallback_atr1m)

        # Scan recent 30s inside 600-tick ring buffer
        ticks_8s = up_8s = dn_8s = 0
        sum_delta_8s = 0.0
        prev30_hi, prev30_lo = -1e9, 1e9
        prev30_cnt = 0
        last4_dirs: list[int] = []
        last4_delta_sum = 0.0

        for k in range(self._tick_count):
            idx = (self._tick_head - 1 - k) % self.TICK_RING_SIZE
            t = self._ticks[idx]
            assert t is not None
            age_ms = time_msc - t.time_msc
            if age_ms > 30_000:
                break
            if len(last4_dirs) < 4:
                last4_dirs.append(t.direction)
                last4_delta_sum += t.delta
            if age_ms <= 8_000:
                ticks_8s += 1
                if t.direction > 0:
                    up_8s += 1
                elif t.direction < 0:
                    dn_8s += 1
                sum_delta_8s += t.delta
            if 1_000 <= age_ms <= 30_000:
                prev30_hi = max(prev30_hi, t.mid)
                prev30_lo = min(prev30_lo, t.mid)
                prev30_cnt += 1

        tps_8s = ticks_8s / 8.0
        vel_ratio = tps_8s / max(base_tps, 0.05)
        active_8s = up_8s + dn_8s
        ofi_dom = (max(up_8s, dn_8s) / active_8s) if active_8s > 0 else 0.0
        ofi_dir = 1 if up_8s > dn_8s else (-1 if dn_8s > up_8s else 0)

        sl_dist_base = max(self.cfg.sl_micro_atr_mult * micro_atr60, self.cfg.sl_cost_mult * c_rt)
        tp_dist_base = max(self.cfg.tp_sl_mult * sl_dist_base, self.cfg.tp_cost_mult * c_rt)

        self.funnel["eval_count"] += 1

        if self.daily_locked:
            self.last_risk_status = "BLOCKED_BY_DAILY_DD_LOCK"
            return None
        if sec_ep < self.cooldown_until_sec:
            self.last_risk_status = "BLOCKED_BY_COOLDOWN"
            self.funnel["blocked_cooldown"] += 1
            return None
        if self.daily_trades >= self.cfg.max_trades_per_day:
            self.last_risk_status = "BLOCKED_BY_MAX_TRADES_DAY"
            return None
        if in_news:
            self.last_risk_status = "BLOCKED_BY_NEWS_BLACKOUT"
            return None
        if in_rollover:
            self.last_risk_status = "BLOCKED_BY_ROLLOVER"
            return None

        # Spread Guard (Strict on Live, optional proportional Demo .std allowance ONLY when is_demo=True)
        if sp_bps > self.cfg.max_spread_bps + 1e-9:
            if self.cfg.is_demo and self.cfg.allow_std_demo_spread and sp_bps <= self.cfg.std_demo_max_spread_bps:
                self.last_risk_status = "OK_DEMO_STD_SPREAD"
            else:
                self.last_risk_status = "BLOCKED_BY_SPREAD"
                self.funnel["blocked_spread"] += 1
                return None
        else:
            self.last_risk_status = "OK"
        self.funnel["passed_spread"] += 1

        # Anti-spam min order interval (3000ms)
        if self.last_order_msc > 0 and (time_msc - self.last_order_msc) < self.cfg.order_min_interval_ms:
            self.funnel["blocked_antispam"] += 1
            return None

        sig_dir = 0
        sig_engine = ""
        sig_sl_dist = sl_dist_base
        sig_tp_dist = tp_dist_base

        # Engine H1: Tick-Velocity Impulse + Tick-OFI
        if self.cfg.enable_h1 and ticks_8s >= self.preset.h1_min_ticks_8s and active_8s >= 4 and prev30_cnt >= 5:
            if vel_ratio >= self.preset.h1_vel_ratio and ofi_dom >= self.preset.h1_ofi_thresh:
                if ofi_dir == 1 and sum_delta_8s > 0.0 and mid > prev30_hi:
                    sig_dir, sig_engine = 1, "H1_TickVelocity"
                    self.funnel["signals_h1"] += 1
                elif ofi_dir == -1 and sum_delta_8s < 0.0 and mid < prev30_lo:
                    sig_dir, sig_engine = -1, "H1_TickVelocity"
                    self.funnel["signals_h1"] += 1

        # Engine H2: 15s-60s Micro-Squeeze Breakout
        if sig_dir == 0 and self.cfg.enable_h2 and self._prev_box_id > 0 and self._prev_box_id != self._last_h2_box_id:
            med_box = self._median_box45()
            if med_box > 0.0 and self._prev_box_w > 0.0 and self._prev_box_w <= self.preset.h2_squeeze_ratio * med_box:
                brk_buf = max(0.10 * self._prev_box_w, 0.05)
                if vel_ratio >= self.preset.h2_vel_ratio and ofi_dom >= self.preset.h2_mom_thresh:
                    if ofi_dir == 1 and mid > (self._prev_box_hi + brk_buf):
                        sig_dir, sig_engine = 1, "H2_MicroSqueeze"
                        self.funnel["signals_h2"] += 1
                    elif ofi_dir == -1 and mid < (self._prev_box_lo - brk_buf):
                        sig_dir, sig_engine = -1, "H2_MicroSqueeze"
                        self.funnel["signals_h2"] += 1

        # Engine H3: 3m Tick-VWAP Snapback
        if (
            sig_dir == 0
            and self.cfg.enable_h3
            and warmup_sec >= 60
            and sigma_tick >= max(0.25, sp_usd)
            and len(last4_dirs) >= self.preset.h3_rev_ticks
        ):
            up_ext_z = (hi_15s - tick_vwap) / sigma_tick
            dn_ext_z = (tick_vwap - lo_15s) / sigma_tick
            rapid_up = (hi_15s - px_15s_ago) / sigma_tick
            rapid_dn = (px_15s_ago - lo_15s) / sigma_tick
            n_chk = self.preset.h3_rev_ticks
            rev_dn = sum(1 for d in last4_dirs[:n_chk] if d < 0)
            rev_up = sum(1 for d in last4_dirs[:n_chk] if d > 0)

            if (
                up_ext_z >= self.preset.h3_sigma_mult
                and rapid_up >= 1.0
                and mid < hi_15s
                and mid > tick_vwap
                and last4_dirs[0] < 0
                and rev_dn >= (n_chk - 1)
                and last4_delta_sum < 0.0
            ):
                dist_to_vwap = mid - tick_vwap
                if dist_to_vwap >= self.cfg.min_cost_rr * c_rt:
                    sig_dir, sig_engine = -1, "H3_TickVwapSnap"
                    sig_tp_dist = max(dist_to_vwap, tp_dist_base)
                    self.funnel["signals_h3"] += 1
                else:
                    self.funnel["blocked_cost_rr"] += 1
            elif (
                dn_ext_z >= self.preset.h3_sigma_mult
                and rapid_dn >= 1.0
                and mid > lo_15s
                and mid < tick_vwap
                and last4_dirs[0] > 0
                and rev_up >= (n_chk - 1)
                and last4_delta_sum > 0.0
            ):
                dist_to_vwap = tick_vwap - mid
                if dist_to_vwap >= self.cfg.min_cost_rr * c_rt:
                    sig_dir, sig_engine = 1, "H3_TickVwapSnap"
                    sig_tp_dist = max(dist_to_vwap, tp_dist_base)
                    self.funnel["signals_h3"] += 1
                else:
                    self.funnel["blocked_cost_rr"] += 1

        if sig_dir == 0:
            return None

        if sig_tp_dist < self.cfg.min_cost_rr * c_rt:
            self.funnel["blocked_cost_rr"] += 1
            return None

        lots = self._compute_lots(sig_sl_dist)
        if lots <= 0.0:
            return None

        entry_px = ask if sig_dir == 1 else bid
        sl_px = round(entry_px - sig_dir * sig_sl_dist, 2)
        tp_px = round(entry_px + sig_dir * sig_tp_dist, 2)
        self.position = HftPosition(
            engine=sig_engine,
            direction=sig_dir,
            lots=lots,
            entry_price=entry_px,
            sl_price=sl_px,
            tp_price=tp_px,
            init_sl_dist=sig_sl_dist,
            c_rt_entry=c_rt,
            open_time_msc=time_msc,
            best_fav=entry_px,
            vel_ratio=vel_ratio,
            spread_entry_bps=sp_bps,
        )
        self.last_order_msc = time_msc
        self.daily_trades += 1
        self.funnel["orders_sent"] += 1
        if sig_engine == "H2_MicroSqueeze":
            self._last_h2_box_id = self._prev_box_id
        return f"ENTRY:{sig_engine}"
