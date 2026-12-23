"""Macroeconomic News Blackout Guard (Elder, Miao & Ramchander 2012).

Loads Tier-1 US macro scheduled event timestamps (UTC) from JSON and creates a
strictly causal blackout mask covering [event - before_min, event + after_min].
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class MacroEvent:
    event: str
    category: str
    impact: str
    currency: str
    timestamp_utc: pd.Timestamp


class NewsGuard:
    """Macro news blackout shield for XAUUSD intraday execution & backtesting."""

    def __init__(
        self,
        events: Iterable[MacroEvent],
        before_minutes: int = 15,
        after_minutes: int = 5,
    ) -> None:
        self.events: list[MacroEvent] = sorted(events, key=lambda e: e.timestamp_utc)
        self.before_minutes = int(before_minutes)
        self.after_minutes = int(after_minutes)

    @classmethod
    def from_json(
        cls,
        json_path: str | Path,
        before_minutes: Optional[int] = None,
        after_minutes: Optional[int] = None,
    ) -> "NewsGuard":
        path = Path(json_path)
        if not path.exists():
            return cls(
                events=[],
                before_minutes=15 if before_minutes is None else before_minutes,
                after_minutes=5 if after_minutes is None else after_minutes,
            )

        with path.open("r", encoding="utf-8") as fh:
            payload = json.load(fh)

        default_before = int(payload.get("default_before_minutes", 15))
        default_after = int(payload.get("default_after_minutes", 5))
        eff_before = default_before if before_minutes is None else int(before_minutes)
        eff_after = default_after if after_minutes is None else int(after_minutes)

        parsed: list[MacroEvent] = []
        for item in payload.get("events", []):
            ts = pd.Timestamp(item["timestamp_utc"])
            if ts.tzinfo is None:
                ts = ts.tz_localize("UTC")
            else:
                ts = ts.tz_convert("UTC")
            parsed.append(
                MacroEvent(
                    event=str(item.get("event", "Unknown Macro Event")),
                    category=str(item.get("category", "MACRO")),
                    impact=str(item.get("impact", "HIGH")).upper(),
                    currency=str(item.get("currency", "USD")).upper(),
                    timestamp_utc=ts,
                )
            )
        return cls(events=parsed, before_minutes=eff_before, after_minutes=eff_after)

    def get_blackout_mask(self, index: pd.DatetimeIndex) -> pd.Series:
        """Return a boolean Series aligned to `index` where True = macro blackout."""
        if len(index) == 0:
            return pd.Series(dtype=bool, index=index, name="is_news_blackout")

        idx_utc = index.tz_localize("UTC") if index.tz is None else index.tz_convert("UTC")
        ts_ns = idx_utc.as_unit("ns").asi8
        mask = np.zeros(len(ts_ns), dtype=bool)

        before_ns = np.int64(self.before_minutes) * np.int64(60_000_000_000)
        after_ns = np.int64(self.after_minutes) * np.int64(60_000_000_000)

        for ev in self.events:
            if ev.impact != "HIGH" or ev.currency != "USD":
                continue
            ev_ns = ev.timestamp_utc.as_unit("ns").value
            start_ns = ev_ns - before_ns
            end_ns = ev_ns + after_ns
            left = int(np.searchsorted(ts_ns, start_ns, side="left"))
            right = int(np.searchsorted(ts_ns, end_ns, side="right"))
            if left < right:
                mask[left:right] = True

        return pd.Series(mask, index=index, name="is_news_blackout")

    def is_in_blackout(self, ts: pd.Timestamp) -> tuple[bool, Optional[MacroEvent]]:
        """Check whether a single UTC timestamp falls inside any blackout window."""
        ts_utc = ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
        before_td = pd.Timedelta(minutes=self.before_minutes)
        after_td = pd.Timedelta(minutes=self.after_minutes)
        for ev in self.events:
            if ev.impact != "HIGH" or ev.currency != "USD":
                continue
            if (ev.timestamp_utc - before_td) <= ts_utc <= (ev.timestamp_utc + after_td):
                return True, ev
        return False, None

    def get_upcoming_events(
        self,
        as_of: pd.Timestamp,
        horizon_hours: float = 24.0,
    ) -> list[MacroEvent]:
        """Return high-impact USD events within the next `horizon_hours`."""
        ts_utc = as_of.tz_localize("UTC") if as_of.tzinfo is None else as_of.tz_convert("UTC")
        end_utc = ts_utc + pd.Timedelta(hours=horizon_hours)
        return [
            ev
            for ev in self.events
            if ev.impact == "HIGH"
            and ev.currency == "USD"
            and ts_utc <= ev.timestamp_utc <= end_utc
        ]
