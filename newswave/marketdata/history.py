"""IEX historical baselines (Spec §11). IEX only: never mixes SIP volume."""
from __future__ import annotations

from collections import defaultdict
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from newswave.broker_data import HistoricalBars

_ET = ZoneInfo("America/New_York")
_OPEN, _CLOSE = time(9, 30), time(16, 0)


class IexBaseline:
    def __init__(self, historical_bars: HistoricalBars, sessions: int = 20, min_samples: int = 5,
                 timeframe_minutes: int = 5) -> None:
        self._hist = historical_bars
        self.sessions = sessions
        self.min_samples = min_samples
        self.timeframe_minutes = timeframe_minutes
        # symbol -> {session date -> {slot time -> volume}}
        self._data: dict[str, dict[date, dict[time, int]]] = {}

    def load(self, symbol: str, as_of: datetime) -> None:
        """Fetch the last `sessions` completed regular sessions (before as_of's ET date) of IEX 5m bars."""
        symbol = symbol.upper()
        today = as_of.astimezone(_ET).date()
        start = as_of.astimezone(UTC) - timedelta(days=self.sessions * 2 + 10)  # calendar slack for weekends
        bars = self._hist.get_bars(symbol, start, as_of, self.timeframe_minutes, feed="iex")
        by_day: dict[date, dict[time, int]] = defaultdict(dict)
        for b in bars:
            local = b.start.astimezone(_ET)
            if local.date() >= today or not (_OPEN <= local.time() < _CLOSE):
                continue  # today's bars are the live ones, not baseline; skip extended hours
            by_day[local.date()][local.time().replace(second=0, microsecond=0)] = b.volume
        keep = sorted(by_day)[-self.sessions:]
        self._data[symbol] = {d: by_day[d] for d in keep}

    def is_loaded(self, symbol: str) -> bool:
        return symbol.upper() in self._data

    def expected_volume(self, symbol: str, bar_start_et_time: time) -> float | None:
        """Mean IEX volume of this 5-minute slot across loaded sessions that printed in it.

        None if fewer than `min_samples` sessions have data for the slot (caller -> NO_MARKET_DATA).
        Sessions with no IEX bar in the slot are not counted (conservative: raises the baseline).
        """
        sessions = self._data.get(symbol.upper())
        if not sessions:
            return None
        slot = bar_start_et_time.replace(second=0, microsecond=0)
        vols = [s[slot] for s in sessions.values() if slot in s]
        if len(vols) < self.min_samples:
            return None
        return sum(vols) / len(vols)

    def avg_daily_volume(self, symbol: str) -> float | None:
        sessions = self._data.get(symbol.upper())
        if not sessions:
            return None
        totals = [sum(s.values()) for s in sessions.values()]
        return sum(totals) / len(totals)
