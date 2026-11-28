"""Universe filter (Spec §8): every rejection returns the exact RejectReason."""
from __future__ import annotations

from datetime import date
from zoneinfo import ZoneInfo

from newswave.broker_data import AssetInfo, AssetProvider
from newswave.clock import Clock, SystemClock
from newswave.config import StrategyParams
from newswave.domain import RejectReason

US_EXCHANGES = frozenset({"NYSE", "NASDAQ", "AMEX", "ARCA", "BATS"})
_ET = ZoneInfo("America/New_York")


class UniverseFilter:
    def __init__(self, asset_provider: AssetProvider, params: StrategyParams, clock: Clock | None = None) -> None:
        self._assets = asset_provider
        self._params = params
        self._clock = clock or SystemClock()
        self._cache: dict[str, AssetInfo | None] = {}
        self._cache_day: date | None = None

    def _asset(self, symbol: str) -> AssetInfo | None:
        """Asset lookup cached for the (New York) trading day."""
        day = self._clock.now().astimezone(_ET).date()
        if day != self._cache_day:
            self._cache.clear()
            self._cache_day = day
        symbol = symbol.upper()
        if symbol not in self._cache:
            self._cache[symbol] = self._assets.get_asset(symbol)
        return self._cache[symbol]

    def check(
        self, symbol: str, last_price: float | None, avg_daily_volume_iex: float | None, halted: bool = False
    ) -> RejectReason | None:
        a = self._asset(symbol)
        if a is None:
            return RejectReason.NOT_TRADABLE
        if a.asset_class.lower() != "us_equity" or a.exchange.upper() not in US_EXCHANGES:
            return RejectReason.NOT_US_EQUITY  # includes OTC
        if not a.tradable or a.status.lower() != "active":
            return RejectReason.NOT_TRADABLE
        if halted:
            return RejectReason.HALTED
        if last_price is None or avg_daily_volume_iex is None:
            return RejectReason.NO_MARKET_DATA
        if not (self._params.MIN_PRICE <= last_price <= self._params.MAX_PRICE):
            return RejectReason.PRICE_OUT_OF_RANGE
        if avg_daily_volume_iex < self._params.MIN_AVG_DAILY_VOLUME_IEX:
            return RejectReason.ILLIQUID
        return None

    def check_shortable(self, symbol: str) -> RejectReason | None:
        a = self._asset(symbol)
        if a is None or not (a.tradable and a.shortable and a.easy_to_borrow):
            return RejectReason.SHORT_UNAVAILABLE
        return None
