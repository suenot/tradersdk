"""One API for 24 crypto exchanges: market data, orders and account streams.

    import asyncio
    from tradersdk import Exchange

    async def main():
        async with Exchange("bybit", "swap") as exchange:
            ticker = await exchange.ticker("BTC/USDT:USDT")
            print(ticker.last)

    asyncio.run(main())
"""

from . import _native, _types
from ._calls import Exchange
from ._runtime import ExchangeError, Stream
from ._types import *

__version__: str = _native.version


def exchanges() -> list[str]:
    """Names of the exchanges."""
    return list(_native.exchanges)


__all__ = ["Exchange", "ExchangeError", "Stream", "__version__", "exchanges"]
__all__ += _types.__all__
