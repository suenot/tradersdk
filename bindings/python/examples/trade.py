"""Read a price, place an order and see it arrive on the stream of the account.

It needs a key. scripts/test_python.sh runs it on a mock exchange.
"""

import asyncio
import os
import uuid
from typing import Optional

from tradersdk import Credentials, Exchange, ExchangeError, OrderRequest


async def trade(
    name: str,
    credentials: Credentials,
    http_host: Optional[str] = None,
    ws_host: Optional[str] = None,
) -> None:
    async with Exchange(
        name,
        "swap",
        credentials=credentials,
        http_host=http_host,
        ws_host=ws_host,
    ) as exchange:
        ticker = await exchange.ticker("BTC/USDT:USDT")
        print("last price", ticker.last)

        await exchange.connect_orders()
        async with exchange.account_events() as events:
            # An id of your own finds the order even when its answer is lost.
            order = OrderRequest(
                "BTC/USDT:USDT",
                "buy",
                "market",
                quantity="0.001",
                client_order_id=uuid.uuid4().hex,
            )
            try:
                placed = await exchange.place_order(order)
            except ExchangeError as error:
                if error.kind == "outcome_unknown":
                    print("look the order up before a new one:", order.client_order_id)
                raise
            print("order", placed.order_id)
            async for event in events:
                if event.type == "fill" and event.fill.order_id == placed.order_id:
                    print("bought", event.fill.quantity, "at", event.fill.price)
                    break


if __name__ == "__main__":
    asyncio.run(
        trade(
            os.environ.get("EXCHANGE", "bybit"),
            Credentials(os.environ["API_KEY"], os.environ["API_SECRET"]),
            os.environ.get("MOCK_HTTP_HOST"),
            os.environ.get("MOCK_WS_HOST"),
        )
    )
