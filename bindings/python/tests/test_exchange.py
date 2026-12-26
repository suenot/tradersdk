"""The package on the mock exchange. Run it with scripts/test_python.sh."""

import asyncio
import gc
import json
import os
import pickle
import socket
import subprocess
import sys
import unittest
from decimal import Decimal
from typing import Any

import tradersdk
from tradersdk import (
    Credentials,
    Exchange,
    ExchangeError,
    MarketBookEvent,
    MarketTradeEvent,
    OrderRequest,
)

SYMBOL = "BTC/USDT:USDT"


def mock(**settings: Any) -> Exchange:
    return Exchange(
        "bybit",
        "swap",
        **{
            "credentials": Credentials("test-key", "test-secret"),
            "http_host": os.environ["MOCK_HTTP_HOST"],
            "ws_host": os.environ["MOCK_WS_HOST"],
            **settings,
        },
    )


def market(size: Any = "0.001", **more: Any) -> OrderRequest:
    return OrderRequest(SYMBOL, "buy", "market", quantity=size, **more)


class Settings(unittest.TestCase):
    def test_the_package_knows_itself(self) -> None:
        self.assertEqual(len(tradersdk.exchanges()), 24)
        self.assertIn("binance", tradersdk.exchanges())
        self.assertRegex(tradersdk.__version__, r"^\d+\.\d+\.\d+")
        for name in tradersdk.__all__:
            self.assertTrue(hasattr(tradersdk, name), name)

    def test_every_exchange_opens(self) -> None:
        for name in tradersdk.exchanges():
            for market_type in ("spot", "swap"):
                try:
                    info = Exchange(name, market_type).info
                except ExchangeError as error:
                    self.assertEqual(error.kind, "unsupported", name)
                else:
                    self.assertEqual((info.name, info.market_type), (name, market_type))

    def test_wrong_settings_are_an_error(self) -> None:
        with self.assertRaises(ExchangeError) as caught:
            Exchange("nowhere", "spot")
        self.assertEqual(caught.exception.exchange, "tradersdk")
        with self.assertRaises(ExchangeError) as caught:
            Exchange("bybit", "futures")  # type: ignore[arg-type]
        self.assertEqual(caught.exception.kind, "invalid_request")

    def test_secrets_are_not_shown(self) -> None:
        shown = repr(Credentials("the-key", "the-secret", "the-phrase"))
        self.assertNotIn("the-", shown)
        self.assertNotIn("test-", repr(mock()))


class Calls(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.exchange = mock()
        self.addCleanup(self.exchange.close)

    async def test_prices_are_exact(self) -> None:
        ticker = await self.exchange.ticker(SYMBOL)
        self.assertEqual(ticker.symbol, SYMBOL)
        self.assertIsInstance(ticker.last, Decimal)
        book = await self.exchange.order_book(SYMBOL, depth=5)
        self.assertIsInstance(book.bids[0].price, Decimal)
        self.assertGreater(book.asks[0].price, book.bids[0].price)

    async def test_every_reading_call_answers(self) -> None:
        exchange = self.exchange
        self.assertGreater(await exchange.server_time(), 1_600_000_000_000_000)
        await exchange.ping()
        self.assertEqual((await exchange.instrument(SYMBOL)).base, "BTC")
        self.assertTrue(await exchange.instruments())
        await exchange.best_prices(SYMBOL)
        self.assertTrue(await exchange.candles(SYMBOL, "1m", limit=2))
        self.assertTrue(await exchange.public_trades(SYMBOL))
        await exchange.funding_rate(SYMBOL)
        await exchange.funding_history(SYMBOL)
        await exchange.open_interest(SYMBOL)
        await exchange.open_interest_history(SYMBOL, "1h")
        await exchange.balances()
        self.assertTrue(await exchange.positions())
        self.assertIn(await exchange.position_mode(SYMBOL), ("one_way", "hedge"))
        await exchange.open_orders(symbol=SYMBOL)
        await exchange.order_history(symbol=SYMBOL)
        await exchange.fills(symbol=SYMBOL)

    async def test_an_order_lives(self) -> None:
        await self.exchange.connect_orders()
        request = OrderRequest(
            SYMBOL,
            "buy",
            "limit",
            quantity=Decimal("0.0100"),
            price=40000,
            client_order_id="python-1",
        )
        prepared = await self.exchange.prepare_order(request)
        self.assertEqual(prepared.symbol, SYMBOL)
        placed = await self.exchange.place_order(request)
        self.assertEqual(placed.client_order_id, "python-1")
        order = await self.exchange.order(SYMBOL, order_id=placed.order_id)
        self.assertEqual((order.price, order.quantity), (Decimal(40000), Decimal("0.01")))
        await self.exchange.edit_order(SYMBOL, order_id=placed.order_id, price="40001")
        await self.exchange.cancel_order(SYMBOL, client_order_id="python-1")
        order = await self.exchange.order(SYMBOL, client_order_id="python-1")
        self.assertEqual(order.status, "cancelled")

    async def test_errors_say_what_to_do(self) -> None:
        with self.assertRaises(ExchangeError) as caught:
            await self.exchange.ticker("NOPE/USDT:USDT")
        self.assertEqual(caught.exception.kind, "symbol_not_found")
        with self.assertRaises(ExchangeError) as caught:
            await self.exchange.place_order(market("100"))
        error = caught.exception
        self.assertEqual((error.kind, error.code), ("insufficient_funds", "110007"))
        self.assertIn("110007", str(error))
        self.assertFalse(error.retryable)
        self.assertEqual(pickle.loads(pickle.dumps(error)).info, error.info)

    async def test_a_lost_answer_names_the_order(self) -> None:
        with self.assertRaises(ExchangeError) as caught:
            await self.exchange.place_order(market(client_order_id="lost-python"))
        self.assertEqual(caught.exception.kind, "outcome_unknown")
        self.assertEqual(caught.exception.client_order_id, "lost-python")
        order = await self.exchange.order(SYMBOL, client_order_id="lost-python")
        self.assertEqual(order.client_order_id, "lost-python")

    async def test_a_float_is_no_amount(self) -> None:
        with self.assertRaisesRegex(TypeError, "quantity is a float"):
            await self.exchange.place_order(market(0.001))
        with self.assertRaisesRegex(ValueError, "quantity is NaN"):
            await self.exchange.place_order(market(Decimal("NaN")))
        prepared = await self.exchange.prepare_order(market(Decimal("1E-3")))
        self.assertEqual(prepared.quantity, Decimal("0.001"))

    async def test_a_cancelled_order_is_sent_to_its_end(self) -> None:
        order = market(client_order_id="python-cancelled")
        task = asyncio.create_task(self.exchange.place_order(order))
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        for _ in range(100):
            try:
                found = await self.exchange.order(
                    SYMBOL, client_order_id="python-cancelled"
                )
            except ExchangeError as error:
                self.assertEqual(error.kind, "order_not_found")
                await asyncio.sleep(0.05)
            else:
                self.assertEqual(found.status, "filled")
                return
        self.fail("the order never arrived")

    async def test_an_order_is_under_way_at_once(self) -> None:
        # The future is cancelled before the library had time to look at it.
        for number in range(50):
            name = f"python-at-once-{number}"
            order = json.dumps(
                {
                    "symbol": SYMBOL,
                    "side": "buy",
                    "order_type": "market",
                    "quantity": "0.001",
                    "client_order_id": name,
                }
            )
            call = self.exchange._client.call("place_order", f'{{"order": {order}}}')
            call.cancel()
        await asyncio.sleep(0.5)
        for number in range(50):
            name = f"python-at-once-{number}"
            found = await self.exchange.order(SYMBOL, client_order_id=name)
            self.assertEqual(found.status, "filled")

    async def test_a_closed_exchange_still_answers_a_call_made_before(self) -> None:
        placed = asyncio.create_task(self.exchange.place_order(market()))
        await asyncio.sleep(0)
        self.exchange.close()
        self.assertTrue((await placed).order_id)

    async def test_a_closed_exchange_refuses_calls(self) -> None:
        self.exchange.close()
        with self.assertRaises(ExchangeError):
            await self.exchange.ticker(SYMBOL)


class Streams(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.exchange = mock()
        self.addCleanup(self.exchange.close)

    async def test_the_account_tells_about_an_order(self) -> None:
        async with self.exchange.account_events() as events:
            placed = await self.exchange.place_order(market())
            async for event in events:
                if event.type == "fill" and event.fill.order_id == placed.order_id:
                    self.assertEqual(event.fill.quantity, Decimal("0.001"))
                    break

    async def test_the_market_sends_trades_and_the_book(self) -> None:
        trades: list[MarketTradeEvent] = []
        books: list[MarketBookEvent] = []
        async with self.exchange.market_events([SYMBOL]) as events:
            while not trades or len(books) < 2:
                event = await asyncio.wait_for(events.__anext__(), 5)
                if event.type == "trade":
                    trades.append(event)
                elif event.type == "book":
                    books.append(event)
        self.assertEqual((trades[0].symbol, trades[0].price), (SYMBOL, Decimal("47110.5")))
        self.assertEqual([book.kind for book in books], ["snapshot", "delta"])
        # The number does not fit into a float.
        self.assertEqual(books[1].last_sequence, 9007199254740993)

    async def test_closing_wakes_the_reader(self) -> None:
        events = await self.exchange.account_events()

        async def read() -> int:
            return len([event async for event in events])

        reader = asyncio.create_task(read())
        await asyncio.sleep(0.05)
        events.close()
        self.assertEqual(await asyncio.wait_for(reader, 5), 0)
        self.assertEqual(await read(), 0)

    async def test_closing_ends_the_wait_for_the_connection(self) -> None:
        with socket.create_server(("127.0.0.1", 0)) as silent:
            # It takes the connection and never says a word.
            host = f"ws://127.0.0.1:{silent.getsockname()[1]}"
            exchange = mock(ws_host=host)
            events = exchange.account_events()

            async def read() -> int:
                return len([event async for event in events])

            reader = asyncio.create_task(read())
            await asyncio.sleep(0.05)
            self.assertFalse(reader.done())
            events.close()
            self.assertEqual(await asyncio.wait_for(reader, 1), 0)
            exchange.close()

    async def test_a_reader_that_gave_up_loses_nothing(self) -> None:
        async with self.exchange.account_events() as events:
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(events.__anext__(), 0.05)
            placed = await self.exchange.place_order(market())
            ids = set()
            while placed.order_id not in ids:
                event = await asyncio.wait_for(events.__anext__(), 5)
                if event.type == "order":
                    ids.add(event.order.order_id)

    async def test_a_wrong_stream_is_an_error(self) -> None:
        with self.assertRaises(ExchangeError) as caught:
            await self.exchange.market_events(["NOPE/USDT:USDT"])
        self.assertEqual(caught.exception.kind, "symbol_not_found")
        with self.assertRaises(ExchangeError):
            async for _ in self.exchange.market_events([]):
                pass

    async def test_a_forgotten_stream_is_closed(self) -> None:
        await self.exchange.market_events([SYMBOL])
        gc.collect()


class Exit(unittest.TestCase):
    """Python must end while the library still has work."""

    def run_python(self, body: str) -> None:
        code = (
            "import asyncio, os\n"
            "from tradersdk import *\n"
            "async def main():\n"
            "    e = Exchange('bybit', 'swap', credentials=Credentials('k', 's'),\n"
            "        http_host=os.environ['MOCK_HTTP_HOST'],\n"
            "        ws_host=os.environ['MOCK_WS_HOST'])\n"
            f"{body}"
            "asyncio.run(main())\n"
        )
        done = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True, timeout=30
        )
        self.assertEqual((done.returncode, done.stderr), (0, ""))

    def test_with_an_open_stream(self) -> None:
        self.run_python(
            "    global events\n"
            f"    events = await e.market_events(['{SYMBOL}'])\n"
            "    await events.__anext__()\n"
        )

    def test_with_a_waiting_reader(self) -> None:
        self.run_python(
            "    global task\n"
            "    events = await e.account_events()\n"
            "    task = asyncio.create_task(events.__anext__())\n"
            "    await asyncio.sleep(0.05)\n"
        )

    def test_with_an_order_under_way(self) -> None:
        self.run_python(
            "    global task\n"
            f"    order = OrderRequest('{SYMBOL}', 'buy', 'market', quantity='0.001')\n"
            "    task = asyncio.create_task(e.place_order(order))\n"
            "    await asyncio.sleep(0)\n"
        )


if __name__ == "__main__":
    unittest.main()
