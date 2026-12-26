# Written by tradersdk-bindgen. Do not edit: run `cargo run -p tradersdk-bindgen`.
"""The calls of the library."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Optional, Union

from . import _read as r
from ._runtime import Connection, Stream
from ._types import (
    AccountEvent,
    Balances,
    Candle,
    ClosedPosition,
    Credentials,
    EditAck,
    EntryRequest,
    ExchangeName,
    Fill,
    FundingRate,
    Instrument,
    Interval,
    MarginMode,
    MarketEvent,
    MarketType,
    Number,
    OpenInterest,
    Order,
    OrderAck,
    OrderBook,
    OrderRequest,
    Partner,
    Position,
    PositionMode,
    PositionSide,
    PreparedOrder,
    PublicTrade,
    Ticker,
)


class Exchange(Connection):
    """One market of one exchange. It connects when it is first used."""

    def __init__(
        self,
        name: Union[ExchangeName, str],
        market_type: MarketType,
        *,
        credentials: Optional[Credentials] = None,
        testnet: bool = False,
        http_host: Optional[str] = None,
        ws_host: Optional[str] = None,
        partner: Optional[Partner] = None,
    ) -> None:
        """Settings of one market of one exchange.

        Args:
            name: Name of the exchange, for example `bybit`.
            market_type: Spot or perpetual swaps.
            credentials: API key of an account. Public calls work without one.
            testnet: Use the test environment. An exchange without one is an
                error.
            http_host: Scheme and host to use instead of the REST host of the
                exchange.
            ws_host: Scheme and host to use instead of the WebSocket host of the
                exchange.
            partner: Broker for whom the exchange counts the orders. Only KuCoin
                reads it.
        """
        super().__init__(
            {
                "name": name,
                "market_type": market_type,
                "credentials": credentials,
                "testnet": testnet,
                "http_host": http_host,
                "ws_host": ws_host,
                "partner": partner,
            }
        )

    async def server_time(
        self,
    ) -> int:
        """Clock of the exchange, in microseconds."""
        answer: int = await self._call("server_time", {})
        return answer

    async def ping(
        self,
    ) -> Optional[int]:
        """Reach the exchange with a public request. Returns its clock in microseconds,
        or null where the answer has no time.
        """
        answer: Optional[int] = await self._call("ping", {})
        return answer

    async def instruments(
        self,
    ) -> list[Instrument]:
        """All instruments of this market, at most an hour old."""
        answer = await self._call("instruments", {})
        return [r.read_instrument(one) for one in answer]

    async def instrument(
        self,
        symbol: str,
    ) -> Instrument:
        """One instrument, by its unified symbol or the symbol of the exchange.

        Args:
            symbol: Unified symbol, or the symbol of the exchange.
        """
        answer = await self._call("instrument", {
            "symbol": symbol,
        })
        return r.read_instrument(answer)

    async def ticker(
        self,
        symbol: str,
    ) -> Ticker:
        """Prices and 24-hour statistics.

        Args:
            symbol: Unified symbol, or the symbol of the exchange.
        """
        answer = await self._call("ticker", {
            "symbol": symbol,
        })
        return r.read_ticker(answer)

    async def best_prices(
        self,
        symbol: str,
    ) -> Ticker:
        """The best bid and ask with the fastest request that has them, and whatever else
        it brings.

        Args:
            symbol: Unified symbol, or the symbol of the exchange.
        """
        answer = await self._call("best_prices", {
            "symbol": symbol,
        })
        return r.read_ticker(answer)

    async def order_book(
        self,
        symbol: str,
        *,
        depth: int = 50,
    ) -> OrderBook:
        """The best levels of the order book.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            depth: Levels on each side.
        """
        answer = await self._call("order_book", {
            "symbol": symbol,
            "depth": depth,
        })
        return r.read_order_book(answer)

    async def candles(
        self,
        symbol: str,
        interval: Interval,
        *,
        since_us: Optional[int] = None,
        limit: int = 100,
    ) -> list[Candle]:
        """Candles, oldest first.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            interval: Length of a candle.
            since_us: Start of the first candle. Without it the last ones are
                returned.
            limit: Most candles to return.
        """
        answer = await self._call("candles", {
            "symbol": symbol,
            "interval": interval,
            "since_us": since_us,
            "limit": limit,
        })
        return [r.read_candle(one) for one in answer]

    async def public_trades(
        self,
        symbol: str,
        *,
        limit: int = 100,
    ) -> list[PublicTrade]:
        """Last trades, oldest first.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            limit: Most trades to return.
        """
        answer = await self._call("public_trades", {
            "symbol": symbol,
            "limit": limit,
        })
        return [r.read_public_trade(one) for one in answer]

    async def funding_rate(
        self,
        symbol: str,
    ) -> FundingRate:
        """Next funding payment.

        Args:
            symbol: Unified symbol, or the symbol of the exchange.
        """
        answer = await self._call("funding_rate", {
            "symbol": symbol,
        })
        return r.read_funding_rate(answer)

    async def funding_history(
        self,
        symbol: str,
        *,
        since_us: Optional[int] = None,
        limit: int = 100,
    ) -> list[FundingRate]:
        """Past funding payments, oldest first.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            since_us: The first entries from this time on. Without it the newest
                ones.
            limit: Most entries to return.
        """
        answer = await self._call("funding_history", {
            "symbol": symbol,
            "since_us": since_us,
            "limit": limit,
        })
        return [r.read_funding_rate(one) for one in answer]

    async def open_interest(
        self,
        symbol: str,
    ) -> OpenInterest:
        """Open interest now.

        Args:
            symbol: Unified symbol, or the symbol of the exchange.
        """
        answer = await self._call("open_interest", {
            "symbol": symbol,
        })
        return r.read_open_interest(answer)

    async def open_interest_history(
        self,
        symbol: str,
        interval: Interval,
        *,
        since_us: Optional[int] = None,
        limit: int = 100,
    ) -> list[OpenInterest]:
        """Past open interest, oldest first.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            interval: Time between two entries.
            since_us: The first entries from this time on. Without it the newest
                ones.
            limit: Most entries to return.
        """
        answer = await self._call("open_interest_history", {
            "symbol": symbol,
            "interval": interval,
            "since_us": since_us,
            "limit": limit,
        })
        return [r.read_open_interest(one) for one in answer]

    async def balances(
        self,
    ) -> Balances:
        """Money of the account."""
        answer = await self._call("balances", {})
        return r.read_balances(answer)

    async def positions(
        self,
        *,
        symbol: Optional[str] = None,
    ) -> list[Position]:
        """Open positions of one symbol or of all.

        Args:
            symbol: Only this symbol.
        """
        answer = await self._call("positions", {
            "symbol": symbol,
        })
        return [r.read_position(one) for one in answer]

    async def set_leverage(
        self,
        symbol: str,
        leverage: int,
    ) -> None:
        """Set the leverage of a symbol. No error when it already has this value.

        Where the order rules list the contract under `leverage`, the exchange may
        keep no such setting: it is then remembered for the next orders of this client
        only.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            leverage: Leverage.
        """
        await self._call("set_leverage", {
            "symbol": symbol,
            "leverage": leverage,
        })

    async def set_margin_mode(
        self,
        symbol: str,
        margin_mode: MarginMode,
    ) -> None:
        """Set cross or isolated margin. No error when it is already set.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            margin_mode: Cross or isolated.
        """
        await self._call("set_margin_mode", {
            "symbol": symbol,
            "margin_mode": margin_mode,
        })

    async def position_mode(
        self,
        symbol: str,
    ) -> PositionMode:
        """Whether the account holds one position in this symbol or two. Most exchanges
        have one mode for the whole account.

        Args:
            symbol: Unified symbol, or the symbol of the exchange.
        """
        answer: PositionMode = await self._call("position_mode", {
            "symbol": symbol,
        })
        return answer

    async def set_position_mode(
        self,
        symbol: str,
        position_mode: PositionMode,
    ) -> None:
        """Change the position mode, for this symbol or for the whole account where the
        exchange has one mode. No error when it is already set.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            position_mode: One position per symbol, or a long and a short.
        """
        await self._call("set_position_mode", {
            "symbol": symbol,
            "position_mode": position_mode,
        })

    async def connect_orders(
        self,
    ) -> None:
        """Open the connection that orders go over, and wait until it is ready.

        Call it once at the start. The connection stays open and comes back by itself.
        Without this call the first order opens it and goes over HTTP, and so does
        every order that finds it closed.
        """
        await self._call("connect_orders", {})

    async def prepare_order(
        self,
        order: OrderRequest,
    ) -> PreparedOrder:
        """Check and round an order without sending it.

        Args:
            order: The order.
        """
        answer = await self._call("prepare_order", {
            "order": order,
        })
        return r.read_prepared_order(answer)

    async def place_order(
        self,
        order: OrderRequest,
    ) -> OrderAck:
        """Place an order.

        The size is rounded down to the step of the instrument. A buy price is rounded
        down and a sell price up. A take profit and a stop loss go with the order
        where the exchange allows it. Elsewhere a market entry is followed by separate
        reduce-only orders, and the answer says what became of each; a limit entry
        with exits is refused there.

        After the error `outcome_unknown` the order may exist. Read it with `order`
        and the client id from the error before trying again.

        Args:
            order: The order.
        """
        answer = await self._call("place_order", {
            "order": order,
        })
        return r.read_order_ack(answer)

    async def edit_order(
        self,
        symbol: str,
        *,
        order_id: Optional[str] = None,
        client_order_id: Optional[str] = None,
        quantity: Optional[Number] = None,
        price: Optional[Number] = None,
    ) -> EditAck:
        """Change the size or the price of an open order.

        Use the ids of the answer from now on: some exchanges replace the order with a
        new one.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            order_id: Id of the exchange. Give this or `client_order_id`.
            client_order_id: Your id of the order.
            quantity: New total size, with the part already filled.
            price: New limit price.
        """
        answer = await self._call("edit_order", {
            "symbol": symbol,
            "order_id": order_id,
            "client_order_id": client_order_id,
            "quantity": quantity,
            "price": price,
        })
        return r.read_edit_ack(answer)

    async def cancel_order(
        self,
        symbol: str,
        *,
        order_id: Optional[str] = None,
        client_order_id: Optional[str] = None,
    ) -> None:
        """Cancel an order. The error `order_not_found` when it is not open.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            order_id: Id of the exchange. Give this or `client_order_id`.
            client_order_id: Your id of the order.
        """
        await self._call("cancel_order", {
            "symbol": symbol,
            "order_id": order_id,
            "client_order_id": client_order_id,
        })

    async def cancel_all_orders(
        self,
        *,
        symbol: Optional[str] = None,
    ) -> None:
        """Cancel all open orders of one symbol or of all.

        Args:
            symbol: Only this symbol.
        """
        await self._call("cancel_all_orders", {
            "symbol": symbol,
        })

    async def order(
        self,
        symbol: str,
        *,
        order_id: Optional[str] = None,
        client_order_id: Optional[str] = None,
    ) -> Order:
        """State of an order.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            order_id: Id of the exchange. Give this or `client_order_id`.
            client_order_id: Your id of the order.
        """
        answer = await self._call("order", {
            "symbol": symbol,
            "order_id": order_id,
            "client_order_id": client_order_id,
        })
        return r.read_order(answer)

    async def open_orders(
        self,
        *,
        symbol: Optional[str] = None,
    ) -> list[Order]:
        """Open orders of one symbol or of all.

        Args:
            symbol: Only this symbol.
        """
        answer = await self._call("open_orders", {
            "symbol": symbol,
        })
        return [r.read_order(one) for one in answer]

    async def order_history(
        self,
        *,
        symbol: Optional[str] = None,
        since_us: Optional[int] = None,
        limit: int = 100,
    ) -> list[Order]:
        """Finished orders, oldest first.

        Args:
            symbol: Only this symbol. Some exchanges need one.
            since_us: The first entries from this time on. Without it the newest
                ones.
            limit: Most entries to return.
        """
        answer = await self._call("order_history", {
            "symbol": symbol,
            "since_us": since_us,
            "limit": limit,
        })
        return [r.read_order(one) for one in answer]

    async def fills(
        self,
        *,
        symbol: Optional[str] = None,
        since_us: Optional[int] = None,
        limit: int = 100,
    ) -> list[Fill]:
        """Executions, oldest first.

        Args:
            symbol: Only this symbol. Some exchanges need one.
            since_us: The first entries from this time on. Without it the newest
                ones.
            limit: Most entries to return.
        """
        answer = await self._call("fills", {
            "symbol": symbol,
            "since_us": since_us,
            "limit": limit,
        })
        return [r.read_fill(one) for one in answer]

    async def close_position(
        self,
        symbol: str,
        *,
        side: Optional[PositionSide] = None,
    ) -> list[ClosedPosition]:
        """Close the position of a symbol at the market price: both sides of a hedged
        account, or only `side`.

        The error `position_not_found` when there is nothing to close.

        Args:
            symbol: Symbol: `BTC/USDT` on spot, `BTC/USDT:USDT` for a perpetual.
            side: Only this side of a hedged account.
        """
        answer = await self._call("close_position", {
            "symbol": symbol,
            "side": side,
        })
        return [r.read_closed_position(one) for one in answer]

    async def open_position(
        self,
        entry: EntryRequest,
    ) -> OrderAck:
        """Set the leverage and open a position worth margin times leverage at the market
        price.

        Args:
            entry: The position to open.
        """
        answer = await self._call("open_position", {
            "entry": entry,
        })
        return r.read_order_ack(answer)

    def account_events(
        self,
        *,
        buffer: int = 1024,
    ) -> Stream[AccountEvent]:
        """Order changes and executions of the account as they happen.

        Args:
            buffer: Events that wait for a slow reader.
        """
        return self._stream(
            "account_events",
            {
                "buffer": buffer,
            },
            r.read_account_event,
        )

    def market_events(
        self,
        symbols: Sequence[str],
        *,
        trades: bool = True,
        book: bool = True,
        book_depth: Optional[int] = None,
        buffer: int = 1024,
    ) -> Stream[MarketEvent]:
        """Trades and order book changes as they happen. The stream connects again by
        itself. When the reader is slower than the market, events wait and none is
        dropped.

        Args:
            symbols: Unified symbols, or the symbols of the exchange.
            trades: Send trades.
            book: Send the order book: a snapshot, then changes.
            book_depth: Levels of the book. The nearest depth the exchange has is
                taken.
            buffer: Events that wait for a slow reader.
        """
        return self._stream(
            "market_events",
            {
                "symbols": symbols,
                "trades": trades,
                "book": book,
                "book_depth": book_depth,
                "buffer": buffer,
            },
            r.read_market_event,
        )
