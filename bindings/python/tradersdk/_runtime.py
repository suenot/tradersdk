"""What the calls stand on: the connection, the streams and the errors."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Generator, Iterable, Mapping
from dataclasses import fields, is_dataclass
from decimal import Decimal
from types import TracebackType
from typing import Any, Generic, Optional, TypeVar

from . import _native
from ._read import read_error_info, read_exchange_info
from ._types import ErrorInfo, ErrorKind, ExchangeInfo

E = TypeVar("E")
Self = TypeVar("Self", bound="Connection")


class ExchangeError(Exception):
    """An error of a call. `kind` says what went wrong."""

    def __init__(self, info: ErrorInfo) -> None:
        super().__init__(info)
        self.info = info
        """The whole error."""

    @property
    def kind(self) -> ErrorKind:
        """What went wrong."""
        return self.info.kind

    @property
    def exchange(self) -> str:
        """Name of the exchange, or `tradersdk` when no exchange is part of it."""
        return self.info.exchange

    @property
    def code(self) -> Optional[str]:
        """Code of the exchange."""
        return self.info.code

    @property
    def message(self) -> str:
        """Text of the exchange or of the library."""
        return self.info.message

    @property
    def client_order_id(self) -> Optional[str]:
        """Your id of the order that the error is about. After `outcome_unknown` look
        the order up by it before you send another one.
        """
        return self.info.client_order_id

    @property
    def retry_after_us(self) -> Optional[int]:
        """How long to wait before the next request."""
        return self.info.retry_after_us

    @property
    def retryable(self) -> bool:
        """Whether the same call can work when it is repeated."""
        return self.info.retryable

    def __str__(self) -> str:
        code = f" ({self.code})" if self.code else ""
        return f"{self.exchange}: {self.kind}{code}: {self.message}"


def failed(failure: _native.Failure) -> ExchangeError:
    return ExchangeError(read_error_info(json.loads(failure.args[0])))


def plain(name: str, value: Any) -> Any:
    """A value as JSON has it. Fields that are None are left out."""
    if value is None or isinstance(value, (str, int)):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"{name} is {value}, which is no amount")
        return format(value, "f")
    if isinstance(value, float):
        raise TypeError(
            f"{name} is a float, and a float is not exact: pass a Decimal or a str"
        )
    if is_dataclass(value) and not isinstance(value, type):
        value = {one.name: getattr(value, one.name) for one in fields(value)}
    if isinstance(value, Mapping):
        return {
            key: plain(key, one) for key, one in value.items() if one is not None
        }
    if isinstance(value, Iterable):
        return [plain(name, one) for one in value]
    raise TypeError(f"{name} cannot be of the type {type(value).__name__}")


class Connection:
    """The part of an exchange that is the same for every call."""

    def __init__(self, settings: Mapping[str, Any]) -> None:
        text = json.dumps(plain("settings", settings))
        try:
            self._client = _native.Client(text)
        except _native.Failure as failure:
            raise failed(failure) from None
        self.info: ExchangeInfo = read_exchange_info(json.loads(self._client.info))
        """What the exchange can do."""

    async def _call(self, name: str, params: Mapping[str, Any]) -> Any:
        text = json.dumps(plain(name, params))
        try:
            answer = await self._client.call(name, text)
        except _native.Failure as failure:
            raise failed(failure) from None
        return json.loads(answer)

    def _stream(
        self, name: str, params: Mapping[str, Any], read: Callable[[Any], E]
    ) -> Stream[E]:
        return Stream(self._client, name, json.dumps(plain(name, params)), read)

    def close(self) -> None:
        """Close the connections. A call under way still gets its answer, and open
        streams stay open until they are closed.
        """
        self._client.close()

    async def __aenter__(self: Self) -> Self:
        return self

    async def __aexit__(
        self,
        kind: Optional[type[BaseException]],
        error: Optional[BaseException],
        trace: Optional[TracebackType],
    ) -> None:
        self.close()

    def __repr__(self) -> str:
        info = self.info
        return f"<{type(self).__name__} {info.name} {info.market_type}>"


class Stream(Generic[E]):
    """Events in the order they happen.

    It opens when it is awaited, entered or first read. Open the events of the account
    before you send an order, or the first of them are missed:

        async with exchange.account_events() as events:
            await exchange.place_order(order)
            async for event in events:
                ...
    """

    def __init__(
        self, client: _native.Client, name: str, params: str, read: Callable[[Any], E]
    ) -> None:
        self._client = client
        self._name = name
        self._params = params
        self._read = read
        self._events: Optional[_native.Events] = None
        self._opening: Optional[asyncio.Lock] = None
        self._closing: Optional[asyncio.Future[None]] = None
        self._closed = False

    async def _open(self) -> Stream[E]:
        # A lock belongs to the loop that runs now.
        self._opening = self._opening or asyncio.Lock()
        async with self._opening:
            if self._events is None and not self._closed:
                opening = self._client.subscribe(self._name, self._params)
                self._closing = asyncio.get_running_loop().create_future()
                # `close` ends the wait too.
                either: set[asyncio.Future[Any]] = {opening, self._closing}
                try:
                    await asyncio.wait(either, return_when=asyncio.FIRST_COMPLETED)
                    if opening.done():
                        self._events = opening.result()
                        if self._closed:
                            self._events.close()
                except _native.Failure as failure:
                    raise failed(failure) from None
                finally:
                    self._closing = None
                    opening.cancel()
        return self

    def __await__(self) -> Generator[Any, None, Stream[E]]:
        return self._open().__await__()

    async def __aenter__(self) -> Stream[E]:
        return await self._open()

    async def __aexit__(
        self,
        kind: Optional[type[BaseException]],
        error: Optional[BaseException],
        trace: Optional[TracebackType],
    ) -> None:
        self.close()

    def __aiter__(self) -> Stream[E]:
        return self

    async def __anext__(self) -> E:
        if self._events is None:
            await self._open()
        while self._events is not None and not self._closed:
            event = self._events.take()
            if event is not None:
                return self._read(json.loads(event))
            if not await self._events.ready():
                break
        raise StopAsyncIteration

    def close(self) -> None:
        """Close the stream. A reader that waits for an event is done then, also when the
        stream was not open yet."""
        self._closed = True
        if self._events is not None:
            self._events.close()
        if self._closing is not None and not self._closing.done():
            self._closing.set_result(None)
