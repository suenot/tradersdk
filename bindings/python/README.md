# tradersdk for Python

One API for 24 crypto exchanges: prices, order books, orders, positions and account
streams. The work is done by the Rust library [tradersdk](https://github.com/suenot/tradersdk);
this package gives it typed asyncio calls.

```python
import asyncio
from tradersdk import Exchange

async def main():
    async with Exchange("bybit", "swap") as exchange:
        ticker = await exchange.ticker("BTC/USDT:USDT")
        print(ticker.last)

asyncio.run(main())
```

## Install

Python 3.9 or later. The package is not on PyPI yet. Take it from the release:

```bash
pip install tradersdk==0.13.0 --no-index --find-links https://github.com/suenot/tradersdk/releases/expanded_assets/v0.13.0
```

There are wheels for Linux with glibc 2.28 or newer (x86-64, arm64), macOS 11 or newer and Windows (x86-64). For another platform [build it from the repository](https://github.com/suenot/tradersdk/blob/main/docs/BINDINGS.md#build-from-the-repository).

## Place an order

```python
from uuid import uuid4

from tradersdk import Credentials, Exchange, ExchangeError, OrderRequest

order = OrderRequest(
    "BTC/USDT:USDT", "buy", "limit",
    quantity="0.001", price="40000", client_order_id=uuid4().hex,
)
async with Exchange("bybit", "swap", credentials=Credentials(key, secret)) as exchange:
    await exchange.connect_orders()
    async with exchange.account_events() as events:
        try:
            placed = await exchange.place_order(order)
        except ExchangeError as error:
            if error.kind == "outcome_unknown":
                # The answer was lost. Look the order up before you send another one.
                found = await exchange.order(order.symbol, client_order_id=order.client_order_id)
            raise
        async for event in events:
            if event.type == "fill" and event.fill.order_id == placed.order_id:
                break
```

`connect_orders` opens the order connection in advance, so that the first order does not
wait for it. [examples/trade.py](examples/trade.py) is a whole program.

## What to know

- **Amounts are `Decimal`.** Parameters take a `Decimal`, a `str` or an `int`. A `float`
  is refused, because it is not exact.
- **Times are microseconds** since 1970, as `int`. Their names end in `_us`.
- **Symbols** are `BTC/USDT` for spot and `BTC/USDT:USDT` for perpetual futures.
- **Errors** are `ExchangeError`. `kind` says what went wrong and `retryable` whether the
  same call can work again.
- **Cancelling** a task that places, changes or cancels an order does not take the request
  back. It still reaches the exchange.
- **Types** come with the package: `mypy --strict` and editors know every field. Events are
  told apart by `event.type`.

`tradersdk.exchanges()` lists the exchanges. `exchange.info` says what one of them can do.

## Work on it

The types and calls are written from the Rust code. After a change there run
`cargo run -p tradersdk-bindgen`; do not edit `_types.py`, `_read.py` or `_calls.py`.

```bash
pip install ./bindings/python mypy
./scripts/test_python.sh
```

The tests run on a mock exchange. No real one is contacted.
