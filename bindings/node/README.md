# tradersdk for JavaScript and TypeScript

One API for 24 crypto exchanges: prices, order books, orders, positions and account
streams, in Node.js and Bun. The work is done by the Rust library
[tradersdk](https://github.com/suenot/tradersdk); this package gives it typed promises.

```ts
import { Exchange } from "tradersdk";

const exchange = new Exchange("bybit", "swap");
const ticker = await exchange.ticker("BTC/USDT:USDT");
console.log(ticker.last);
```

`import` and `require` both work.

## Install

Node.js 20 or later, or Bun. The package is not on npm yet. Take it from the release:

```bash
npm install https://github.com/suenot/tradersdk/releases/download/v0.13.0/tradersdk-0.13.0.tgz
```

It works on Linux with glibc 2.28 or newer (x86-64, arm64), macOS 11 or newer and Windows (x86-64). For another platform [build it from the repository](https://github.com/suenot/tradersdk/blob/main/docs/BINDINGS.md#build-from-the-repository).

## Place an order

```ts
import { Exchange, ExchangeError, type OrderRequest } from "tradersdk";

const exchange = new Exchange("bybit", "swap", { credentials: { key, secret } });
await exchange.connectOrders();
const events = await exchange.accountEvents();

const order: OrderRequest = {
  symbol: "BTC/USDT:USDT",
  side: "buy",
  order_type: "limit",
  quantity: "0.001",
  price: "40000",
  client_order_id: crypto.randomUUID().replaceAll("-", ""),
};
try {
  const placed = await exchange.placeOrder(order);
  for await (const event of events) {
    if (event.type === "fill" && event.fill.order_id === placed.order_id) break;
  }
} catch (error) {
  if (error instanceof ExchangeError && error.kind === "outcome_unknown") {
    // The answer was lost. Look the order up before you send another one.
    const { client_order_id } = order;
    console.log(await exchange.order(order.symbol, { client_order_id }));
  }
  throw error;
} finally {
  exchange.close();
}
```

`connectOrders` opens the order connection in advance, so that the first order does not
wait for it. [examples/trade.mts](examples/trade.mts) is a whole program.

## What to know

- **Amounts are strings** such as `"0.001"`, because a JavaScript number is not exact.
  Calculate with a decimal library. A parameter may also be a number: `0.1 + 0.2` is
  sent as 0.3.
- **Times are microseconds** since 1970, as numbers. Their names end in `_us`.
- **Symbols** are `BTC/USDT` for spot and `BTC/USDT:USDT` for perpetual futures.
- **Names:** calls are in camelCase. Fields and options are spelled as in every other
  language of tradersdk, for example `client_order_id`.
- **Errors** are `ExchangeError`. `kind` says what went wrong and `retryable` whether the
  same call can work again.
- **Streams** are read with `for await`, and leaving the loop closes the stream. A stream
  that is being read keeps the process running; one that nobody reads does not.
- **Types** come with the package. Events are told apart by `event.type`.

`exchanges()` lists the exchanges. `exchange.info` says what one of them can do.

## Work on it

The types and calls are written from the Rust code. After a change there run
`cargo run -p tradersdk-bindgen`; do not edit `src/types.ts` or `src/calls.ts`.

```bash
bun install && bun run build:native --dev
bun run test
```

The tests run in Node.js and Bun on a mock exchange. No real one is contacted.
