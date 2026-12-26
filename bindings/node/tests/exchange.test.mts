/** The package on the mock exchange. Run it with scripts/test_node.sh. */
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { after, before, describe, it } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { inspect } from "node:util";
import * as tradersdk from "tradersdk";
import {
  Exchange,
  ExchangeError,
  type ExchangeOptions,
  type MarketBookEvent,
  type MarketTradeEvent,
  type OrderRequest,
} from "tradersdk";

const SYMBOL = "BTC/USDT:USDT";

function mock(options: ExchangeOptions = {}): Exchange {
  return new Exchange("bybit", "swap", {
    credentials: { key: "test-key", secret: "test-secret" },
    http_host: process.env["MOCK_HTTP_HOST"],
    ws_host: process.env["MOCK_WS_HOST"],
    ...options,
  });
}

function market(quantity: string | number = "0.001", more: Partial<OrderRequest> = {}): OrderRequest {
  return { symbol: SYMBOL, side: "buy", order_type: "market", quantity, ...more };
}

/** The ExchangeError that the call ends with. */
async function refusal(call: () => unknown): Promise<ExchangeError> {
  try {
    await call();
  } catch (error) {
    assert.ok(error instanceof ExchangeError, String(error));
    return error;
  }
  return assert.fail("no error");
}

/** Fail instead of waiting for ever. */
async function soon<T>(promise: Promise<T>): Promise<T> {
  const stop = new AbortController();
  const late = sleep(5000, undefined, { signal: stop.signal }).then(() => assert.fail("too late"));
  late.catch(() => {});
  try {
    return await Promise.race([promise, late]);
  } finally {
    stop.abort();
  }
}

describe("settings", () => {
  it("knows itself", () => {
    assert.equal(tradersdk.exchanges().length, 24);
    assert.ok(tradersdk.exchanges().includes("binance"));
    const file = new URL("../../package.json", import.meta.url);
    const { version } = JSON.parse(readFileSync(file, "utf8")) as { version: string };
    assert.equal(tradersdk.version, version);
  });

  it("is one package for import and require", () => {
    const required = createRequire(import.meta.url)("tradersdk") as typeof tradersdk;
    assert.equal(required.Exchange, Exchange);
    assert.equal(required.ExchangeError, ExchangeError);
  });

  it("opens every exchange", async () => {
    for (const name of tradersdk.exchanges()) {
      for (const marketType of ["spot", "swap"] as const) {
        try {
          const { info } = new Exchange(name, marketType);
          assert.deepEqual([info.name, info.market_type], [name, marketType]);
        } catch (error) {
          assert.ok(error instanceof ExchangeError, String(error));
          assert.equal(error.kind, "unsupported", name);
        }
      }
    }
  });

  it("refuses wrong settings", async () => {
    // @ts-expect-error There is no such exchange.
    const name = await refusal(() => new Exchange("nowhere", "spot"));
    assert.equal(name.exchange, "tradersdk");
    // @ts-expect-error There is no such market.
    const marketType = await refusal(() => new Exchange("bybit", "futures"));
    assert.equal(marketType.kind, "invalid_request");
    // @ts-expect-error There is no such option.
    const option = await refusal(() => new Exchange("bybit", "swap", { test_net: true }));
    assert.equal(option.kind, "invalid_request");
  });

  it("does not show secrets", () => {
    assert.doesNotMatch(inspect(mock(), { depth: null, showHidden: true }), /test-/);
  });
});

describe("calls", () => {
  let exchange: Exchange;
  before(() => {
    exchange = mock();
  });
  after(() => exchange.close());

  it("gives exact prices", async () => {
    const ticker = await exchange.ticker(SYMBOL);
    assert.equal(ticker.symbol, SYMBOL);
    assert.equal(typeof ticker.last, "string");
    const book = await exchange.orderBook(SYMBOL, { depth: 5 });
    assert.ok(Number(book.asks[0]?.price) > Number(book.bids[0]?.price));
  });

  it("answers every reading call", async () => {
    assert.ok((await exchange.serverTime()) > 1_600_000_000_000_000);
    await exchange.ping();
    assert.equal((await exchange.instrument(SYMBOL)).base, "BTC");
    assert.ok((await exchange.instruments()).length > 0);
    await exchange.bestPrices(SYMBOL);
    assert.ok((await exchange.candles(SYMBOL, "1m", { limit: 2 })).length > 0);
    assert.ok((await exchange.publicTrades(SYMBOL)).length > 0);
    await exchange.fundingRate(SYMBOL);
    await exchange.fundingHistory(SYMBOL);
    await exchange.openInterest(SYMBOL);
    await exchange.openInterestHistory(SYMBOL, "1h");
    await exchange.balances();
    assert.ok((await exchange.positions()).length > 0);
    assert.ok(["one_way", "hedge"].includes(await exchange.positionMode(SYMBOL)));
    await exchange.openOrders({ symbol: SYMBOL });
    await exchange.orderHistory({ symbol: SYMBOL });
    await exchange.fills({ symbol: SYMBOL });
  });

  it("places, changes and cancels an order", async () => {
    await exchange.connectOrders();
    const request: OrderRequest = {
      symbol: SYMBOL,
      side: "buy",
      order_type: "limit",
      quantity: "0.0100",
      price: 40000,
      client_order_id: "node-1",
    };
    assert.equal((await exchange.prepareOrder(request)).symbol, SYMBOL);
    const placed = await exchange.placeOrder(request);
    assert.equal(placed.client_order_id, "node-1");
    const { order_id } = placed;
    const order = await exchange.order(SYMBOL, { order_id });
    assert.deepEqual([Number(order.price), Number(order.quantity)], [40000, 0.01]);
    await exchange.editOrder(SYMBOL, { order_id, price: "40001" });
    await exchange.cancelOrder(SYMBOL, { client_order_id: "node-1" });
    const { status } = await exchange.order(SYMBOL, { client_order_id: "node-1" });
    assert.equal(status, "cancelled");
  });

  it("says in an error what to do", async () => {
    const symbol = await refusal(() => exchange.ticker("NOPE/USDT:USDT"));
    assert.equal(symbol.kind, "symbol_not_found");
    const funds = await refusal(() => exchange.placeOrder(market("100")));
    assert.deepEqual([funds.kind, funds.code], ["insufficient_funds", "110007"]);
    assert.equal(funds.retryable, false);
    assert.match(String(funds), /^ExchangeError: bybit: insufficient_funds \(110007\): /);
  });

  it("shows the caller in an error", async () => {
    async function theCaller(): Promise<void> {
      await exchange.ticker("NOPE/USDT:USDT");
    }
    const { stack } = await refusal(theCaller);
    // Bun has no frames before an await.
    if (!process.versions["bun"]) {
      assert.match(String(stack), /theCaller/);
    }
  });

  it("names the order whose answer was lost", async () => {
    const order = market(undefined, { client_order_id: "lost-node" });
    const error = await refusal(() => exchange.placeOrder(order));
    assert.deepEqual([error.kind, error.client_order_id], ["outcome_unknown", "lost-node"]);
    const found = await exchange.order(SYMBOL, { client_order_id: "lost-node" });
    assert.equal(found.client_order_id, "lost-node");
  });

  it("takes numbers for what was typed", async () => {
    const quantity = async (typed: string | number) =>
      Number((await exchange.prepareOrder(market(typed))).quantity);
    assert.equal(await quantity(0.1 + 0.2), 0.3);
    assert.equal(await quantity("3e-3"), 0.003);
    for (const wrong of [NaN, Infinity]) {
      await assert.rejects(exchange.prepareOrder(market(wrong)), {
        name: "TypeError",
        message: `quantity is ${wrong}`,
      });
    }
    const error = await refusal(() => exchange.prepareOrder(market("a lot")));
    assert.equal(error.kind, "invalid_request");
  });

  it("refuses calls after close", async () => {
    const closed = mock();
    closed.close();
    await refusal(() => closed.ticker(SYMBOL));
  });

  it("still answers a call made before it was closed", async () => {
    const closed = mock();
    const placed = closed.placeOrder(market());
    closed.close();
    assert.ok((await soon(placed)).order_id);
  });
});

describe("streams", () => {
  let exchange: Exchange;
  before(() => {
    exchange = mock();
  });
  after(() => exchange.close());

  it("tells about an order of the account", async () => {
    const events = await exchange.accountEvents();
    const placed = await exchange.placeOrder(market());
    for await (const event of events) {
      if (event.type === "fill" && event.fill.order_id === placed.order_id) {
        assert.equal(Number(event.fill.quantity), 0.001);
        break;
      }
    }
    // Leaving the loop has closed the stream.
    assert.deepEqual(await soon(events.next()), { done: true, value: undefined });
  });

  it("sends trades and the book", async () => {
    const trades: MarketTradeEvent[] = [];
    const books: MarketBookEvent[] = [];
    const events = await exchange.marketEvents([SYMBOL]);
    while (trades.length < 1 || books.length < 2) {
      const { value: event } = await soon(events.next());
      if (event?.type === "trade") {
        trades.push(event);
      } else if (event?.type === "book") {
        books.push(event);
      }
    }
    events.close();
    assert.deepEqual([trades[0]?.symbol, trades[0]?.price], [SYMBOL, "47110.5"]);
    assert.deepEqual(books.map((book) => book.kind), ["snapshot", "delta"]);
    // The number does not fit into a number of JavaScript.
    assert.equal(books[1]?.last_sequence, "9007199254740993");
  });

  it("wakes the reader when it closes", async () => {
    const events = await exchange.accountEvents();
    const next = events.next();
    await sleep(50);
    events.close();
    assert.equal((await soon(next)).done, true);
  });

  it("stays open when the exchange closes", async () => {
    const other = mock();
    const events = await other.accountEvents();
    other.close();
    await exchange.placeOrder(market());
    assert.equal((await soon(events.next())).done, false);
    events.close();
  });

  it("refuses a wrong stream", async () => {
    const error = await refusal(() => exchange.marketEvents(["NOPE/USDT:USDT"]));
    assert.equal(error.kind, "symbol_not_found");
    await refusal(() => exchange.marketEvents([]));
  });
});

/** The process must end while the library still has work. */
describe("exit", () => {
  const program = fileURLToPath(new URL("exit.mjs", import.meta.url));
  for (const work of ["stream", "reader", "order", "worker"]) {
    it(`ends with work left: ${work}`, () => {
      const options = { encoding: "utf8", timeout: 30_000 } as const;
      const done = spawnSync(process.execPath, [program, work], options);
      assert.deepEqual([done.status, done.stderr], [0, ""]);
      assert.equal(done.stdout, "end\n");
    });
  }
});
