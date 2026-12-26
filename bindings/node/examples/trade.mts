/**
 * Read a price, place an order and see it arrive on the stream of the account.
 *
 * It needs a key. scripts/test_node.sh runs it on a mock exchange.
 */
import { Exchange, ExchangeError, type Credentials, type ExchangeName } from "tradersdk";

async function trade(name: ExchangeName, credentials: Credentials): Promise<void> {
  const exchange = new Exchange(name, "swap", {
    credentials,
    http_host: process.env["MOCK_HTTP_HOST"],
    ws_host: process.env["MOCK_WS_HOST"],
  });
  // An id of your own finds the order even when its answer is lost.
  const client_order_id = crypto.randomUUID().replaceAll("-", "");
  try {
    const ticker = await exchange.ticker("BTC/USDT:USDT");
    console.log("last price", ticker.last);

    await exchange.connectOrders();
    const events = await exchange.accountEvents();
    const placed = await exchange.placeOrder({
      symbol: "BTC/USDT:USDT",
      side: "buy",
      order_type: "market",
      quantity: "0.001",
      client_order_id,
    });
    console.log("order", placed.order_id);
    for await (const event of events) {
      if (event.type === "fill" && event.fill.order_id === placed.order_id) {
        console.log("bought", event.fill.quantity, "at", event.fill.price);
        break;
      }
    }
  } catch (error) {
    if (error instanceof ExchangeError && error.kind === "outcome_unknown") {
      console.log("look the order up before a new one:", client_order_id);
    }
    throw error;
  } finally {
    exchange.close();
  }
}

await trade((process.env["EXCHANGE"] ?? "bybit") as ExchangeName, {
  key: process.env["API_KEY"] ?? "",
  secret: process.env["API_SECRET"] ?? "",
});
