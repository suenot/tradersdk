/** A program that ends while the library still has work. Its argument names the work. */
import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { isMainThread, Worker, workerData } from "node:worker_threads";
import { Exchange } from "tradersdk";

const SYMBOL = "BTC/USDT:USDT";
const exchange = new Exchange("bybit", "swap", {
  credentials: { key: "test-key", secret: "test-secret" },
  http_host: process.env["MOCK_HTTP_HOST"],
  ws_host: process.env["MOCK_WS_HOST"],
});

const work: Record<string, () => Promise<void>> = {
  // Nobody reads this stream any more, so it does not hold the process.
  async stream() {
    await (await exchange.marketEvents([SYMBOL])).next();
  },
  async reader() {
    void (await exchange.accountEvents()).next();
    await sleep(50);
    setImmediate(() => process.exit());
  },
  async order() {
    void exchange.placeOrder({
      symbol: SYMBOL,
      side: "buy",
      order_type: "market",
      quantity: "0.001",
    });
    setImmediate(() => process.exit());
  },
  async worker() {
    const worker = new Worker(fileURLToPath(import.meta.url), { workerData: "stream" });
    const [code] = (await once(worker, "exit")) as [number];
    // The end of the other thread changes nothing here.
    await exchange.ticker(SYMBOL);
    process.exitCode = code;
  },
};

await work[isMainThread ? String(process.argv[2]) : (workerData as string)]?.();
if (isMainThread) {
  console.log("end");
}
