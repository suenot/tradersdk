# tradersdk for C#

Trade on 24 crypto exchanges with the same calls, on spot and perpetual markets. The work is done by the Rust library [tradersdk](https://github.com/suenot/tradersdk); this package loads it when your program runs.

- Every call is a `Task`, and events arrive with `await foreach`.
- Prices and sizes are `decimal` and keep the digits of the exchange. Times are in microseconds.
- Orders go over the WebSocket of the exchange where it has one.
- No reflection, so it works with trimming and native AOT.

```csharp
using TraderSdk;

using var exchange = new Exchange(ExchangeName.Bybit, MarketType.Swap);
var ticker = await exchange.TickerAsync("BTC/USDT:USDT");
Console.WriteLine(ticker.Last);
```

## Install

There is no release of this package yet. Build the library from the repository with Rust, and tell your program where it is:

```bash
git clone https://github.com/suenot/tradersdk
cd tradersdk
cargo build --release -p tradersdk-ffi
export TRADERSDK_LIBRARY="$PWD/target/release/libtradersdk.so"   # .dylib on macOS
```

In your own project:

```bash
dotnet add reference /path/to/tradersdk/bindings/csharp/src/TraderSdk/TraderSdk.csproj
```

Without `TRADERSDK_LIBRARY` the library is looked for next to the program, then where the system keeps libraries. The library and the package must have the same version; another one is refused.

It needs .NET 10 or newer.

## Place an order

```csharp
using var exchange = new Exchange(
    ExchangeName.Bybit,
    MarketType.Swap,
    new Credentials { Key = key, Secret = secret });

// Open the connection for orders now, not with the first order.
await exchange.ConnectOrdersAsync();
using var events = await exchange.AccountEventsAsync();

var placed = await exchange.PlaceOrderAsync(new OrderRequest
{
    Symbol = "BTC/USDT:USDT",
    Side = OrderSide.Buy,
    OrderType = OrderType.Limit,
    Quantity = 0.001m,
    Price = 60000,
    StopLoss = new ExitTrigger { TriggerPrice = 58000 },
});
await foreach (var change in events)
{
    if (change is AccountFillEvent { Fill: var fill } && fill.OrderId == placed.OrderId)
    {
        Console.WriteLine($"bought {fill.Quantity} at {fill.Price}");
        break;
    }
}
```

[examples/Trade](examples/Trade/Program.cs) is the whole program.

## Errors

Every error of an exchange is an `ExchangeException`. Its `Kind` is the same on all exchanges, and `Code` is the one of the exchange.

```csharp
var order = request with { ClientOrderId = Guid.NewGuid().ToString("N") };
try
{
    await exchange.PlaceOrderAsync(order);
}
catch (ExchangeException error) when (error.Kind == ErrorKind.OutcomeUnknown)
{
    // The order may exist. Look it up before you send another one.
    var found = await exchange.OrderAsync(order.Symbol, clientOrderId: order.ClientOrderId);
    Console.WriteLine(found.Status);
}
```

## What to know

- **A cancelled token** ends a read at once. An order, a cancel or a change of a setting is not sent with a cancelled token; once it is sent, the call waits for its result, because nobody would know otherwise whether it went through.
- **What is not there** is `null` or an empty list.
- **Events** are records, one type for each thing that can happen: `switch` on them. Read them without long breaks: none is dropped, they wait.
- **A subscription** goes on when you leave a loop, and the next loop reads the next event. It ends when you dispose of it, not when you dispose of the exchange.
- **Keys** are never printed: `ToString` gives `Credentials(hidden)`.
- Any number of threads can use one exchange.

## Work on it

`Types.cs`, `Calls.cs` and `Version.props` are written by `cargo run -p tradersdk-bindgen`. [docs/BINDINGS.md](../../docs/BINDINGS.md) explains how. The tests run on a mock exchange:

```bash
./scripts/test_csharp.sh
```
