// Read a price, place an order and see it arrive on the stream of the account.
//
// It needs a key. scripts/test_csharp.sh runs it on a mock exchange.
using TraderSdk;

const string Symbol = "BTC/USDT:USDT";

var name = Enum.Parse<ExchangeName>(Setting("EXCHANGE") ?? "bybit", ignoreCase: true);
using var exchange = new Exchange(
    name,
    MarketType.Swap,
    new Credentials { Key = Setting("API_KEY") ?? "", Secret = Setting("API_SECRET") ?? "" },
    httpHost: Setting("MOCK_HTTP_HOST"),
    wsHost: Setting("MOCK_WS_HOST"));

var ticker = await exchange.TickerAsync(Symbol);
Console.WriteLine($"last price {ticker.Last}");

await exchange.ConnectOrdersAsync();
using var events = await exchange.AccountEventsAsync();
var order = new OrderRequest
{
    Symbol = Symbol,
    Side = OrderSide.Buy,
    OrderType = OrderType.Market,
    Quantity = 0.001m,
    // An id of your own finds the order even when its answer is lost.
    ClientOrderId = Guid.NewGuid().ToString("N"),
};
try
{
    var placed = await exchange.PlaceOrderAsync(order);
    Console.WriteLine($"order {placed.OrderId}");
    await foreach (var change in events)
    {
        if (change is AccountFillEvent { Fill: var fill } && fill.OrderId == placed.OrderId)
        {
            Console.WriteLine($"bought {fill.Quantity} at {fill.Price}");
            break;
        }
    }
}
catch (ExchangeException error) when (error.Kind == ErrorKind.OutcomeUnknown)
{
    Console.WriteLine($"look the order up before a new one: {order.ClientOrderId}");
    throw;
}

static string? Setting(string name) => Environment.GetEnvironmentVariable(name);
