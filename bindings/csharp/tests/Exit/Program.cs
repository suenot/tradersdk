// Ends while the library still has work, or without the library. The tests start it.
using TraderSdk;

if (args[0] == "no library")
{
    try
    {
        using var _ = new Exchange(ExchangeName.Bybit, MarketType.Swap);
    }
    catch (DllNotFoundException)
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        Console.WriteLine("end");
    }

    return;
}

var exchange = new Exchange(
    ExchangeName.Bybit,
    MarketType.Swap,
    new Credentials { Key = "test-key", Secret = "test-secret" },
    httpHost: Environment.GetEnvironmentVariable("MOCK_HTTP_HOST"),
    wsHost: Environment.GetEnvironmentVariable("MOCK_WS_HOST"));

Task work = args[0] switch
{
    "subscription" => exchange.MarketEventsAsync(["BTC/USDT:USDT"]),
    "reader" => ReadAsync(),
    "order" => exchange.PlaceOrderAsync(new OrderRequest
    {
        Symbol = "BTC/USDT:USDT",
        Side = OrderSide.Buy,
        OrderType = OrderType.Market,
        Quantity = 0.001m,
    }),
    _ => throw new ArgumentException($"no such work: {args[0]}"),
};
if (args[0] == "subscription")
{
    await work;
}

Console.WriteLine("end");

async Task ReadAsync()
{
    await foreach (var _ in await exchange.AccountEventsAsync())
    {
    }
}
