using System.Diagnostics;
using System.Text.Json;
using Xunit;

namespace TraderSdk.Tests;

/// <summary>The package on the mock exchange. Run it with scripts/test_csharp.sh.</summary>
public sealed class ExchangeTests : IDisposable
{
    private const string Symbol = "BTC/USDT:USDT";
    private static readonly TimeSpan Soon = TimeSpan.FromSeconds(5);

    private readonly Exchange _exchange = Mock();

    private static CancellationToken Stop => TestContext.Current.CancellationToken;

    public void Dispose() => _exchange.Dispose();

    private static Exchange Mock() => new(
        ExchangeName.Bybit,
        MarketType.Swap,
        new Credentials { Key = "test-key", Secret = "test-secret" },
        httpHost: Environment.GetEnvironmentVariable("MOCK_HTTP_HOST"),
        wsHost: Environment.GetEnvironmentVariable("MOCK_WS_HOST"));

    private static OrderRequest Market(decimal quantity = 0.001m, string? clientOrderId = null) => new()
    {
        Symbol = Symbol,
        Side = OrderSide.Buy,
        OrderType = OrderType.Market,
        Quantity = quantity,
        ClientOrderId = clientOrderId,
    };

    [Fact]
    public void Has_the_version_of_the_library() =>
        Assert.Equal(
            Exchange.SdkVersion,
            typeof(Exchange).Assembly.GetName().Version?.ToString(3));

    [Fact]
    public void Opens_every_exchange()
    {
        Assert.Equal(24, Enum.GetValues<ExchangeName>().Length);
        foreach (var name in Enum.GetValues<ExchangeName>())
        {
            foreach (var marketType in Enum.GetValues<MarketType>())
            {
                try
                {
                    using var exchange = new Exchange(name, marketType);
                    Assert.Equal((name, marketType), (exchange.Info.Name, exchange.Info.MarketType));
                }
                catch (ExchangeException error)
                {
                    Assert.Equal(ErrorKind.Unsupported, error.Kind);
                }
            }
        }
    }

    [Fact]
    public void Refuses_wrong_settings()
    {
        var error = Assert.Throws<ExchangeException>(
            () => new Exchange((ExchangeName)999, MarketType.Spot));
        Assert.Equal((ErrorKind.InvalidRequest, "tradersdk"), (error.Kind, error.Exchange));
    }

    [Fact]
    public void Does_not_show_secrets()
    {
        var credentials = new Credentials { Key = "test-key", Secret = "test-secret" };
        Assert.Equal("Credentials(hidden)", $"{credentials}");
        var partner = new Partner { Id = "id", Name = "name", Key = "test-key" };
        Assert.DoesNotContain("test-", $"{partner}", StringComparison.Ordinal);
    }

    [Fact]
    public async Task Gives_exact_prices()
    {
        var ticker = await _exchange.TickerAsync(Symbol, Stop);
        Assert.Equal((Symbol, 47112.9m), (ticker.Symbol, ticker.Last));
        var book = await _exchange.OrderBookAsync(Symbol, depth: 5, Stop);
        Assert.True(book.Asks[0].Price > book.Bids[0].Price);
    }

    [Fact]
    public async Task Answers_every_reading_call()
    {
        Assert.True(await _exchange.ServerTimeAsync(Stop) > 1_600_000_000_000_000);
        await _exchange.PingAsync(Stop);
        Assert.Equal("BTC", (await _exchange.InstrumentAsync(Symbol, Stop)).Base);
        Assert.NotEmpty(await _exchange.InstrumentsAsync(Stop));
        await _exchange.BestPricesAsync(Symbol, Stop);
        Assert.NotEmpty(await _exchange.CandlesAsync(Symbol, Interval.M1, limit: 2, cancellationToken: Stop));
        Assert.NotEmpty(await _exchange.PublicTradesAsync(Symbol, cancellationToken: Stop));
        await _exchange.FundingRateAsync(Symbol, Stop);
        await _exchange.FundingHistoryAsync(Symbol, cancellationToken: Stop);
        await _exchange.OpenInterestAsync(Symbol, Stop);
        await _exchange.OpenInterestHistoryAsync(Symbol, Interval.H1, cancellationToken: Stop);
        await _exchange.BalancesAsync(Stop);
        Assert.NotEmpty(await _exchange.PositionsAsync(cancellationToken: Stop));
        Assert.True(Enum.IsDefined(await _exchange.PositionModeAsync(Symbol, Stop)));
        await _exchange.OpenOrdersAsync(Symbol, Stop);
        await _exchange.OrderHistoryAsync(Symbol, cancellationToken: Stop);
        await _exchange.FillsAsync(Symbol, cancellationToken: Stop);
    }

    [Fact]
    public async Task Places_changes_and_cancels_an_order()
    {
        await _exchange.ConnectOrdersAsync(Stop);
        var request = new OrderRequest
        {
            Symbol = Symbol,
            Side = OrderSide.Buy,
            OrderType = OrderType.Limit,
            Quantity = 0.0100m,
            Price = 40000,
            ClientOrderId = "csharp-1",
        };
        Assert.Equal(0.01m, (await _exchange.PrepareOrderAsync(request, Stop)).Quantity);
        var placed = await _exchange.PlaceOrderAsync(request, Stop);
        Assert.Equal("csharp-1", placed.ClientOrderId);
        var order = await _exchange.OrderAsync(Symbol, placed.OrderId, cancellationToken: Stop);
        Assert.Equal((40000, 0.01m), (order.Price, order.Quantity));
        await _exchange.EditOrderAsync(Symbol, placed.OrderId, price: 40001, cancellationToken: Stop);
        await _exchange.CancelOrderAsync(Symbol, clientOrderId: "csharp-1", cancellationToken: Stop);
        order = await _exchange.OrderAsync(Symbol, clientOrderId: "csharp-1", cancellationToken: Stop);
        Assert.Equal(OrderStatus.Cancelled, order.Status);
    }

    [Fact]
    public async Task Says_in_an_error_what_to_do()
    {
        var symbol = await Assert.ThrowsAsync<ExchangeException>(
            () => _exchange.TickerAsync("NOPE/USDT:USDT", Stop));
        Assert.Equal(ErrorKind.SymbolNotFound, symbol.Kind);
        var funds = await Assert.ThrowsAsync<ExchangeException>(
            () => _exchange.PlaceOrderAsync(Market(100), Stop));
        Assert.Equal((ErrorKind.InsufficientFunds, "110007", false), (funds.Kind, funds.Code, funds.Retryable));
        Assert.StartsWith("bybit: InsufficientFunds (110007): ", funds.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Names_the_order_whose_answer_was_lost()
    {
        var error = await Assert.ThrowsAsync<ExchangeException>(
            () => _exchange.PlaceOrderAsync(Market(clientOrderId: "lost-csharp"), Stop));
        Assert.Equal((ErrorKind.OutcomeUnknown, "lost-csharp"), (error.Kind, error.ClientOrderId));
        var found = await _exchange.OrderAsync(Symbol, clientOrderId: "lost-csharp", cancellationToken: Stop);
        Assert.Equal("lost-csharp", found.ClientOrderId);
    }

    [Fact]
    public async Task Does_not_start_a_cancelled_call()
    {
        var cancelled = new CancellationToken(canceled: true);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => _exchange.TickerAsync(Symbol, cancelled));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => _exchange.PlaceOrderAsync(Market(clientOrderId: "never-csharp"), cancelled));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(
            () => _exchange.AccountEventsAsync(cancellationToken: cancelled));
        var error = await Assert.ThrowsAsync<ExchangeException>(
            () => _exchange.OrderAsync(Symbol, clientOrderId: "never-csharp", cancellationToken: Stop));
        Assert.Equal(ErrorKind.OrderNotFound, error.Kind);
    }

    [Fact]
    public async Task Waits_for_an_order_that_is_sent()
    {
        using var source = new CancellationTokenSource();
        var placed = _exchange.PlaceOrderAsync(Market(), source.Token);
        await source.CancelAsync();
        Assert.NotEmpty((await placed.WaitAsync(Soon, Stop)).OrderId);
    }

    [Fact]
    public async Task Refuses_calls_after_dispose()
    {
        var closed = Mock();
        closed.Dispose();
        closed.Dispose();
        await Assert.ThrowsAsync<ExchangeException>(() => closed.TickerAsync(Symbol, Stop));
    }

    [Fact]
    public async Task Still_answers_a_call_made_before_dispose()
    {
        var closed = Mock();
        var placed = closed.PlaceOrderAsync(Market(), Stop);
        closed.Dispose();
        Assert.NotEmpty((await placed.WaitAsync(Soon, Stop)).OrderId);
    }

    [Fact]
    public async Task Answers_many_calls_at_once()
    {
        var calls = Enumerable.Range(0, 200).Select(_ => _exchange.TickerAsync(Symbol, Stop));
        Assert.All(await Task.WhenAll(calls), ticker => Assert.Equal(Symbol, ticker.Symbol));
    }

    [Fact]
    public async Task Tells_about_an_order_of_the_account()
    {
        using var events = await _exchange.AccountEventsAsync(cancellationToken: Stop);
        var placed = await _exchange.PlaceOrderAsync(Market(), Stop);
        var fill = await events.OfType<AccountFillEvent>()
            .FirstAsync(change => change.Fill.OrderId == placed.OrderId, Stop)
            .AsTask()
            .WaitAsync(Soon, Stop);
        Assert.Equal((0.001m, 47110.5m), (fill.Fill.Quantity, fill.Fill.Price));
    }

    [Fact]
    public async Task Sends_trades_and_the_book()
    {
        using var events = await _exchange.MarketEventsAsync([Symbol], cancellationToken: Stop);
        var trades = new List<MarketTradeEvent>();
        var books = new List<MarketBookEvent>();
        using var late = CancellationTokenSource.CreateLinkedTokenSource(Stop);
        late.CancelAfter(Soon);
        await foreach (var change in events.WithCancellation(late.Token))
        {
            switch (change)
            {
                case MarketTradeEvent trade:
                    trades.Add(trade);
                    break;
                case MarketBookEvent book:
                    books.Add(book);
                    break;
                default:
                    break;
            }

            if (trades.Count > 0 && books.Count > 1)
            {
                break;
            }
        }

        Assert.Equal((Symbol, 47110.5m), (trades[0].Symbol, trades[0].Price));
        Assert.Equal([BookUpdateKind.Snapshot, BookUpdateKind.Delta], books.Select(book => book.Kind));
        Assert.Equal(9007199254740993UL, books[1].LastSequence);
    }

    [Fact]
    public async Task Goes_on_after_a_cancelled_loop()
    {
        using var events = await _exchange.AccountEventsAsync(cancellationToken: Stop);
        using var source = new CancellationTokenSource();
        var first = events.FirstAsync(source.Token).AsTask();
        await source.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(Soon, Stop));
        await _exchange.PlaceOrderAsync(Market(), Stop);
        await events.FirstAsync(Stop).AsTask().WaitAsync(Soon, Stop);
    }

    [Fact]
    public async Task Wakes_the_reader_when_it_ends()
    {
        var events = await _exchange.AccountEventsAsync(cancellationToken: Stop);
        var count = events.CountAsync(Stop).AsTask();
        await Task.Delay(50, Stop);
        events.Dispose();
        Assert.Equal(0, await count.WaitAsync(Soon, Stop));
    }

    [Fact]
    public async Task Goes_on_when_the_exchange_is_disposed_of()
    {
        var other = Mock();
        using var events = await other.AccountEventsAsync(cancellationToken: Stop);
        other.Dispose();
        await _exchange.PlaceOrderAsync(Market(), Stop);
        await events.FirstAsync(Stop).AsTask().WaitAsync(Soon, Stop);
    }

    [Fact]
    public async Task Refuses_a_wrong_subscription()
    {
        var error = await Assert.ThrowsAsync<ExchangeException>(
            () => _exchange.MarketEventsAsync(["NOPE/USDT:USDT"], cancellationToken: Stop));
        Assert.Equal(ErrorKind.SymbolNotFound, error.Kind);
        await Assert.ThrowsAsync<ExchangeException>(
            () => _exchange.MarketEventsAsync([], cancellationToken: Stop));
    }

    [Theory]
    [InlineData("subscription")]
    [InlineData("reader")]
    [InlineData("order")]
    [InlineData("no library")]
    public async Task Ends_the_program(string work)
    {
        var file = Path.Combine(AppContext.BaseDirectory, "Exit.dll");
        var start = new ProcessStartInfo("dotnet", [file, work])
        {
            RedirectStandardError = true,
            RedirectStandardOutput = true,
        };
        if (work == "no library")
        {
            start.Environment["TRADERSDK_LIBRARY"] = "/no/such/library";
        }

        using var program = Process.Start(start)!;
        var errors = program.StandardError.ReadToEndAsync(Stop);
        var output = await program.StandardOutput.ReadToEndAsync(Stop);
        await program.WaitForExitAsync(Stop);
        Assert.Equal((0, "", "end"), (program.ExitCode, await errors, output.Trim()));
    }
}
