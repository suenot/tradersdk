using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace TraderSdk;

/// <summary>
/// One market of one exchange. Any number of threads can use it at once. Dispose of it to close
/// its connections: a call under way still gets its answer, and a subscription goes on until you
/// dispose of it too.
/// </summary>
public sealed partial class Exchange : IDisposable
{
    private readonly ulong _client;

    private Exchange(ExchangeConfig config)
    {
        Library.CheckVersion();
        var text = JsonSerializer.Serialize(config, Json.Default.ExchangeConfig);
        Info = Library.Open(text, out _client).Read(Json.Default.ExchangeInfo);
    }

    /// <summary>Closes the connections of an exchange that nobody has disposed of.</summary>
    ~Exchange()
    {
        // Without a client the library may be missing, and an exception here ends the program.
        if (_client != 0)
        {
            Library.Close(_client);
        }
    }

    /// <summary>What this exchange can do.</summary>
    public ExchangeInfo Info { get; }

    /// <summary>Closes the connections.</summary>
    public void Dispose()
    {
        Library.Close(_client);
        GC.SuppressFinalize(this);
    }

    /// <summary>Makes a call that changes nothing. It ends when it is cancelled.</summary>
    private async Task<T> ReadAsync<TParams, T>(
        string method,
        TParams parameters,
        JsonTypeInfo<TParams> writer,
        JsonTypeInfo<T> reader,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var text = JsonSerializer.Serialize(parameters, writer);
        var call = Library.CallAsync(_client, method, text, cancellationToken);
        GC.KeepAlive(this);
        return (await call.ConfigureAwait(false)).Read(reader);
    }

    /// <summary>
    /// Makes a call that changes something. It cannot be cancelled once it is sent: nobody would
    /// know whether it went through.
    /// </summary>
    private Task<T> WriteAsync<TParams, T>(
        string method,
        TParams parameters,
        JsonTypeInfo<TParams> writer,
        JsonTypeInfo<T> reader,
        CancellationToken cancellationToken) =>
        cancellationToken.IsCancellationRequested
            ? Task.FromCanceled<T>(cancellationToken)
            : ReadAsync(method, parameters, writer, reader, CancellationToken.None);

    private async Task<Subscription<T>> SubscribeAsync<TParams, T>(
        string stream,
        TParams parameters,
        JsonTypeInfo<TParams> writer,
        JsonTypeInfo<T> reader,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var text = JsonSerializer.Serialize(parameters, writer);
        var call = Library.SubscribeAsync(_client, stream, text, cancellationToken);
        GC.KeepAlive(this);
        var answer = await call.ConfigureAwait(false);
        answer.ThrowIfError();
        return new Subscription<T>(ulong.Parse(answer.Text, CultureInfo.InvariantCulture), reader);
    }
}
