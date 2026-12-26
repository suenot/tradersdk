using System.Text.Json.Serialization.Metadata;

namespace TraderSdk;

/// <summary>
/// Events as they happen, for <c>await foreach</c>. None is dropped: they wait for the reader.
/// After you leave a loop, another one goes on with the next event. Dispose of the subscription
/// to end it: a loop that waits then ends too.
/// </summary>
/// <typeparam name="T">What happens.</typeparam>
public sealed class Subscription<T> : IAsyncEnumerable<T>, IDisposable
{
    private readonly ulong _number;
    private readonly JsonTypeInfo<T> _reader;

    internal Subscription(ulong number, JsonTypeInfo<T> reader)
    {
        _number = number;
        _reader = reader;
    }

    /// <summary>Ends a subscription that nobody has disposed of.</summary>
    ~Subscription() => Library.CloseEvents(_number);

    /// <summary>Reads the events until the subscription ends.</summary>
    /// <param name="cancellationToken">Ends the loop with an exception. The subscription goes on.</param>
    /// <returns>The events.</returns>
    public async IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var answer = await Library.NextAsync(_number, cancellationToken).ConfigureAwait(false);
            if (answer.Status == Library.Ended)
            {
                yield break;
            }

            yield return answer.Read(_reader);
        }
    }

    /// <summary>Ends the subscription.</summary>
    public void Dispose()
    {
        Library.CloseEvents(_number);
        GC.SuppressFinalize(this);
    }
}
