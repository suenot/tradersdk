namespace TraderSdk;

/// <summary>An exchange or the library refused a call, or nobody knows how the call ended.</summary>
/// <param name="error">What is known about it.</param>
public sealed class ExchangeException(ErrorInfo error) : Exception(Text(error))
{
    /// <inheritdoc cref="ErrorInfo.Kind"/>
    public ErrorKind Kind => error.Kind;

    /// <inheritdoc cref="ErrorInfo.Exchange"/>
    public string Exchange => error.Exchange;

    /// <inheritdoc cref="ErrorInfo.Code"/>
    public string? Code => error.Code;

    /// <inheritdoc cref="ErrorInfo.ClientOrderId"/>
    public string? ClientOrderId => error.ClientOrderId;

    /// <inheritdoc cref="ErrorInfo.RetryAfterUs"/>
    public long? RetryAfterUs => error.RetryAfterUs;

    /// <inheritdoc cref="ErrorInfo.Retryable"/>
    public bool Retryable => error.Retryable;

    private static string Text(ErrorInfo error)
    {
        var code = error.Code is null ? "" : $" ({error.Code})";
        return $"{error.Exchange}: {error.Kind}{code}: {error.Message}";
    }
}
