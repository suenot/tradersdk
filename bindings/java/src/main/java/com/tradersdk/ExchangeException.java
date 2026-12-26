package com.tradersdk;

/** An exchange or the library refused a call, or nobody knows how the call ended. */
public final class ExchangeException extends RuntimeException {
    private static final long serialVersionUID = 1;

    private final ErrorKind kind;
    private final String exchange;
    private final String code;
    private final String clientOrderId;
    private final Long retryAfterUs;
    private final boolean retryable;

    ExchangeException(ErrorInfo error) {
        super(text(error));
        kind = error.kind();
        exchange = error.exchange();
        code = error.code();
        clientOrderId = error.clientOrderId();
        retryAfterUs = error.retryAfterUs();
        retryable = error.retryable();
    }

    private static String text(ErrorInfo error) {
        var code = error.code() == null ? "" : " (" + error.code() + ")";
        return error.exchange() + ": " + error.kind().text() + code + ": " + error.message();
    }

    /** What went wrong. */
    public ErrorKind kind() {
        return kind;
    }

    /** Name of the exchange, or {@code tradersdk} when no exchange is part of it. */
    public String exchange() {
        return exchange;
    }

    /** Code of the exchange, or null. */
    public String code() {
        return code;
    }

    /**
     * Your id of the order that the error is about, or null. After {@link
     * ErrorKind#OUTCOME_UNKNOWN} look the order up by it before you send another one.
     */
    public String clientOrderId() {
        return clientOrderId;
    }

    /** How long to wait before the next request in microseconds, or null. */
    public Long retryAfterUs() {
        return retryAfterUs;
    }

    /**
     * Whether the same call can work when it is repeated. Never true when an order may have been
     * placed.
     */
    public boolean retryable() {
        return retryable;
    }
}
