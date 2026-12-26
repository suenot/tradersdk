// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/** What went wrong, in terms a caller can act on. */
public enum ErrorKind implements Word {
    /** No connection could be made. The request never reached the exchange. */
    NETWORK("network"),

    /** A read got no answer in time. */
    TIMEOUT("timeout"),

    /** The exchange answered that it cannot serve the request now. */
    UNAVAILABLE("unavailable"),

    /** The key, the signature or the timestamp was refused, or there is no key. */
    AUTHENTICATION("authentication"),

    /** The key is valid and lacks the permission, or the IP is not allowed. */
    PERMISSION_DENIED("permission_denied"),

    /** Too many requests. The error says how long to wait, when it is known. */
    RATE_LIMITED("rate_limited"),

    /** Not enough balance or margin. */
    INSUFFICIENT_FUNDS("insufficient_funds"),

    /** The exchange does not list the symbol, or the symbol is ambiguous. */
    SYMBOL_NOT_FOUND("symbol_not_found"),

    /** No order with this id. */
    ORDER_NOT_FOUND("order_not_found"),

    /** The order breaks the rules of the instrument. Nothing was sent. */
    INVALID_ORDER("invalid_order"),

    /** The exchange received the order and refused it. */
    ORDER_REJECTED("order_rejected"),

    /** No open position to act on. */
    POSITION_NOT_FOUND("position_not_found"),

    /** The answer could not be read. */
    INVALID_RESPONSE("invalid_response"),

    /**
     * The call itself is wrong: a parameter is missing, misspelled or out of range. Nothing was
     * sent.
     */
    INVALID_REQUEST("invalid_request"),

    /** The adapter or the exchange cannot do this. Nothing was sent. */
    UNSUPPORTED("unsupported"),

    /**
     * A request that changes state was sent and its result is unknown.
     *
     * <p>The order may exist. Look it up by the {@code client_order_id} of the error before sending
     * another one.
     */
    OUTCOME_UNKNOWN("outcome_unknown"),

    /** The WebSocket connection failed or closed. */
    WEB_SOCKET("web_socket"),

    /** Another error reported by the exchange. */
    EXCHANGE("exchange"),

    /** Anything else. */
    OTHER("other");

    private final String text;

    ErrorKind(String text) {
        this.text = text;
    }

    /** The word of the API. */
    @Override
    public String text() {
        return text;
    }
}
