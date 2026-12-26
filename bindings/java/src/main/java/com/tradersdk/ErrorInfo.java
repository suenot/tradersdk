// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * An error of a call.
 *
 * @param kind What went wrong.
 * @param exchange Name of the exchange, or {@code tradersdk} when no exchange is part of it.
 * @param code Code of the exchange. Can be null.
 * @param message Text of the exchange or of the library.
 * @param clientOrderId Your id of the order that the error is about. After
 *     {@code outcome_unknown} look the order up by it before you send another one. Can be null.
 * @param retryAfterUs How long to wait before the next request. Can be null.
 * @param retryable Whether the same call can work when it is repeated. Never true when an order
 *     may have been placed.
 */
public record ErrorInfo(
        ErrorKind kind,
        String exchange,
        String code,
        String message,
        String clientOrderId,
        Long retryAfterUs,
        boolean retryable) {}
