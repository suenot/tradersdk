// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

import java.math.BigDecimal;

/**
 * One order sent to close a position. It has either {@code order} or {@code error}.
 *
 * @param side Side of the position.
 * @param quantity Size the order closes.
 * @param order The placed order. Can be null.
 * @param error Why the order was not placed. The position may still be open. Can be null.
 */
public record ClosedPosition(
        PositionSide side,
        BigDecimal quantity,
        OrderAck order,
        ErrorInfo error) {}
