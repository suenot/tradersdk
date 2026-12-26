// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param side Only this side of a hedged account.
 */
public record ClosePositionOptions(PositionSide side) {
    /** Sets only what must be given. */
    public ClosePositionOptions() {
        this(null);
    }

    /**
     * Copies this with another value.
     *
     * @param side Only this side of a hedged account.
     * @return the copy
     */
    public ClosePositionOptions withSide(PositionSide side) {
        return new ClosePositionOptions(side);
    }
}
