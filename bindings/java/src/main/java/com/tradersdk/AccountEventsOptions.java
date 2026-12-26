// Written by tradersdk-bindgen. Do not edit.
package com.tradersdk;

/**
 * What can be left out. What you do not set is null.
 *
 * @param buffer Events that wait for a slow reader. Default: 1024.
 */
public record AccountEventsOptions(Integer buffer) {
    /** Sets only what must be given. */
    public AccountEventsOptions() {
        this(null);
    }

    /**
     * Copies this with another value.
     *
     * @param buffer Events that wait for a slow reader. Default: 1024.
     * @return the copy
     */
    public AccountEventsOptions withBuffer(int buffer) {
        return new AccountEventsOptions(buffer);
    }
}
