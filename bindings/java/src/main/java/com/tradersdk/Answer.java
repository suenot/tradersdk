package com.tradersdk;

import java.util.function.Function;

/** What a call of the library ended with. The text is JSON. */
record Answer(int status, String text) {
    /** The value, or an exception for an error. */
    <T> T read(Function<Object, T> reader) {
        var value = Json.read(text);
        if (status != Library.OK) {
            throw new ExchangeException(Wire.errorInfo(value));
        }
        return value == null ? null : reader.apply(value);
    }
}
