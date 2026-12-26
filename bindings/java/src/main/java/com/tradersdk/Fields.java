package com.tradersdk;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Function;

/** The fields of a JSON object. A field without a value is left out. */
final class Fields {
    final Map<String, Object> values = new LinkedHashMap<>();

    Fields set(String name, Object value) {
        if (value != null) {
            values.put(name, value);
        }
        return this;
    }

    <T> Fields set(String name, T value, Function<T, Fields> writer) {
        return set(name, value == null ? null : writer.apply(value));
    }

    <T> T get(String name, Function<Object, T> reader) {
        var value = values.get(name);
        return value == null ? null : reader.apply(value);
    }
}
