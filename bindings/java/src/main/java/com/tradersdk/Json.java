package com.tradersdk;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * The JSON of the library. A text, a flag, a whole number, a list and an object become a
 * {@code String}, a {@code Boolean}, a {@code Long}, a {@code List} and {@code Fields}. The library
 * writes a number with a fraction as a text.
 */
final class Json {
    private final String text;
    private int at;

    private Json(String text) {
        this.text = text;
    }

    static Object read(String text) {
        return new Json(text).value();
    }

    static String write(Object value) {
        var text = new StringBuilder();
        write(value, text);
        return text.toString();
    }

    static Void nothing(Object value) {
        return null;
    }

    static Boolean flag(Object value) {
        return (Boolean) value;
    }

    static String text(Object value) {
        return (String) value;
    }

    static BigDecimal decimal(Object value) {
        return new BigDecimal((String) value);
    }

    static Long integer(Object value) {
        return (Long) value;
    }

    static Integer count(Object value) {
        return Math.toIntExact((Long) value);
    }

    /** A sequence number takes all 64 bits, so it is a text in JSON. */
    static Long sequence(Object value) {
        return Long.parseUnsignedLong((String) value);
    }

    static <T extends Word> T word(T[] words, Object value) {
        for (var word : words) {
            if (word.text().equals(value)) {
                return word;
            }
        }
        throw new IllegalStateException("unknown word: " + value);
    }

    static <T> Function<Object, List<T>> list(Function<Object, T> reader) {
        return value -> ((List<?>) value).stream().<T>map(reader).toList();
    }

    private Object value() {
        return switch (next()) {
            case '{' -> object();
            case '[' -> array();
            case '"' -> string();
            case 't' -> skip(4, true);
            case 'f' -> skip(5, false);
            case 'n' -> skip(4, null);
            default -> number();
        };
    }

    /** The next character that is not a space. */
    private char next() {
        while (Character.isWhitespace(text.charAt(at))) {
            at++;
        }
        return text.charAt(at);
    }

    private Object skip(int length, Object value) {
        at += length;
        return value;
    }

    private Fields object() {
        var fields = new Fields();
        at++;
        while (next() != '}') {
            if (text.charAt(at) == ',') {
                at++;
                next();
            }
            var name = string();
            next();
            at++;
            fields.set(name, value());
        }
        at++;
        return fields;
    }

    private List<Object> array() {
        var items = new ArrayList<>();
        at++;
        while (next() != ']') {
            if (text.charAt(at) == ',') {
                at++;
            }
            items.add(value());
        }
        at++;
        return items;
    }

    private String string() {
        var start = ++at;
        while (text.charAt(at) != '"' && text.charAt(at) != '\\') {
            at++;
        }
        if (text.charAt(at) == '"') {
            return text.substring(start, at++);
        }
        var string = new StringBuilder(text.substring(start, at));
        for (var letter = text.charAt(at++); letter != '"'; letter = text.charAt(at++)) {
            string.append(letter == '\\' ? escaped() : letter);
        }
        return string.toString();
    }

    private char escaped() {
        var letter = text.charAt(at++);
        return switch (letter) {
            case 'b' -> '\b';
            case 'f' -> '\f';
            case 'n' -> '\n';
            case 'r' -> '\r';
            case 't' -> '\t';
            case 'u' -> (char) Integer.parseInt(text, at, at += 4, 16);
            default -> letter;
        };
    }

    private Long number() {
        var start = at;
        while (at < text.length() && "-0123456789".indexOf(text.charAt(at)) >= 0) {
            at++;
        }
        return Long.parseLong(text, start, at, 10);
    }

    private static void write(Object value, StringBuilder text) {
        switch (value) {
            case Fields fields -> {
                var separator = '{';
                for (var field : fields.values.entrySet()) {
                    text.append(separator);
                    write(field.getKey(), text);
                    text.append(':');
                    write(field.getValue(), text);
                    separator = ',';
                }
                text.append(separator == '{' ? "{}" : "}");
            }
            case List<?> items -> {
                var separator = '[';
                for (var item : items) {
                    text.append(separator);
                    write(item, text);
                    separator = ',';
                }
                text.append(separator == '[' ? "[]" : "]");
            }
            case Word word -> write(word.text(), text);
            case BigDecimal number -> write(number.toPlainString(), text);
            case String string -> {
                text.append('"');
                for (var letter : string.toCharArray()) {
                    if (letter < ' ') {
                        text.append(String.format("\\u%04x", (int) letter));
                    } else {
                        text.append(letter == '"' || letter == '\\' ? "\\" : "").append(letter);
                    }
                }
                text.append('"');
            }
            default -> text.append(value);
        }
    }
}
