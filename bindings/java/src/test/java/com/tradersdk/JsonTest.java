package com.tradersdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.math.BigDecimal;
import java.util.List;
import org.junit.jupiter.api.Test;

final class JsonTest {
    @Test
    void readsWhatItWrites() {
        var texts = List.of(
                "", "a \"b\" \\ c", "line\nand\ttab\u0001", "цена €", "\uD83D\uDE80");
        var value = new Fields()
                .set("texts", texts)
                .set("empty", List.of())
                .set("fields", new Fields())
                .set("flag", true)
                .set("number", Long.MIN_VALUE)
                .set("nothing", null);
        var read = (Fields) Json.read(Json.write(value));
        assertEquals(texts, read.get("texts", Json.list(Json::text)));
        assertEquals(List.of(), read.get("empty", Json.list(Json::text)));
        assertEquals(0, ((Fields) read.values.get("fields")).values.size());
        assertEquals(true, read.get("flag", Json::flag));
        assertEquals(Long.MIN_VALUE, read.get("number", Json::integer));
        assertNull(read.get("nothing", Json::text));
    }

    @Test
    void readsSpacesAndEscapes() {
        var text =
                " { \"a\" : [ 1 , null , false ] , \"b\\/\" : \"\\u20ac\\b\" } ";
        var read = (Fields) Json.read(text);
        assertEquals("€\b", read.get("b/", Json::text));
        assertEquals(3, ((List<?>) read.values.get("a")).size());
    }

    @Test
    void keepsNumbersExact() {
        assertEquals("\"0.00000001\"", Json.write(new BigDecimal("1E-8")));
        assertEquals(new BigDecimal("1.10"), Json.decimal("1.10"));
        assertEquals(-1L, Json.sequence("18446744073709551615"));
    }
}
