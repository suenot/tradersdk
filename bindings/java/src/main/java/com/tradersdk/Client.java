package com.tradersdk;

import java.lang.ref.Cleaner;
import java.lang.ref.Reference;
import java.util.function.Function;

/** An exchange that the library has opened. */
final class Client {
    /** Closes what nobody has closed. */
    static final Cleaner CLEANER = Cleaner.create();

    private final Library library = Library.load();
    private final ExchangeInfo info;
    private final long number;
    private final Cleaner.Cleanable closing;

    Client(Fields config) {
        var opened = library.open(Json.write(config));
        info = opened.answer().read(Wire::exchangeInfo);
        number = opened.client();
        closing = CLEANER.register(this, closing(library, number));
    }

    /** It must not hold the client, or the client would never be left. */
    private static Runnable closing(Library library, long number) {
        return () -> library.close(number);
    }

    ExchangeInfo info() {
        return info;
    }

    void close() {
        closing.clean();
    }

    /** Makes a call that changes nothing. An interrupt ends it. */
    <T> T read(String method, Fields parameters, Function<Object, T> reader)
            throws InterruptedException {
        return call(method, parameters).read().read(reader);
    }

    /**
     * Makes a call that changes something. Once it is sent, an interrupt does not end it: nobody
     * would know whether it went through.
     */
    <T> T write(String method, Fields parameters, Function<Object, T> reader)
            throws InterruptedException {
        return call(method, parameters).write().read(reader);
    }

    private Library.Call call(String method, Fields parameters) throws InterruptedException {
        stopWhenInterrupted();
        try {
            return library.call(number, method, Json.write(parameters));
        } finally {
            Reference.reachabilityFence(this);
        }
    }

    <T> Subscription<T> subscribe(String stream, Fields parameters, Function<Object, T> reader)
            throws InterruptedException {
        stopWhenInterrupted();
        try {
            var call = library.subscribe(number, stream, Json.write(parameters));
            return new Subscription<>(library, call.read().read(Json::integer), reader);
        } finally {
            Reference.reachabilityFence(this);
        }
    }

    private static void stopWhenInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
    }
}
