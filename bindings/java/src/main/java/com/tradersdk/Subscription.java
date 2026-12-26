package com.tradersdk;

import java.lang.ref.Cleaner;
import java.lang.ref.Reference;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.concurrent.CancellationException;
import java.util.function.Function;

/**
 * Events as they happen, for a {@code for} loop. None is dropped: they wait for the reader.
 *
 * <p>After you leave a loop, another one goes on with the next event. Close the subscription to end
 * it: a loop that waits then ends too. When the thread is interrupted, the loop ends with a {@link
 * CancellationException}, the thread stays interrupted and the subscription goes on.
 *
 * @param <T> What happens.
 */
public final class Subscription<T> implements Iterable<T>, AutoCloseable {
    private final Library library;
    private final long number;
    private final Function<Object, T> reader;
    private final Cleaner.Cleanable closing;

    Subscription(Library library, long number, Function<Object, T> reader) {
        this.library = library;
        this.number = number;
        this.reader = reader;
        closing = Client.CLEANER.register(this, closing(library, number));
    }

    private static Runnable closing(Library library, long number) {
        return () -> library.closeEvents(number);
    }

    /**
     * Reads the events until the subscription ends.
     *
     * @return the events. {@code hasNext} waits for the next one.
     */
    @Override
    public Iterator<T> iterator() {
        return new Iterator<>() {
            private T event;

            @Override
            public boolean hasNext() {
                if (event == null) {
                    event = read();
                }
                return event != null;
            }

            @Override
            public T next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                var next = event;
                event = null;
                return next;
            }
        };
    }

    /** The next event, or null at the end. */
    private T read() {
        try {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            var answer = library.next(number).read();
            return answer.status() == Library.ENDED ? null : answer.read(reader);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw (CancellationException) new CancellationException().initCause(interrupted);
        } finally {
            Reference.reachabilityFence(this);
        }
    }

    /** Ends the subscription. */
    @Override
    public void close() {
        closing.clean();
    }
}
