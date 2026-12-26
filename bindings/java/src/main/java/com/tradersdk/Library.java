package com.tradersdk;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** The functions of tradersdk.h that this package uses. */
@SuppressWarnings("restricted")
final class Library {
    static final int OK = 0;
    static final int ENDED = 3;
    private static final int CANCELLED = 4;

    private static final String NAME = "tradersdk";
    private static final String FOLDER = "tradersdk-java-";

    private static Library loaded;

    /** Calls that the library has not answered yet. */
    private static final ConcurrentHashMap<Long, CompletableFuture<Answer>> WAITING =
            new ConcurrentHashMap<>();

    private static final AtomicLong LAST = new AtomicLong();

    private final Linker linker = Linker.nativeLinker();
    private final SymbolLookup symbols = find();
    private final MethodHandle free = function("free", null, ADDRESS);
    private final MethodHandle open = function("open", JAVA_INT, ADDRESS, ADDRESS, ADDRESS);
    private final MethodHandle close = function("close", null, JAVA_LONG);
    private final MethodHandle closeEvents = function("close_events", null, JAVA_LONG);
    private final MethodHandle cancel = function("cancel", null, JAVA_LONG);
    private final MethodHandle startCall =
            function("start_call", JAVA_LONG, JAVA_LONG, ADDRESS, ADDRESS, ADDRESS, ADDRESS);
    private final MethodHandle startSubscribe =
            function("start_subscribe", JAVA_LONG, JAVA_LONG, ADDRESS, ADDRESS, ADDRESS, ADDRESS);
    private final MethodHandle startNext =
            function("start_next", JAVA_LONG, JAVA_LONG, ADDRESS, ADDRESS);
    private final MemorySegment done;

    private Library() throws Throwable {
        var found = copy((MemorySegment) function("version", ADDRESS).invokeExact());
        // A library of another version would be read wrongly.
        if (!found.equals(Exchange.VERSION)) {
            throw new IllegalStateException(
                    "The library tradersdk has version %s, and this package needs %s."
                            .formatted(found, Exchange.VERSION));
        }
        var type = MethodType.methodType(
                void.class, MemorySegment.class, int.class, MemorySegment.class);
        done = linker.upcallStub(
                MethodHandles.lookup().findStatic(Library.class, "done", type),
                FunctionDescriptor.ofVoid(ADDRESS, JAVA_INT, ADDRESS),
                Arena.global());
    }

    /** The library. The first call loads it. */
    static synchronized Library load() {
        if (loaded == null) {
            try {
                loaded = new Library();
            } catch (Throwable error) {
                throw unchecked(error);
            }
        }
        return loaded;
    }

    private static SymbolLookup find() throws IOException {
        var file = System.getenv("TRADERSDK_LIBRARY");
        if (file != null && !file.isEmpty()) {
            return SymbolLookup.libraryLookup(Path.of(file), Arena.global());
        }
        var packed = "native/" + platform() + "/" + System.mapLibraryName(NAME);
        try (var library = Library.class.getResourceAsStream(packed)) {
            if (library != null) {
                return unpack(library);
            }
        }
        System.loadLibrary(NAME);
        return SymbolLookup.loaderLookup();
    }

    /** The name of this platform in the jar of a release. */
    private static String platform() {
        var system = System.getProperty("os.name");
        var processor = System.getProperty("os.arch");
        return (system.startsWith("Mac") ? "osx" : system.startsWith("Windows") ? "win" : "linux")
                + "-"
                + switch (processor) {
                    case "amd64", "x86_64" -> "x64";
                    case "aarch64" -> "arm64";
                    default -> processor;
                };
    }

    /** Loads the library of the jar. The system loads only from a file, so it becomes one. */
    private static SymbolLookup unpack(InputStream library) throws IOException {
        // Only this user can write to the new folder.
        var folder = Files.createTempDirectory(FOLDER);
        try {
            var file = folder.resolve(System.mapLibraryName(NAME));
            Files.copy(library, file);
            return SymbolLookup.libraryLookup(file, Arena.global());
        } finally {
            // A loaded library needs its file no more. Only Windows keeps it until the program
            // ends, so there the next program deletes it.
            if (!delete(folder)) {
                deleteOld(folder.getParent());
            }
        }
    }

    private static boolean delete(Path folder) {
        try {
            Files.deleteIfExists(folder.resolve(System.mapLibraryName(NAME)));
            Files.delete(folder);
            return true;
        } catch (IOException inUse) {
            return false;
        }
    }

    private static void deleteOld(Path temporary) throws IOException {
        // A younger one can belong to a program that is loading it now.
        var old = Instant.now().minus(Duration.ofHours(1));
        try (var folders = Files.newDirectoryStream(temporary, FOLDER + "*")) {
            for (var folder : folders) {
                if (Files.getLastModifiedTime(folder).toInstant().isBefore(old)) {
                    delete(folder);
                }
            }
        }
    }

    private MethodHandle function(String name, MemoryLayout result, MemoryLayout... arguments) {
        var symbol = symbols.find(NAME + "_" + name).orElseThrow();
        return linker.downcallHandle(
                symbol,
                result == null
                        ? FunctionDescriptor.ofVoid(arguments)
                        : FunctionDescriptor.of(result, arguments));
    }

    /** What {@code open} answers, and the number of the client. */
    record Opened(Answer answer, long client) {}

    Opened open(String config) {
        try (var arena = Arena.ofConfined()) {
            var client = arena.allocate(JAVA_LONG);
            var answer = arena.allocate(ADDRESS);
            var status = (int) open.invokeExact(arena.allocateFrom(config), client, answer);
            var text = answer.get(ADDRESS, 0);
            var opened = new Opened(new Answer(status, copy(text)), client.get(JAVA_LONG, 0));
            free.invokeExact(text);
            return opened;
        } catch (Throwable error) {
            throw unchecked(error);
        }
    }

    void close(long client) {
        try {
            close.invokeExact(client);
        } catch (Throwable error) {
            throw unchecked(error);
        }
    }

    void closeEvents(long events) {
        try {
            closeEvents.invokeExact(events);
        } catch (Throwable error) {
            throw unchecked(error);
        }
    }

    /** Starts a call at once. */
    Call call(long client, String method, String parameters) {
        return start(startCall, client, method, parameters);
    }

    Call subscribe(long client, String stream, String parameters) {
        return start(startSubscribe, client, stream, parameters);
    }

    private Call start(MethodHandle function, long client, String name, String parameters) {
        try (var arena = Arena.ofConfined()) {
            var call = new Call();
            call.started = (long) function.invokeExact(
                    client,
                    arena.allocateFrom(name),
                    arena.allocateFrom(parameters),
                    done,
                    MemorySegment.ofAddress(call.number));
            return call;
        } catch (Throwable error) {
            throw unchecked(error);
        }
    }

    Call next(long events) {
        try {
            var call = new Call();
            call.started = (long) startNext.invokeExact(
                    events, done, MemorySegment.ofAddress(call.number));
            return call;
        } catch (Throwable error) {
            throw unchecked(error);
        }
    }

    /** A call under way. */
    final class Call {
        private final long number = LAST.incrementAndGet();
        private final CompletableFuture<Answer> answer = new CompletableFuture<>();
        private long started;

        private Call() {
            WAITING.put(number, answer);
        }

        /** Waits for the answer. An interrupt ends the call. */
        Answer read() throws InterruptedException {
            try {
                return answer.get();
            } catch (InterruptedException interrupted) {
                try {
                    cancel.invokeExact(started);
                } catch (Throwable error) {
                    throw unchecked(error);
                }
                // The answer can be there already. A stream that has started must not be lost.
                var last = answer.join();
                if (last.status() == CANCELLED) {
                    throw interrupted;
                }
                Thread.currentThread().interrupt();
                return last;
            } catch (java.util.concurrent.ExecutionException error) {
                throw unchecked(error.getCause());
            }
        }

        /** Waits for the answer. A thread that is interrupted stays so. */
        Answer write() {
            return answer.join();
        }
    }

    /** The one tradersdk_done of this package. It runs on a thread of the library. */
    private static void done(MemorySegment context, int status, MemorySegment text) {
        // The library calls it once for each call. An exception here would end the program.
        var answer = WAITING.remove(context.address());
        try {
            answer.complete(new Answer(status, copy(text)));
        } catch (Throwable error) {
            answer.completeExceptionally(error);
        }
    }

    private static String copy(MemorySegment text) {
        return text.address() == 0 ? null : text.reinterpret(Long.MAX_VALUE).getString(0);
    }

    private static RuntimeException unchecked(Throwable error) {
        if (error instanceof Error serious) {
            throw serious;
        }
        return error instanceof RuntimeException known ? known : new IllegalStateException(error);
    }
}
