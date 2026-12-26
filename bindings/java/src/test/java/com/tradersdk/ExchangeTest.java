package com.tradersdk;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The package on the mock exchange. Run it with scripts/test_java.sh. */
@Timeout(20)
final class ExchangeTest {
    static final String SYMBOL = "BTC/USDT:USDT";

    private final Exchange exchange = mock();

    @AfterEach
    void close() {
        exchange.close();
    }

    static Exchange mock() {
        var options = new ExchangeOptions()
                .withCredentials(new Credentials("test-key", "test-secret"))
                .withHttpHost(System.getenv("MOCK_HTTP_HOST"))
                .withWsHost(System.getenv("MOCK_WS_HOST"));
        return new Exchange(ExchangeName.BYBIT, MarketType.SWAP, options);
    }

    static OrderRequest market(BigDecimal quantity) {
        return new OrderRequest(SYMBOL, OrderSide.BUY, OrderType.MARKET).withQuantity(quantity);
    }

    private static OrderRequest market() {
        return market(new BigDecimal("0.001"));
    }

    /** Work of a thread of its own. */
    private static <T> Work<T> start(Callable<T> work) {
        var result = new FutureTask<>(work);
        return new Work<>(Thread.startVirtualThread(result), result);
    }

    private record Work<T>(Thread thread, FutureTask<T> result) {
        T get() throws Exception {
            return result.get(5, TimeUnit.SECONDS);
        }

        Throwable error() {
            return assertThrows(ExecutionException.class, this::get).getCause();
        }
    }

    private static ExchangeException refused(Callable<?> call) {
        return assertThrows(ExchangeException.class, call::call);
    }

    private static void assertPrice(String expected, BigDecimal price) {
        assertEquals(0, new BigDecimal(expected).compareTo(price), () -> expected + " " + price);
    }

    @Test
    void hasTheVersionOfTheLibrary() throws Exception {
        assertEquals(System.getProperty("project.version"), Exchange.VERSION);
        var readme = Files.readString(Path.of("README.md"));
        assertTrue(readme.contains("<version>" + Exchange.VERSION + "</version>"));
    }

    @Test
    void opensEveryExchange() {
        assertEquals(24, ExchangeName.values().length);
        for (var name : ExchangeName.values()) {
            for (var marketType : MarketType.values()) {
                try (var opened = new Exchange(name, marketType)) {
                    assertEquals(name, opened.info().name());
                    assertEquals(marketType, opened.info().marketType());
                } catch (ExchangeException error) {
                    assertEquals(ErrorKind.UNSUPPORTED, error.kind());
                }
            }
        }
    }

    @Test
    void refusesWrongSettings() {
        var options = new ExchangeOptions().withHttpHost("");
        var error = refused(() -> new Exchange(null, MarketType.SPOT, options));
        assertEquals(ErrorKind.INVALID_REQUEST, error.kind());
        assertEquals("tradersdk", error.exchange());
    }

    @Test
    void doesNotShowSecrets() {
        var credentials = new Credentials("test-key", "test-secret");
        assertEquals("Credentials(hidden)", credentials.toString());
        var options = new ExchangeOptions().withCredentials(credentials);
        assertFalse(options.toString().contains("test-"), options::toString);
        var partner = new Partner("id", "name", "test-key");
        assertFalse(partner.toString().contains("test-"), partner::toString);
    }

    @Test
    void givesExactPrices() throws Exception {
        var ticker = exchange.ticker(SYMBOL);
        assertEquals(SYMBOL, ticker.symbol());
        assertPrice("47112.9", ticker.last());
        var book = exchange.orderBook(SYMBOL, new OrderBookOptions().withDepth(5));
        assertTrue(book.asks().getFirst().price().compareTo(book.bids().getFirst().price()) > 0);
    }

    @Test
    void answersEveryReadingCall() throws Exception {
        assertTrue(exchange.serverTime() > 1_600_000_000_000_000L);
        exchange.ping();
        assertEquals("BTC", exchange.instrument(SYMBOL).base());
        assertFalse(exchange.instruments().isEmpty());
        exchange.bestPrices(SYMBOL);
        var two = new CandlesOptions().withLimit(2);
        assertFalse(exchange.candles(SYMBOL, Interval.M1, two).isEmpty());
        assertFalse(exchange.publicTrades(SYMBOL).isEmpty());
        exchange.fundingRate(SYMBOL);
        exchange.fundingHistory(SYMBOL);
        exchange.openInterest(SYMBOL);
        exchange.openInterestHistory(SYMBOL, Interval.H1);
        exchange.balances();
        assertFalse(exchange.positions().isEmpty());
        assertNotNull(exchange.positionMode(SYMBOL));
        exchange.openOrders(new OpenOrdersOptions().withSymbol(SYMBOL));
        exchange.orderHistory(new OrderHistoryOptions().withSymbol(SYMBOL));
        exchange.fills(new FillsOptions().withSymbol(SYMBOL));
    }

    @Test
    void placesChangesAndCancelsAnOrder() throws Exception {
        exchange.connectOrders();
        var request = new OrderRequest(SYMBOL, OrderSide.BUY, OrderType.LIMIT)
                .withQuantity(new BigDecimal("0.0100"))
                .withPrice(new BigDecimal(40000))
                .withClientOrderId("java-1");
        assertPrice("0.01", exchange.prepareOrder(request).quantity());
        var placed = exchange.placeOrder(request);
        assertEquals("java-1", placed.clientOrderId());
        var byId = new OrderOptions().withOrderId(placed.orderId());
        var order = exchange.order(SYMBOL, byId);
        assertPrice("40000", order.price());
        assertPrice("0.01", order.quantity());
        var edit = new EditOrderOptions().withOrderId(placed.orderId());
        exchange.editOrder(SYMBOL, edit.withPrice(new BigDecimal(40001)));
        exchange.cancelOrder(SYMBOL, new CancelOrderOptions().withClientOrderId("java-1"));
        order = exchange.order(SYMBOL, new OrderOptions().withClientOrderId("java-1"));
        assertEquals(OrderStatus.CANCELLED, order.status());
    }

    @Test
    void saysInAnErrorWhatToDo() {
        var symbol = refused(() -> exchange.ticker("NOPE/USDT:USDT"));
        assertEquals(ErrorKind.SYMBOL_NOT_FOUND, symbol.kind());
        var funds = refused(() -> exchange.placeOrder(market(new BigDecimal(100))));
        assertEquals(ErrorKind.INSUFFICIENT_FUNDS, funds.kind());
        assertEquals("110007", funds.code());
        assertFalse(funds.retryable());
        var start = "bybit: insufficient_funds (110007): ";
        assertTrue(funds.getMessage().startsWith(start), funds::getMessage);
    }

    @Test
    void namesTheOrderWhoseAnswerWasLost() throws Exception {
        var request = market().withClientOrderId("lost-java");
        var error = refused(() -> exchange.placeOrder(request));
        assertEquals(ErrorKind.OUTCOME_UNKNOWN, error.kind());
        assertEquals("lost-java", error.clientOrderId());
        var found = exchange.order(SYMBOL, new OrderOptions().withClientOrderId("lost-java"));
        assertEquals("lost-java", found.clientOrderId());
    }

    @Test
    void doesNotStartACallWhenInterrupted() {
        var request = market().withClientOrderId("never-java");
        for (Callable<?> call : List.<Callable<?>>of(
                () -> exchange.ticker(SYMBOL),
                () -> exchange.placeOrder(request),
                () -> exchange.accountEvents())) {
            var work = start(() -> {
                Thread.currentThread().interrupt();
                return call.call();
            });
            assertEquals(InterruptedException.class, work.error().getClass());
        }
        var never = new OrderOptions().withClientOrderId("never-java");
        assertEquals(
                ErrorKind.ORDER_NOT_FOUND,
                refused(() -> exchange.order(SYMBOL, never)).kind());
    }

    @Test
    void leavesAReadWhenInterrupted() throws Exception {
        // Nobody answers there.
        try (var silent = new ServerSocket(0)) {
            var options = new ExchangeOptions()
                    .withHttpHost("http://127.0.0.1:" + silent.getLocalPort());
            try (var slow = new Exchange(ExchangeName.BYBIT, MarketType.SWAP, options)) {
                var work = start(() -> slow.ticker(SYMBOL));
                silent.accept();
                work.thread().interrupt();
                assertEquals(InterruptedException.class, work.error().getClass());
            }
        }
    }

    @Test
    void waitsForAnOrderThatIsSent() throws Exception {
        for (var index = 0; index < 20; index++) {
            var id = "sent-java-" + index;
            var work = start(() -> {
                var placed = exchange.placeOrder(market().withClientOrderId(id));
                return Thread.interrupted() ? placed.orderId() : null;
            });
            while (work.thread().getState() == Thread.State.NEW) {
                Thread.onSpinWait();
            }
            Thread.sleep(Duration.ofNanos(index * 20_000L));
            work.thread().interrupt();
            // An answer, or an order that was never sent.
            try {
                work.get();
            } catch (ExecutionException error) {
                assertEquals(InterruptedException.class, error.getCause().getClass());
                var never = new OrderOptions().withClientOrderId(id);
                assertEquals(
                        ErrorKind.ORDER_NOT_FOUND,
                        refused(() -> exchange.order(SYMBOL, never)).kind());
            }
        }
    }

    @Test
    void refusesCallsAfterClose() {
        var closed = mock();
        closed.close();
        closed.close();
        refused(() -> closed.ticker(SYMBOL));
    }

    @Test
    void answersManyThreadsAtOnce() throws Exception {
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var calls = new ArrayList<Callable<Ticker>>();
            for (var index = 0; index < 200; index++) {
                calls.add(() -> exchange.ticker(SYMBOL));
            }
            for (var answer : threads.invokeAll(calls)) {
                assertEquals(SYMBOL, answer.get().symbol());
            }
        }
    }

    @Test
    void tellsAboutAnOrderOfTheAccount() throws Exception {
        try (var events = exchange.accountEvents()) {
            var placed = exchange.placeOrder(market());
            var fill = start(() -> {
                for (var event : events) {
                    if (event instanceof AccountFillEvent(var found)
                            && found.orderId().equals(placed.orderId())) {
                        return found;
                    }
                }
                return null;
            }).get();
            assertPrice("0.001", fill.quantity());
            assertPrice("47110.5", fill.price());
        }
    }

    @Test
    void sendsTradesAndTheBook() throws Exception {
        var trades = new ArrayList<MarketTradeEvent>();
        var books = new ArrayList<MarketBookEvent>();
        try (var events = exchange.marketEvents(List.of(SYMBOL))) {
            for (var event : events) {
                switch (event) {
                    case MarketTradeEvent trade -> trades.add(trade);
                    case MarketBookEvent book -> books.add(book);
                    case MarketGapEvent gap -> {}
                    case MarketReconnectedEvent reconnected -> {}
                }
                if (!trades.isEmpty() && books.size() > 1) {
                    break;
                }
            }
        }
        assertEquals(SYMBOL, trades.getFirst().symbol());
        assertPrice("47110.5", trades.getFirst().price());
        assertEquals(
                List.of(BookUpdateKind.SNAPSHOT, BookUpdateKind.DELTA),
                books.stream().map(MarketBookEvent::kind).toList());
        assertEquals(9007199254740993L, books.getLast().lastSequence());
    }

    @Test
    void goesOnAfterAnInterruptedLoop() throws Exception {
        try (var events = exchange.accountEvents()) {
            var work = start(() -> {
                try {
                    return events.iterator().hasNext();
                } catch (CancellationException stopped) {
                    return Thread.currentThread().isInterrupted() ? "stopped" : "not interrupted";
                }
            });
            Thread.sleep(50);
            work.thread().interrupt();
            assertEquals("stopped", work.get());
            exchange.placeOrder(market());
            assertNotNull(start(() -> events.iterator().next()).get());
        }
    }

    @Test
    void wakesTheReaderWhenItEnds() throws Exception {
        var events = exchange.accountEvents();
        var work = start(() -> events.iterator().hasNext());
        Thread.sleep(50);
        events.close();
        assertFalse(work.get());
        assertFalse(events.iterator().hasNext());
    }

    @Test
    void goesOnWhenTheExchangeIsClosed() throws Exception {
        var other = mock();
        try (var events = other.accountEvents()) {
            other.close();
            exchange.placeOrder(market());
            assertNotNull(start(() -> events.iterator().next()).get());
        }
    }

    @Test
    void refusesAWrongSubscription() {
        var error = refused(() -> exchange.marketEvents(List.of("NOPE/USDT:USDT")));
        assertEquals(ErrorKind.SYMBOL_NOT_FOUND, error.kind());
        refused(() -> exchange.marketEvents(List.of()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"subscription", "reader", "order", "no library"})
    void endsTheProgram(String work) throws Exception {
        var java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        var program = new ProcessBuilder(
                java,
                "--enable-native-access=ALL-UNNAMED",
                "--class-path",
                "target/classes" + File.pathSeparator + "target/test-classes",
                "com.tradersdk.Exit",
                work);
        if (work.equals("no library")) {
            program.environment().put("TRADERSDK_LIBRARY", "/no/such/library");
        }
        var running = program.redirectErrorStream(true).start();
        var output = new String(running.getInputStream().readAllBytes());
        assertEquals("end", output.strip());
        assertEquals(0, running.waitFor());
    }
}
