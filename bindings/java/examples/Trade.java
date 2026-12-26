import com.tradersdk.AccountFillEvent;
import com.tradersdk.Credentials;
import com.tradersdk.ErrorKind;
import com.tradersdk.Exchange;
import com.tradersdk.ExchangeException;
import com.tradersdk.ExchangeName;
import com.tradersdk.ExchangeOptions;
import com.tradersdk.MarketType;
import com.tradersdk.OrderRequest;
import com.tradersdk.OrderSide;
import com.tradersdk.OrderType;
import java.math.BigDecimal;
import java.util.UUID;

/**
 * Read a price, place an order and see it arrive on the stream of the account.
 *
 * <p>It needs a key. scripts/test_java.sh runs it on a mock exchange.
 */
final class Trade {
    private static final String SYMBOL = "BTC/USDT:USDT";

    public static void main(String[] args) throws InterruptedException {
        var name = ExchangeName.valueOf(setting("EXCHANGE", "bybit").toUpperCase());
        var options = new ExchangeOptions()
                .withCredentials(new Credentials(setting("API_KEY", ""), setting("API_SECRET", "")))
                .withHttpHost(System.getenv("MOCK_HTTP_HOST"))
                .withWsHost(System.getenv("MOCK_WS_HOST"));
        try (var exchange = new Exchange(name, MarketType.SWAP, options)) {
            System.out.println("last price " + exchange.ticker(SYMBOL).last());
            exchange.connectOrders();
            trade(exchange);
        }
    }

    private static void trade(Exchange exchange) throws InterruptedException {
        // An id of your own finds the order even when its answer is lost.
        var id = UUID.randomUUID().toString().replace("-", "");
        var order = new OrderRequest(SYMBOL, OrderSide.BUY, OrderType.MARKET)
                .withQuantity(new BigDecimal("0.001"))
                .withClientOrderId(id);
        try (var events = exchange.accountEvents()) {
            var placed = exchange.placeOrder(order);
            System.out.println("order " + placed.orderId());
            for (var event : events) {
                if (event instanceof AccountFillEvent(var fill)
                        && fill.orderId().equals(placed.orderId())) {
                    System.out.println("bought " + fill.quantity() + " at " + fill.price());
                    break;
                }
            }
        } catch (ExchangeException error) {
            if (error.kind() == ErrorKind.OUTCOME_UNKNOWN) {
                System.out.println("look the order up before a new one: " + id);
            }
            throw error;
        }
    }

    private static String setting(String name, String other) {
        return System.getenv().getOrDefault(name, other);
    }
}
