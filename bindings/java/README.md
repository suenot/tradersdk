# tradersdk for Java

Trade on 24 crypto exchanges with the same calls, on spot and perpetual markets. The work is done by the Rust library [tradersdk](https://github.com/suenot/tradersdk); this package loads it when your program runs.

- Every call waits for its answer, so it reads like plain code. Run many at once on virtual threads.
- Events arrive in a `for` loop.
- Prices and sizes are `BigDecimal` and keep the digits of the exchange. Times are in microseconds.
- Orders go over the WebSocket of the exchange where it has one.
- Nothing to install besides the library: no JNI code and no other packages.

```java
import com.tradersdk.*;

try (var exchange = new Exchange(ExchangeName.BYBIT, MarketType.SWAP)) {
    System.out.println(exchange.ticker("BTC/USDT:USDT").last());
}
```

## Install

The package is not on Maven Central yet. Take it from the release:

```bash
curl -LO https://github.com/suenot/tradersdk/releases/download/v0.13.0/tradersdk-0.13.0.jar
mvn install:install-file -Dfile=tradersdk-0.13.0.jar
```

In your own project:

```xml
<dependency>
  <groupId>com.tradersdk</groupId>
  <artifactId>tradersdk</artifactId>
  <version>0.13.0</version>
</dependency>
```

Java warns when a program loads a native library. Allow it when you start yours: `--enable-native-access=ALL-UNNAMED`, or `--enable-native-access=com.tradersdk` when your program is a module.

The library is inside, for Linux with glibc 2.28 or newer (x86-64, arm64), macOS 11 or newer and Windows (x86-64). For another platform [build it from the repository](https://github.com/suenot/tradersdk/blob/main/docs/BINDINGS.md#build-from-the-repository). `TRADERSDK_LIBRARY` then names the file. The library and the package must have the same version; another one is refused.

It needs Java 22 or newer.

## Place an order

```java
var options = new ExchangeOptions().withCredentials(new Credentials(key, secret));
try (var exchange = new Exchange(ExchangeName.BYBIT, MarketType.SWAP, options)) {
    // Open the connection for orders now, not with the first order.
    exchange.connectOrders();
    try (var events = exchange.accountEvents()) {
        var placed = exchange.placeOrder(
                new OrderRequest("BTC/USDT:USDT", OrderSide.BUY, OrderType.LIMIT)
                        .withQuantity(new BigDecimal("0.001"))
                        .withPrice(new BigDecimal("60000"))
                        .withStopLoss(new ExitTrigger(new BigDecimal("58000"))));
        for (var event : events) {
            if (event instanceof AccountFillEvent(var fill)
                    && fill.orderId().equals(placed.orderId())) {
                System.out.println("bought " + fill.quantity() + " at " + fill.price());
                break;
            }
        }
    }
}
```

[examples/Trade.java](examples/Trade.java) is the whole program.

## Errors

Every error of an exchange is an `ExchangeException`. Its `kind()` is the same on all exchanges, and `code()` is the one of the exchange.

```java
var order = request.withClientOrderId(UUID.randomUUID().toString().replace("-", ""));
try {
    exchange.placeOrder(order);
} catch (ExchangeException error) {
    if (error.kind() != ErrorKind.OUTCOME_UNKNOWN) {
        throw error;
    }
    // The order may exist. Look it up before you send another one.
    var byId = new OrderOptions().withClientOrderId(order.clientOrderId());
    System.out.println(exchange.order(order.symbol(), byId).status());
}
```

## What to know

- **An interrupted thread** leaves a read at once with an `InterruptedException`. An order, a cancel or a change of a setting is not sent from an interrupted thread; once it is sent, the call waits for its result and leaves the thread interrupted, because nobody would know otherwise whether it went through.
- **What is not there** is `null` or an empty list.
- **Events** are sealed records, one type for each thing that can happen: `switch` on them, and the compiler tells which one you forgot. Read them without long breaks: none is dropped, they wait.
- **A subscription** goes on when you leave a loop, and the next loop reads the next event. It ends when you close it, not when you close the exchange. An interrupted loop ends with a `CancellationException`.
- **Keys** are never printed: `toString` gives `Credentials(hidden)`.
- Any number of threads can use one exchange.

## Work on it

Most classes are written by `cargo run -p tradersdk-bindgen`; their first line says so. [docs/BINDINGS.md](https://github.com/suenot/tradersdk/blob/main/docs/BINDINGS.md) explains how. The tests run on a mock exchange and need Maven:

```bash
./scripts/test_java.sh
```
