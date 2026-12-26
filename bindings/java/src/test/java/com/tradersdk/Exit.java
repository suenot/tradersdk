package com.tradersdk;

import java.math.BigDecimal;
import java.util.List;

/** Ends while the library still has work, or without the library. The tests start it. */
final class Exit {
    private Exit() {}

    public static void main(String[] args) throws InterruptedException {
        if (args[0].equals("no library")) {
            try (var exchange = new Exchange(ExchangeName.BYBIT, MarketType.SWAP)) {
                System.out.println(exchange.info());
            } catch (IllegalArgumentException missing) {
                System.out.println("end");
            }
            return;
        }
        var exchange = ExchangeTest.mock();
        switch (args[0]) {
            case "subscription" -> exchange.marketEvents(List.of(ExchangeTest.SYMBOL));
            case "reader" -> {
                var events = exchange.accountEvents();
                Thread.startVirtualThread(() -> events.forEach(event -> {}));
            }
            case "order" -> Thread.startVirtualThread(() -> {
                try {
                    exchange.placeOrder(ExchangeTest.market(new BigDecimal("0.001")));
                } catch (InterruptedException interrupted) {
                    throw new IllegalStateException(interrupted);
                }
            });
            default -> throw new IllegalArgumentException("no such work: " + args[0]);
        }
        System.out.println("end");
    }
}
