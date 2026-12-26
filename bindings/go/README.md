# tradersdk for Go

Trade on 24 crypto exchanges with the same calls, on spot and perpetual markets. The work is done by the Rust library [tradersdk](https://github.com/suenot/tradersdk); this module loads it when your program runs, so a build needs no C compiler.

- Every call takes a `context.Context`, and events arrive on a channel.
- Prices and sizes keep the digits of the exchange. Times are in microseconds.
- Orders go over the WebSocket of the exchange where it has one.

```go
exchange, err := tradersdk.Open(tradersdk.Bybit, tradersdk.MarketTypeSwap, nil)
if err != nil {
	return err
}
defer exchange.Close()

ticker, err := exchange.Ticker(ctx, "BTC/USDT:USDT")
if err != nil {
	return err
}
fmt.Println(ticker.Last)
```

## Install

```bash
go get github.com/suenot/tradersdk/bindings/go@v0.13.0
```

The module needs the library of the same version. Download it from the [release](https://github.com/suenot/tradersdk/releases/tag/v0.13.0) and tell your program where it is:

```bash
curl -L https://github.com/suenot/tradersdk/releases/download/v0.13.0/tradersdk-c-0.13.0-linux-x64.tar.gz | tar -xz
export TRADERSDK_LIBRARY="$PWD/tradersdk-c-0.13.0-linux-x64/lib/libtradersdk.so"
```

There are archives for `linux-x64`, `linux-arm64` (glibc 2.28 or newer), `osx-arm64`, `osx-x64` (macOS 11 or newer) and `win-x64`. For another platform [build it from the repository](https://github.com/suenot/tradersdk/blob/main/docs/BINDINGS.md#build-from-the-repository).

Without `TRADERSDK_LIBRARY` the library is looked for next to the program, then where the system keeps libraries. `tradersdk.Load` takes a path. The library and the module must have the same version; another one is refused.

It needs Go 1.25 or newer.

## Place an order

```go
exchange, err := tradersdk.Open(tradersdk.Bybit, tradersdk.MarketTypeSwap, &tradersdk.ExchangeOptions{
	Credentials: &tradersdk.Credentials{Key: key, Secret: secret},
})
if err != nil {
	return err
}
defer exchange.Close()

// Open the connection for orders now, not with the first order.
if err := exchange.ConnectOrders(ctx); err != nil {
	return err
}
stream, err := exchange.AccountEvents(ctx, nil)
if err != nil {
	return err
}
defer stream.Close()

placed, err := exchange.PlaceOrder(ctx, tradersdk.OrderRequest{
	Symbol:    "BTC/USDT:USDT",
	Side:      tradersdk.OrderSideBuy,
	OrderType: tradersdk.OrderTypeLimit,
	Quantity:  "0.001",
	Price:     "60000",
	StopLoss:  &tradersdk.ExitTrigger{TriggerPrice: "58000"},
})
if err != nil {
	return err
}
for event := range stream.Events() {
	if event.Type == tradersdk.AccountEventFill && event.Fill.OrderID == placed.OrderID {
		fmt.Println("bought", event.Fill.Quantity, "at", event.Fill.Price)
		break
	}
}
```

[examples/trade](examples/trade/main.go) is the whole program.

## Errors

Every error of an exchange is a `*tradersdk.Error`. Its `Kind` is the same on all exchanges, and `Code` is the one of the exchange.

```go
order.ClientOrderID = rand.Text() // from crypto/rand
placed, err := exchange.PlaceOrder(ctx, order)
var failure *tradersdk.Error
if errors.As(err, &failure) && failure.Kind == tradersdk.ErrorKindOutcomeUnknown {
	// The order may exist. Look it up before you send another one.
	found, err := exchange.Order(ctx, order.Symbol, &tradersdk.OrderOptions{
		ClientOrderID: order.ClientOrderID,
	})
	fmt.Println(found.Status, err)
}
```

## What to know

- **A cancelled context** ends a read at once. An order, a cancel or a change of a setting is not sent with a cancelled context; once it is sent, the call waits for its result, because nobody would know otherwise whether it went through.
- **`Decimal` is a text** such as `"0.0010"`. `Rat` gives the exact value, `Float64` the nearest one, and packages for exact numbers read the text: `decimal.NewFromString(string(ticker.Last))`.
- **What is not there** is an empty text, a `nil` or an empty list. In what you send, a 0 also counts as left out.
- **Events** have a `Type` that says which fields are set. Read them without long breaks: none is dropped, they wait.
- **Close** the streams and the exchange. Closing the exchange leaves the streams open. When the channel is closed, `stream.Err()` says whether an error ended it.
- **Keys** are never printed: `fmt` and `slog` show `Credentials(hidden)`.
- Any number of goroutines can use one exchange.

## Work on it

`types.go` and `calls.go` are written by `cargo run -p tradersdk-bindgen`. [docs/BINDINGS.md](https://github.com/suenot/tradersdk/blob/main/docs/BINDINGS.md) explains how. The tests run on a mock exchange:

```bash
./scripts/test_go.sh
```
