package tradersdk_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	tradersdk "github.com/suenot/tradersdk/bindings/go"
)

const symbol = "BTC/USDT:USDT"

// The tests run on the mock exchange: scripts/test_go.sh.
func TestMain(m *testing.M) {
	if work := os.Getenv("TEST_EXIT"); work != "" {
		leave(work)
		return
	}
	if os.Getenv("MOCK_HTTP_HOST") == "" {
		fmt.Fprintln(os.Stderr, "run scripts/test_go.sh: it starts the mock exchange")
		os.Exit(1)
	}
	os.Exit(m.Run())
}

func settings() *tradersdk.ExchangeOptions {
	return &tradersdk.ExchangeOptions{
		Credentials: &tradersdk.Credentials{Key: "test-key", Secret: "test-secret"},
		HTTPHost:    os.Getenv("MOCK_HTTP_HOST"),
		WSHost:      os.Getenv("MOCK_WS_HOST"),
	}
}

func mock(t testing.TB) *tradersdk.Exchange {
	t.Helper()
	exchange, err := tradersdk.Open(tradersdk.Bybit, tradersdk.MarketTypeSwap, settings())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(exchange.Close)
	return exchange
}

func market(quantity tradersdk.Decimal) tradersdk.OrderRequest {
	return tradersdk.OrderRequest{
		Symbol:    symbol,
		Side:      tradersdk.OrderSideBuy,
		OrderType: tradersdk.OrderTypeMarket,
		Quantity:  quantity,
	}
}

// must returns the answer of a call that has to work.
func must[T any](answer T, err error) func(testing.TB) T {
	return func(t testing.TB) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return answer
	}
}

// refusal returns the error that a call has to end with.
func refusal(t testing.TB, err error, kind tradersdk.ErrorKind) *tradersdk.Error {
	t.Helper()
	var failure *tradersdk.Error
	if !errors.As(err, &failure) || failure.Kind != kind {
		t.Fatalf("%v, and not %s", err, kind)
	}
	return failure
}

func equal(t testing.TB, found, expected any) {
	t.Helper()
	if !reflect.DeepEqual(found, expected) {
		t.Fatalf("%v, and not %v", found, expected)
	}
}

// soon returns the next event, and whether there is one.
func soon[T any](t testing.TB, stream *tradersdk.Stream[T]) (T, bool) {
	t.Helper()
	select {
	case event, open := <-stream.Events():
		return event, open
	case <-time.After(5 * time.Second):
		t.Fatal("too late")
		panic("unreachable")
	}
}

func TestOpensEveryExchange(t *testing.T) {
	equal(t, len(tradersdk.Exchanges()), 24)
	for _, name := range tradersdk.Exchanges() {
		for _, market := range []tradersdk.MarketType{tradersdk.MarketTypeSpot, tradersdk.MarketTypeSwap} {
			exchange, err := tradersdk.Open(name, market, nil)
			if err != nil {
				refusal(t, err, tradersdk.ErrorKindUnsupported)
				continue
			}
			equal(t, exchange.Info().Name, string(name))
			equal(t, exchange.Info().MarketType, market)
			exchange.Close()
		}
	}
}

func TestRefusesWrongSettings(t *testing.T) {
	_, err := tradersdk.Open("nowhere", tradersdk.MarketTypeSpot, nil)
	var failure *tradersdk.Error
	if !errors.As(err, &failure) || failure.Exchange != "tradersdk" {
		t.Fatal(err)
	}
	_, err = tradersdk.Open(tradersdk.Bybit, "futures", nil)
	refusal(t, err, tradersdk.ErrorKindInvalidRequest)
}

func TestDoesNotShowSecrets(t *testing.T) {
	options := settings()
	for _, text := range []string{
		fmt.Sprint(options.Credentials),
		fmt.Sprintf("%v %+v %#v %s %q", options, *options.Credentials, options.Credentials, options.Credentials, *options.Credentials),
		fmt.Sprintf("%+v", tradersdk.Partner{Key: "test-partner"}),
		options.Credentials.LogValue().String(),
	} {
		if strings.Contains(text, "test-") {
			t.Fatal("a secret is shown")
		}
	}
}

func TestReads(t *testing.T) {
	ctx, exchange := t.Context(), mock(t)
	ticker := must(exchange.Ticker(ctx, symbol))(t)
	equal(t, ticker.Symbol, symbol)
	if _, err := ticker.Last.Rat(); err != nil {
		t.Fatal(err)
	}
	book := must(exchange.OrderBook(ctx, symbol, &tradersdk.OrderBookOptions{Depth: 5}))(t)
	ask, bid := must(book.Asks[0].Price.Rat())(t), must(book.Bids[0].Price.Rat())(t)
	equal(t, ask.Cmp(bid), 1)

	if clock := must(exchange.ServerTime(ctx))(t); clock < 1_600_000_000_000_000 {
		t.Fatal(clock)
	}
	must(exchange.Ping(ctx))(t)
	equal(t, must(exchange.Instrument(ctx, symbol))(t).Base, "BTC")
	some := func(length int) {
		t.Helper()
		if length == 0 {
			t.Fatal("empty")
		}
	}
	some(len(must(exchange.Instruments(ctx))(t)))
	must(exchange.BestPrices(ctx, symbol))(t)
	some(len(must(exchange.Candles(ctx, symbol, tradersdk.Interval1m, &tradersdk.CandlesOptions{Limit: 2}))(t)))
	some(len(must(exchange.PublicTrades(ctx, symbol, nil))(t)))
	must(exchange.FundingRate(ctx, symbol))(t)
	must(exchange.FundingHistory(ctx, symbol, nil))(t)
	must(exchange.OpenInterest(ctx, symbol))(t)
	must(exchange.OpenInterestHistory(ctx, symbol, tradersdk.Interval1h, nil))(t)
	must(exchange.Balances(ctx))(t)
	some(len(must(exchange.Positions(ctx, nil))(t)))
	some(len(must(exchange.PositionMode(ctx, symbol))(t)))
	must(exchange.OpenOrders(ctx, &tradersdk.OpenOrdersOptions{Symbol: symbol}))(t)
	must(exchange.OrderHistory(ctx, &tradersdk.OrderHistoryOptions{Symbol: symbol}))(t)
	must(exchange.Fills(ctx, &tradersdk.FillsOptions{Symbol: symbol}))(t)
}

func TestPlacesChangesAndCancelsAnOrder(t *testing.T) {
	ctx, exchange := t.Context(), mock(t)
	if err := exchange.ConnectOrders(ctx); err != nil {
		t.Fatal(err)
	}
	request := tradersdk.OrderRequest{
		Symbol:        symbol,
		Side:          tradersdk.OrderSideBuy,
		OrderType:     tradersdk.OrderTypeLimit,
		Quantity:      "0.0100",
		Price:         "40000",
		ClientOrderID: "go-1",
	}
	equal(t, must(exchange.PrepareOrder(ctx, request))(t).Symbol, symbol)
	placed := must(exchange.PlaceOrder(ctx, request))(t)
	equal(t, placed.ClientOrderID, "go-1")
	order := must(exchange.Order(ctx, symbol, &tradersdk.OrderOptions{OrderID: placed.OrderID}))(t)
	equal(t, must(order.Price.Float64())(t), 40000.0)
	equal(t, must(order.Quantity.Float64())(t), 0.01)
	must(exchange.EditOrder(ctx, symbol, &tradersdk.EditOrderOptions{OrderID: placed.OrderID, Price: "40001"}))(t)
	if err := exchange.CancelOrder(ctx, symbol, &tradersdk.CancelOrderOptions{ClientOrderID: "go-1"}); err != nil {
		t.Fatal(err)
	}
	order = must(exchange.Order(ctx, symbol, &tradersdk.OrderOptions{ClientOrderID: "go-1"}))(t)
	equal(t, order.Status, tradersdk.OrderStatusCancelled)
}

func TestSaysInAnErrorWhatToDo(t *testing.T) {
	ctx, exchange := t.Context(), mock(t)
	_, err := exchange.Ticker(ctx, "NOPE/USDT:USDT")
	refusal(t, err, tradersdk.ErrorKindSymbolNotFound)
	_, err = exchange.PlaceOrder(ctx, market("100"))
	funds := refusal(t, err, tradersdk.ErrorKindInsufficientFunds)
	equal(t, funds.Code, "110007")
	equal(t, funds.Retryable, false)
	if text := err.Error(); !strings.HasPrefix(text, "bybit: insufficient_funds (110007): ") {
		t.Fatal(text)
	}
	_, err = exchange.PrepareOrder(ctx, market("a lot"))
	refusal(t, err, tradersdk.ErrorKindInvalidRequest)
}

func TestNamesTheOrderWhoseAnswerWasLost(t *testing.T) {
	ctx, exchange := t.Context(), mock(t)
	request := market("0.001")
	request.ClientOrderID = "lost-go"
	_, err := exchange.PlaceOrder(ctx, request)
	lost := refusal(t, err, tradersdk.ErrorKindOutcomeUnknown)
	equal(t, lost.ClientOrderID, "lost-go")
	found := must(exchange.Order(ctx, symbol, &tradersdk.OrderOptions{ClientOrderID: lost.ClientOrderID}))(t)
	equal(t, found.ClientOrderID, "lost-go")
}

// silent is the address of a server that never answers.
func silent(t testing.TB) string {
	t.Helper()
	listener := must(net.Listen("tcp", "127.0.0.1:0"))(t)
	t.Cleanup(func() { _ = listener.Close() })
	return "http://" + listener.Addr().String()
}

func TestContext(t *testing.T) {
	exchange := mock(t)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := exchange.PlaceOrder(cancelled, market("0.001"))
	if !errors.Is(err, context.Canceled) {
		t.Fatal("the order was sent: ", err)
	}

	// Only the context can end this call.
	options := settings()
	options.HTTPHost = silent(t)
	deaf := must(tradersdk.Open(tradersdk.Bybit, tradersdk.MarketTypeSwap, options))(t)
	defer deaf.Close()
	late, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	begin := time.Now()
	_, err = deaf.ServerTime(late)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(begin) > time.Second {
		t.Fatal(err, time.Since(begin))
	}
}

func TestRefusesCallsAfterClose(t *testing.T) {
	exchange := mock(t)
	exchange.Close()
	_, err := exchange.Ticker(t.Context(), symbol)
	var failure *tradersdk.Error
	if !errors.As(err, &failure) {
		t.Fatal(err)
	}
}

func TestServesManyGoroutines(t *testing.T) {
	exchange := mock(t)
	var group sync.WaitGroup
	for range 32 {
		group.Go(func() {
			for range 100 {
				if _, err := exchange.PrepareOrder(t.Context(), market("0.001")); err != nil {
					t.Error(err)
				}
			}
		})
	}
	group.Wait()
}

func TestTellsAboutAnOrderOfTheAccount(t *testing.T) {
	ctx, exchange := t.Context(), mock(t)
	stream := must(exchange.AccountEvents(ctx, nil))(t)
	placed := must(exchange.PlaceOrder(ctx, market("0.001")))(t)
	for {
		event, open := soon(t, stream)
		if !open {
			t.Fatal(stream.Err())
		}
		if event.Type == tradersdk.AccountEventFill && event.Fill.OrderID == placed.OrderID {
			equal(t, must(event.Fill.Quantity.Rat())(t).Cmp(big.NewRat(1, 1000)), 0)
			break
		}
	}
	stream.Close()
	stream.Close()
	for open := true; open; {
		_, open = soon(t, stream)
	}
	equal(t, stream.Err(), nil)
}

func TestSendsTradesAndTheBook(t *testing.T) {
	stream := must(mock(t).MarketEvents(t.Context(), []string{symbol}, nil))(t)
	defer stream.Close()
	var trades, books []tradersdk.MarketEvent
	for len(trades) < 1 || len(books) < 2 {
		switch event, _ := soon(t, stream); event.Type {
		case tradersdk.MarketEventTrade:
			trades = append(trades, event)
		case tradersdk.MarketEventBook:
			books = append(books, event)
		}
	}
	equal(t, trades[0].Symbol, symbol)
	equal(t, trades[0].Price, tradersdk.Decimal("47110.5"))
	equal(t, books[0].Kind, tradersdk.BookUpdateKindSnapshot)
	equal(t, books[1].Kind, tradersdk.BookUpdateKindDelta)
	equal(t, *books[1].LastSequence, uint64(9007199254740993))
}

func TestStreamsStayOpenWhenTheExchangeCloses(t *testing.T) {
	ctx, exchange := t.Context(), mock(t)
	other := mock(t)
	stream := must(other.AccountEvents(ctx, nil))(t)
	defer stream.Close()
	other.Close()
	must(exchange.PlaceOrder(ctx, market("0.001")))(t)
	if _, open := soon(t, stream); !open {
		t.Fatal(stream.Err())
	}
}

func TestRefusesAWrongStream(t *testing.T) {
	ctx, exchange := t.Context(), mock(t)
	_, err := exchange.MarketEvents(ctx, []string{"NOPE/USDT:USDT"}, nil)
	refusal(t, err, tradersdk.ErrorKindSymbolNotFound)
	if _, err = exchange.MarketEvents(ctx, nil, nil); err == nil {
		t.Fatal("no symbols, and no error")
	}
}

func TestLeavesOutWhatIsNotSet(t *testing.T) {
	text := string(must(json.Marshal(market("0.001")))(t))
	equal(t, text, `{"symbol":"BTC/USDT:USDT","side":"buy","order_type":"market","quantity":"0.001"}`)
	if _, err := tradersdk.Decimal("a lot").Rat(); err == nil {
		t.Fatal("no error")
	}
	if _, err := tradersdk.Decimal("").Float64(); err == nil {
		t.Fatal("no error")
	}
}

// A program ends while the library still has work.
func TestEnds(t *testing.T) {
	for _, work := range []string{"stream", "order", "return"} {
		t.Run(work, func(t *testing.T) {
			program := exec.CommandContext(t.Context(), must(os.Executable())(t))
			program.Env = append(slices.Clone(os.Environ()), "TEST_EXIT="+work)
			out, err := program.CombinedOutput()
			if err != nil || string(out) != "end\n" {
				t.Fatalf("%v: %s", err, out)
			}
		})
	}
}

func leave(work string) {
	ctx := context.Background()
	exchange, err := tradersdk.Open(tradersdk.Bybit, tradersdk.MarketTypeSwap, settings())
	if err != nil {
		panic(err)
	}
	switch work {
	case "stream":
		if _, err := exchange.MarketEvents(ctx, []string{symbol}, nil); err != nil {
			panic(err)
		}
	default:
		for range 8 {
			go func() { _, _ = exchange.PlaceOrder(ctx, market("0.001")) }()
		}
	}
	fmt.Println("end")
	if work == "order" {
		os.Exit(0)
	}
}
