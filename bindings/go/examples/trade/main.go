// Read a price, place an order and see it arrive on the stream of the account.
//
// It needs a key. scripts/test_go.sh runs it on a mock exchange.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"

	tradersdk "github.com/suenot/tradersdk/bindings/go"
)

const symbol = "BTC/USDT:USDT"

func trade(ctx context.Context, name tradersdk.ExchangeName, credentials *tradersdk.Credentials) error {
	exchange, err := tradersdk.Open(name, tradersdk.MarketTypeSwap, &tradersdk.ExchangeOptions{
		Credentials: credentials,
		HTTPHost:    os.Getenv("MOCK_HTTP_HOST"),
		WSHost:      os.Getenv("MOCK_WS_HOST"),
	})
	if err != nil {
		return err
	}
	defer exchange.Close()

	ticker, err := exchange.Ticker(ctx, symbol)
	if err != nil {
		return err
	}
	fmt.Println("last price", ticker.Last)

	if err := exchange.ConnectOrders(ctx); err != nil {
		return err
	}
	stream, err := exchange.AccountEvents(ctx, nil)
	if err != nil {
		return err
	}
	defer stream.Close()
	// An id of your own finds the order even when its answer is lost.
	id := rand.Text()
	placed, err := exchange.PlaceOrder(ctx, tradersdk.OrderRequest{
		Symbol:        symbol,
		Side:          tradersdk.OrderSideBuy,
		OrderType:     tradersdk.OrderTypeMarket,
		Quantity:      "0.001",
		ClientOrderID: id,
	})
	var failure *tradersdk.Error
	if errors.As(err, &failure) && failure.Kind == tradersdk.ErrorKindOutcomeUnknown {
		fmt.Println("look the order up before a new one:", id)
	}
	if err != nil {
		return err
	}
	fmt.Println("order", placed.OrderID)
	for {
		select {
		case event, open := <-stream.Events():
			if !open {
				return errors.Join(errors.New("the stream has ended"), stream.Err())
			}
			if event.Type == tradersdk.AccountEventFill && event.Fill.OrderID == placed.OrderID {
				fmt.Println("bought", event.Fill.Quantity, "at", event.Fill.Price)
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	name := tradersdk.Bybit
	if chosen := os.Getenv("EXCHANGE"); chosen != "" {
		name = tradersdk.ExchangeName(chosen)
	}
	err := trade(ctx, name, &tradersdk.Credentials{
		Key:    os.Getenv("API_KEY"),
		Secret: os.Getenv("API_SECRET"),
	})
	if err != nil {
		log.Fatal(err)
	}
}
