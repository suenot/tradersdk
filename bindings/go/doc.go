// Package tradersdk trades on 24 crypto exchanges through one interface.
//
//	exchange, err := tradersdk.Open(tradersdk.Bybit, tradersdk.MarketTypeSwap, nil)
//	if err != nil {
//		return err
//	}
//	defer exchange.Close()
//	ticker, err := exchange.Ticker(ctx, "BTC/USDT:USDT")
//
// The work is done by a library in Rust. This package loads it when the program runs, so
// a build needs no C compiler. [Load] says where it looks for the file.
//
// Every error of an exchange is an [*Error]. Its Kind says what to do:
//
//	var failure *tradersdk.Error
//	if errors.As(err, &failure) && failure.Kind == tradersdk.ErrorKindOutcomeUnknown {
//		// The order may exist. Look it up by failure.ClientOrderID.
//	}
package tradersdk
