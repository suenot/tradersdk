package tradersdk

import (
	"fmt"
	"math/big"
	"strconv"
)

// Decimal is a number with the digits that the exchange sent, such as "0.0010". The
// empty text says that there is none.
//
// Every package for exact numbers reads it, for example
// decimal.NewFromString(string(ticker.Last)).
type Decimal string

// Rat returns the exact value.
func (d Decimal) Rat() (*big.Rat, error) {
	value, ok := new(big.Rat).SetString(string(d))
	if !ok {
		return nil, fmt.Errorf("tradersdk: %q is not a number", string(d))
	}
	return value, nil
}

// Float64 returns the nearest float64. Do not count money with it.
func (d Decimal) Float64() (float64, error) {
	value, err := strconv.ParseFloat(string(d), 64)
	if err != nil {
		return 0, fmt.Errorf("tradersdk: %q is not a number", string(d))
	}
	return value, nil
}
