# Written by tradersdk-bindgen. Do not edit: run `cargo run -p tradersdk-bindgen`.
"""From the answers of the library to its types."""

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal
from typing import Any, Optional, TypeVar

from . import _types as t

T = TypeVar("T")


def maybe(read: Callable[[Any], T], value: Any) -> Optional[T]:
    return None if value is None else read(value)


def read_exchange_info(row: Any) -> t.ExchangeInfo:
    return t.ExchangeInfo(
        name=row["name"],
        market_type=row["market_type"],
        capabilities=row["capabilities"],
        order_rules=read_order_rules(row["order_rules"]),
    )


def read_order_rules(row: Any) -> t.OrderRules:
    return t.OrderRules(
        order_types=row["order_types"],
        time_in_force=row["time_in_force"],
        trigger_by=row["trigger_by"],
        spot_market_buy=row["spot_market_buy"],
        spot_market_sell=row["spot_market_sell"],
        reduce_only=row["reduce_only"],
        position_side=row["position_side"],
        attached_exits=row["attached_exits"],
        client_id=maybe(read_client_id_rule, row["client_id"]),
        leverage=row["leverage"],
    )


def read_client_id_rule(row: Any) -> t.ClientIdRule:
    return t.ClientIdRule(
        format=row["format"],
        max_len=row["max_len"],
        prefix=row["prefix"],
    )


def read_error_info(row: Any) -> t.ErrorInfo:
    return t.ErrorInfo(
        kind=row["kind"],
        exchange=row["exchange"],
        code=row["code"],
        message=row["message"],
        client_order_id=row["client_order_id"],
        retry_after_us=row["retry_after_us"],
        retryable=row["retryable"],
    )


def read_instrument(row: Any) -> t.Instrument:
    return t.Instrument(
        symbol=row["symbol"],
        native=row["native"],
        native_id=row["native_id"],
        base=row["base"],
        quote=row["quote"],
        settle=row["settle"],
        market_type=row["market_type"],
        kind=row["kind"],
        contract_size=Decimal(row["contract_size"]),
        price_rule=read_price_rule(row["price_rule"]),
        qty_step=Decimal(row["qty_step"]),
        min_qty=maybe(Decimal, row["min_qty"]),
        max_qty=maybe(Decimal, row["max_qty"]),
        max_market_qty=maybe(Decimal, row["max_market_qty"]),
        quote_step=Decimal(row["quote_step"]),
        min_notional=maybe(Decimal, row["min_notional"]),
        max_leverage=row["max_leverage"],
        active=row["active"],
    )


def read_price_rule(row: Any) -> t.PriceRule:
    kind = row["type"]
    if kind == "tick":
        return t.PriceTickRule(
            tick=Decimal(row["tick"]),
        )
    if kind == "significant_digits":
        return t.PriceSignificantDigitsRule(
            digits=row["digits"],
            max_decimals=row["max_decimals"],
        )
    if kind == "bands":
        return t.PriceBandsRule(
            bands=[read_price_band(one) for one in row["bands"]],
        )
    raise ValueError(f"unknown PriceRule {kind}")


def read_price_band(row: Any) -> t.PriceBand:
    return t.PriceBand(
        from_=Decimal(row["from"]),
        tick=Decimal(row["tick"]),
    )


def read_ticker(row: Any) -> t.Ticker:
    return t.Ticker(
        symbol=row["symbol"],
        last=maybe(Decimal, row["last"]),
        bid=maybe(Decimal, row["bid"]),
        ask=maybe(Decimal, row["ask"]),
        mark=maybe(Decimal, row["mark"]),
        index=maybe(Decimal, row["index"]),
        high_24h=maybe(Decimal, row["high_24h"]),
        low_24h=maybe(Decimal, row["low_24h"]),
        open_24h=maybe(Decimal, row["open_24h"]),
        volume_24h=maybe(Decimal, row["volume_24h"]),
        turnover_24h=maybe(Decimal, row["turnover_24h"]),
        ts_us=row["ts_us"],
    )


def read_order_book(row: Any) -> t.OrderBook:
    return t.OrderBook(
        symbol=row["symbol"],
        bids=[read_book_level(one) for one in row["bids"]],
        asks=[read_book_level(one) for one in row["asks"]],
        sequence=maybe(int, row["sequence"]),
        ts_us=row["ts_us"],
    )


def read_book_level(row: Any) -> t.BookLevel:
    return t.BookLevel(
        price=Decimal(row["price"]),
        quantity=Decimal(row["quantity"]),
    )


def read_candle(row: Any) -> t.Candle:
    return t.Candle(
        open_us=row["open_us"],
        open=Decimal(row["open"]),
        high=Decimal(row["high"]),
        low=Decimal(row["low"]),
        close=Decimal(row["close"]),
        volume=Decimal(row["volume"]),
        turnover=maybe(Decimal, row["turnover"]),
    )


def read_public_trade(row: Any) -> t.PublicTrade:
    return t.PublicTrade(
        id=row["id"],
        symbol=row["symbol"],
        price=Decimal(row["price"]),
        quantity=Decimal(row["quantity"]),
        side=row["side"],
        ts_us=row["ts_us"],
    )


def read_funding_rate(row: Any) -> t.FundingRate:
    return t.FundingRate(
        symbol=row["symbol"],
        rate=Decimal(row["rate"]),
        funding_us=row["funding_us"],
        interval_us=row["interval_us"],
    )


def read_open_interest(row: Any) -> t.OpenInterest:
    return t.OpenInterest(
        symbol=row["symbol"],
        quantity=Decimal(row["quantity"]),
        value=maybe(Decimal, row["value"]),
        ts_us=row["ts_us"],
    )


def read_balances(row: Any) -> t.Balances:
    return t.Balances(
        assets=[read_asset_balance(one) for one in row["assets"]],
        equity=maybe(Decimal, row["equity"]),
        available=maybe(Decimal, row["available"]),
        currency=row["currency"],
    )


def read_asset_balance(row: Any) -> t.AssetBalance:
    return t.AssetBalance(
        asset=row["asset"],
        total=Decimal(row["total"]),
        available=Decimal(row["available"]),
    )


def read_position(row: Any) -> t.Position:
    return t.Position(
        symbol=row["symbol"],
        side=row["side"],
        quantity=Decimal(row["quantity"]),
        entry_price=maybe(Decimal, row["entry_price"]),
        mark_price=maybe(Decimal, row["mark_price"]),
        liquidation_price=maybe(Decimal, row["liquidation_price"]),
        leverage=maybe(Decimal, row["leverage"]),
        margin_mode=row["margin_mode"],
        margin=maybe(Decimal, row["margin"]),
        unrealized_pnl=maybe(Decimal, row["unrealized_pnl"]),
        hedged=row["hedged"],
        updated_us=row["updated_us"],
    )


def read_prepared_order(row: Any) -> t.PreparedOrder:
    return t.PreparedOrder(
        symbol=row["symbol"],
        side=row["side"],
        order_type=row["order_type"],
        quantity=maybe(Decimal, row["quantity"]),
        quote_quantity=maybe(Decimal, row["quote_quantity"]),
        price=maybe(Decimal, row["price"]),
        trigger_price=maybe(Decimal, row["trigger_price"]),
        trigger_by=row["trigger_by"],
        time_in_force=row["time_in_force"],
        reduce_only=row["reduce_only"],
        position_side=row["position_side"],
        take_profit=maybe(read_prepared_exit, row["take_profit"]),
        stop_loss=maybe(read_prepared_exit, row["stop_loss"]),
        client_order_id=row["client_order_id"],
        leverage=row["leverage"],
    )


def read_prepared_exit(row: Any) -> t.PreparedExit:
    return t.PreparedExit(
        trigger_price=Decimal(row["trigger_price"]),
        order_price=maybe(Decimal, row["order_price"]),
        trigger_by=row["trigger_by"],
    )


def read_order_ack(row: Any) -> t.OrderAck:
    return t.OrderAck(
        order_id=row["order_id"],
        client_order_id=row["client_order_id"],
        symbol=row["symbol"],
        side=row["side"],
        status=row["status"],
        quantity=maybe(Decimal, row["quantity"]),
        filled=maybe(Decimal, row["filled"]),
        avg_price=maybe(Decimal, row["avg_price"]),
        take_profit=read_exit_leg(row["take_profit"]),
        stop_loss=read_exit_leg(row["stop_loss"]),
        ts_us=row["ts_us"],
    )


def read_exit_leg(row: Any) -> t.ExitLeg:
    kind = row["type"]
    if kind == "not_requested":
        return t.ExitNotRequestedLeg()
    if kind == "attached":
        return t.ExitAttachedLeg()
    if kind == "placed":
        return t.ExitPlacedLeg(
            order_id=row["order_id"],
        )
    if kind == "failed":
        return t.ExitFailedLeg(
            error=read_error_info(row["error"]),
        )
    raise ValueError(f"unknown ExitLeg {kind}")


def read_edit_ack(row: Any) -> t.EditAck:
    return t.EditAck(
        order_id=row["order_id"],
        client_order_id=row["client_order_id"],
        ts_us=row["ts_us"],
    )


def read_order(row: Any) -> t.Order:
    return t.Order(
        order_id=row["order_id"],
        client_order_id=row["client_order_id"],
        symbol=row["symbol"],
        side=row["side"],
        order_type=row["order_type"],
        status=row["status"],
        raw_status=row["raw_status"],
        price=maybe(Decimal, row["price"]),
        trigger_price=maybe(Decimal, row["trigger_price"]),
        quantity=maybe(Decimal, row["quantity"]),
        quote_quantity=maybe(Decimal, row["quote_quantity"]),
        filled=Decimal(row["filled"]),
        avg_price=maybe(Decimal, row["avg_price"]),
        fee=maybe(read_fee, row["fee"]),
        time_in_force=row["time_in_force"],
        reduce_only=row["reduce_only"],
        created_us=row["created_us"],
        updated_us=row["updated_us"],
    )


def read_fee(row: Any) -> t.Fee:
    return t.Fee(
        amount=Decimal(row["amount"]),
        asset=row["asset"],
    )


def read_fill(row: Any) -> t.Fill:
    return t.Fill(
        fill_id=row["fill_id"],
        order_id=row["order_id"],
        client_order_id=row["client_order_id"],
        symbol=row["symbol"],
        side=row["side"],
        price=Decimal(row["price"]),
        quantity=Decimal(row["quantity"]),
        fee=maybe(read_fee, row["fee"]),
        is_maker=row["is_maker"],
        ts_us=row["ts_us"],
    )


def read_closed_position(row: Any) -> t.ClosedPosition:
    return t.ClosedPosition(
        side=row["side"],
        quantity=Decimal(row["quantity"]),
        order=maybe(read_order_ack, row["order"]),
        error=maybe(read_error_info, row["error"]),
    )


def read_account_event(row: Any) -> t.AccountEvent:
    kind = row["type"]
    if kind == "order":
        return t.AccountOrderEvent(
            order=read_order(row["order"]),
        )
    if kind == "fill":
        return t.AccountFillEvent(
            fill=read_fill(row["fill"]),
        )
    if kind == "reconnected":
        return t.AccountReconnectedEvent()
    if kind == "unreadable":
        return t.AccountUnreadableEvent(
            error=read_error_info(row["error"]),
        )
    if kind == "closed":
        return t.AccountClosedEvent(
            error=read_error_info(row["error"]),
        )
    raise ValueError(f"unknown AccountEvent {kind}")


def read_market_event(row: Any) -> t.MarketEvent:
    kind = row["type"]
    if kind == "trade":
        return t.MarketTradeEvent(
            symbol=row["symbol"],
            trade_id=row["trade_id"],
            price=Decimal(row["price"]),
            quantity=Decimal(row["quantity"]),
            taker_side=row["taker_side"],
            ts_us=row["ts_us"],
            received_us=row["received_us"],
        )
    if kind == "book":
        return t.MarketBookEvent(
            symbol=row["symbol"],
            kind=row["kind"],
            bids=[read_book_level(one) for one in row["bids"]],
            asks=[read_book_level(one) for one in row["asks"]],
            first_sequence=maybe(int, row["first_sequence"]),
            last_sequence=maybe(int, row["last_sequence"]),
            previous_sequence=maybe(int, row["previous_sequence"]),
            ts_us=row["ts_us"],
            received_us=row["received_us"],
        )
    if kind == "gap":
        return t.MarketGapEvent(
            symbol=row["symbol"],
        )
    if kind == "reconnected":
        return t.MarketReconnectedEvent(
            received_us=row["received_us"],
        )
    raise ValueError(f"unknown MarketEvent {kind}")
