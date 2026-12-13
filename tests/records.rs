//! The workbench's records, read as a Rust user reads them: typed fields, an `Option` where the engine may answer none, `NaN` for a
//! number it did not answer, an enumerated word and one this SDK does not know, a candle from a row of `bars_get`, the short names.
//!
//! Mutations, each red: `num` answering 0.0 for an absent number; `Side::of` mapping "sell" to Buy; a candle row's volume read from
//! index 4.

use bentrix::{Account, Candle, Deal, DealEntry, DealReason, Position, Quote, Side, Ticket};
use serde_json::json;

#[test]
fn a_position_is_read_with_its_typed_fields_and_short_names() {
    let p = Position::from_value(&json!({"ticket": 7, "symbol": "XAUUSD", "side": "buy", "volume": 0.5, "price_open": 2000.5, "sl": 0, "tp": 0, "tag": "t", "group": 3, "a_key_from_the_future": true}));
    assert_eq!((p.ticket, p.symbol.as_str(), p.side, p.volume, p.price_open), (7, "XAUUSD", Side::Buy, 0.5, 2000.5));
    assert_eq!((p.lots(), p.entry()), (0.5, 2000.5));
    assert_eq!((p.tag.as_deref(), p.group, p.trail, p.best), (Some("t"), Some(3), None, None));
    assert!(p.profit.is_nan(), "a number the engine did not answer is NaN, never a made-up zero");
    assert_eq!(i64::from(Ticket::from(&p).0.as_i64().unwrap()), 7, "a position stands in for its ticket");
}

#[test]
fn enumerated_words_are_enums_and_an_unknown_word_is_not_an_error() {
    let d = Deal::from_value(&json!({"ticket": 1, "side": "sell", "entry": "out_by", "reason": "stop_out"}));
    assert_eq!((d.side, d.entry, d.reason), (Side::Sell, DealEntry::OutBy, Some(DealReason::StopOut)));
    assert_eq!((DealEntry::OutBy.wire(), Side::Buy.wire()), ("out_by", "buy"));
    let future = Deal::from_value(&json!({"side": "sideways", "entry": "in"}));
    assert_eq!((future.side, future.entry, future.reason), (Side::Unknown, DealEntry::In, None));
    assert_eq!(Side::Unknown.wire(), "");
}

#[test]
fn a_candle_is_read_from_a_row_and_a_quote_before_the_first_tick_has_no_moment() {
    let c = Candle::from_row(&json!([1700000000000i64, 1.5, 2.5, 1.0, 2.0, 40]));
    assert_eq!((c.time, c.open, c.high, c.low, c.close, c.volume, c.time_ms()), (1700000000000, 1.5, 2.5, 1.0, 2.0, 40.0, 1700000000000));
    let q = Quote::from_value(&json!({"symbol": "EURUSD", "bid": 1.1, "ask": 1.2, "digits": 5}));
    assert_eq!((q.at_ms, q.time()), (None, None));
    let a = Account::from_value(&json!({"bench": "b", "balance": 10000, "equity": 10050.5, "free_margin": 9000, "leverage": 500}));
    assert_eq!((a.free(), a.equity, a.leverage, a.peak()), (9000.0, 10050.5, Some(500), None));
}
