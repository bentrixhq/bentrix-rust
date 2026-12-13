//! **The names of a call** (S2's Rust items): a member with optional arguments is two - `buy(lots)` and `buy_with(lots, options)` - and the short one is the long one with no options set, so the
//! two cannot send different things; a word the wire spells is the records' enum (`Side`, `OrderKind`), sent as its wire word.
//!
//! Mutations (2026-12-05), each red: the short member written to send a different argument (`lots * 2.0`); `_with` dropping its options (`BuyOptions::new()` in its place); `Side::wire` answering
//! the other side; `OrderKind::SellStop` answering `sell_limit`.

use std::cell::RefCell;
use std::rc::Rc;

use bentrix::{Bench, BuyOptions, Door, Error, OrderKind, Side};
use serde_json::{json, Value};

/// A door that answers a canned workbench and keeps what it was asked.
struct Recording {
    asked: RefCell<Vec<(String, Value)>>,
}

impl Door for Recording {
    fn call(&self, name: &str, args: Value) -> Result<Value, Error> {
        self.asked.borrow_mut().push((name.to_owned(), args));
        Ok(match name {
            "resource_read" => json!({"engine": "mounted", "markets": ["XAUUSD"], "items": []}),
            _ => json!({"outcome": "sent"}),
        })
    }
}

/// A workbench over a fresh recording door, and the door.
fn bench() -> (Bench, Rc<Recording>) {
    let door = Rc::new(Recording { asked: RefCell::new(Vec::new()) });
    let as_door: Rc<dyn Door> = door.clone();
    (Bench::new(as_door, "bentrix://lab/1/bench/2", None, false), door)
}

/// What the workbench asked of the tools - the reads of its own state left out.
fn tools(door: &Recording) -> Vec<(String, Value)> {
    door.asked.borrow().iter().filter(|(n, _)| n != "resource_read").cloned().collect()
}

#[test]
fn the_short_member_is_the_long_one_with_no_options() {
    let (a, da) = bench();
    a.buy(0.1).unwrap();
    let (b, db) = bench();
    b.buy_with(0.1, BuyOptions::new()).unwrap();
    let sent = tools(&da);
    assert_eq!(sent.len(), 1, "one tool call: {sent:?}");
    assert_eq!(sent, tools(&db), "buy(0.1) and buy_with(0.1, BuyOptions::new()) sent different things");
    assert_eq!(sent[0].1["volume"], json!(0.1), "{:?}", sent[0]);

    let (c, dc) = bench();
    c.buy_with(0.1, BuyOptions::new().sl(2300.0)).unwrap();
    let with = tools(&dc);
    assert_eq!(with[0].1["sl"], json!(2300.0), "an option set reached the wire: {:?}", with[0]);
    assert_ne!(with, sent, "the option changed nothing");
}

#[test]
fn a_word_is_the_enum_and_goes_as_its_wire_word() {
    let (a, d) = bench();
    a.preview(Side::Sell, 0.2).unwrap();
    let sent = tools(&d);
    assert_eq!(sent[0].1["side"], json!("sell"), "{:?}", sent[0]);

    let (b, d) = bench();
    b.pending(OrderKind::SellStop, 2290.0, 0.1).unwrap();
    let sent = tools(&d);
    assert_eq!(sent[0].1["kind"], json!("sell_stop"), "{:?}", sent[0]);
}
