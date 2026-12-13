//! The asynchronous Rust `Bench`'s walk against a running Bentrix (`bentrix --serve` over a practice tape): the same common tasks as bentrix-sdk's `benchwalk` - a refusal read as an answer, a step, a buy
//! with a stop and a target, a modify, a part closed, close_all, a resting order, the account and the deals - through `aio::Bench`. What it saw is printed as the same JSON, for
//! sdk/python/tests/test_bench.py, which holds it to the engine's own walk over the same tape.
//!
//!     LOCALAPPDATA=<the serve's> cargo run -p bentrix --features async --example benchwalk_async

use bentrix::{aio, BarsOptions, BuyOptions, CloseOptions, DealEntry, Error, ModifyOptions, OrderKind, Side, StepOptions, TradeBookArgs};
use serde_json::{json, Value};

fn check(held: bool, what: &str) -> Result<(), Error> {
    if held {
        Ok(())
    } else {
        Err(Error::Other(format!("FAILED: {what}")))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let client = aio::connect_as("rust-bench-async").await?;
    let bench = aio::Bench::open(&client, None, false).await?;
    check(bench.markets().await? == ["XAUUSD"], "the markets")?;
    let refused = bench.buy(0.001).await?;
    check(!refused.ok && refused.kind.as_deref() == Some("volume_out_of_range"), &format!("the refusal: {}", refused.raw))?;
    let words = refused.reason.is_some() && refused.remedy.as_deref().is_some_and(|r| r.contains("volume_min")) && refused.docs.as_deref().is_some_and(|d| d.ends_with("go/concept.volume/"));
    check(words, &format!("the refusal's words: {}", refused.raw))?;
    let first = bench.step_with(StepOptions::new().interval("H1")).await?;
    check(first.as_ref().is_some_and(|f| f.time > 0 && f.close > 0.0), &format!("the first step: {first:?}"))?;
    let group = json!(bench.group("walk").await?);
    check(group == json!(1), &format!("a group's number: {group}"))?;
    let closed = bench.bars_with(BarsOptions::new().interval("H1").limit(5)).await?;
    check(closed.len() == 1 && first.as_ref().is_some_and(|f| closed[0].time == f.time), &format!("the closed candles: {closed:?}"))?;
    let q = bench.quote().await?.ok_or_else(|| Error::Other("FAILED: no quote".into()))?;
    check(q.ask > q.bid, &format!("the quote: {q:?}"))?;
    let (sl, tp) = ((q.ask - 30.0).round_ties_even(), (q.ask + 30.0).round_ties_even());
    check(bench.buy_with(0.1, BuyOptions::new().sl(sl).tp(tp)).await?.ok, "the buy")?;
    bench.step_with(StepOptions::new().interval("H1")).await?;
    let positions = bench.positions().await?;
    check(positions.len() == 1, &format!("the positions: {positions:?}"))?;
    let p = &positions[0];
    check(p.side == Side::Buy && p.volume == 0.1 && p.sl == sl && p.tp == tp, &format!("the position: {p:?}"))?;
    check(bench.modify_with(p, ModifyOptions::new().sl(sl + 5.0)).await?.ok, "the modify")?;
    let moved = bench.positions().await?.remove(0);
    check(moved.sl == sl + 5.0 && moved.tp == tp, &format!("only what was named changes: {moved:?}"))?;
    check(bench.close_with(&moved, CloseOptions::new().lots(0.04)).await?.ok, "the part closed")?;
    bench.step_with(StepOptions::new().interval("H1")).await?;
    let rest = bench.positions().await?.remove(0);
    check(rest.volume == 0.06, &format!("the rest: {rest:?}"))?;
    check(bench.close_all().await?.ok, "close_all")?;
    bench.step_with(StepOptions::new().interval("H1")).await?;
    check(bench.positions().await?.is_empty(), "a position stayed")?;
    let rest_at = (q.bid - 20.0).round_ties_even();
    check(bench.pending(OrderKind::BuyLimit, rest_at, 0.1).await?.ok, "the pending order")?;
    let resting = bench.orders().await?;
    check(resting.len() == 1 && resting[0].kind == OrderKind::BuyLimit && resting[0].volume == 0.1 && resting[0].price == rest_at && resting[0].ticket > 0, &format!("the resting order: {resting:?}"))?;
    check(bench.cancel(&resting[0]).await?.ok && bench.orders().await?.is_empty(), "the order cancelled")?;
    let nothing = bench.close_all().await?;
    check(nothing.ok && nothing.raw["closed"].as_f64() == Some(0.0), &format!("close_all with nothing open: {}", nothing.raw))?;
    let account = bench.account().await?;
    check(account.equity == account.balance && account.balance != 10000.0, &format!("the account: {account:?}"))?;
    let deals = bench.deals().await?;
    check(!account.balance.is_nan() && !account.equity.is_nan() && !account.margin.is_nan() && !account.free_margin.is_nan(), &format!("the account's numbers: {account:?}"))?;
    check(!deals.is_empty() && deals.iter().all(|d| d.ticket > 0 && d.price > 0.0 && d.volume > 0.0 && d.time_ms > 0 && !d.profit.is_nan() && !d.commission.is_nan() && !d.swap.is_nan() && d.symbol == "XAUUSD" && d.side != Side::Unknown && d.entry != DealEntry::Unknown), &format!("the deals' fields: {deals:?}"))?;
    let log = bench.events().await?;
    check(!log.is_empty() && log.iter().all(|e| e.seq >= 0 && e.time_ms > 0 && !e.r#type.is_empty()), &format!("the events' fields: {:?}", log.first()))?;
    check(p.ticket > 0 && p.price_open > 0.0 && p.price_current > 0.0 && p.opened_ms > 0 && !p.commission.is_nan() && !p.swap.is_nan() && !p.profit.is_nan() && p.symbol == "XAUUSD", &format!("the position's fields: {p:?}"))?;
    check(q.bid > 0.0 && q.ask > 0.0 && q.digits > 0 && q.at_ms.is_some_and(|t| t > 0) && first.as_ref().is_some_and(|f| f.open > 0.0 && f.high > 0.0 && f.low > 0.0), &format!("the quote's and the candle's fields: {q:?} {first:?}"))?;
    let count = |e: DealEntry| deals.iter().filter(|d| d.entry == e).count();
    check(count(DealEntry::In) == 1 && count(DealEntry::Out) == 2, &format!("the deals: {deals:?}"))?;
    let kept = bench.keep("kept").await?;
    check(kept.positions().await?.is_empty(), "the kept workbench reads")?;
    let end = bench.advance(4102444800000).await?;
    check(end.is_some_and(|e| e > 0 && e < 4102444800000), &format!("the days' end: {end:?}"))?;
    // A workbench resource by its address: the same book as by its three parts.
    let p: Vec<&str> = bench.uri.trim_start_matches("bentrix://").split('/').collect();
    let by_parts = client.trade().book(TradeBookArgs::new(p[0], p[1], p[3])).await?;
    check(client.trade().book(TradeBookArgs::at(bench.uri.clone())).await? == by_parts, "the book by its address")?;
    let seen = json!({
        "refused": [refused.outcome, refused.kind, refused.reason],
        "first": first.as_ref().map(|f| json!({"time": f.time, "open": f.open, "high": f.high, "low": f.low, "close": f.close, "volume": f.volume})),
        "group": group,
        "bars": [closed[0].time],
        "deals": deals.iter().map(|d| json!([d.entry.wire(), d.side.wire(), d.volume])).collect::<Vec<Value>>(),
        "balance": account.balance,
        "end": end,
    });
    println!("{seen}\nPASS");
    Ok(())
}
