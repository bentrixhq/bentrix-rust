# Bentrix SDK for Rust

The Rust client of [Bentrix](https://bentrix.net) — charts, a replay laboratory and trading through your own MetaTrader — for a program or an agent.

It finds the Bentrix running on this computer through the agents folder Bentrix writes at every start, pairs with it under the name you give — the name you see in ☰ › Settings › **Agents**, where the pairing's permissions are set — and calls every tool of Bentrix's capability catalogue over MCP. Nothing is typed: no address, no key.

The client is generated from the catalogue of the Bentrix release it came with, and checks when it connects that the running Bentrix serves the same major version.

## What you need

Rust (stable), and Bentrix open on the same computer.

## Install

The client is the crate `bentrix` on crates.io:

```bash
cargo add bentrix serde_json
```

## Connect

```rust
use bentrix::{Error, TradeBookArgs, WorkspaceGetStateArgs};

fn main() -> Result<(), Error> {
    let b = bentrix::connect()?; // bentrix::connect_as("my-agent") to pair under a name
    let state = b.workspace().get_state(WorkspaceGetStateArgs::new())?;
    let bench = state["laboratories"][0]["benches"][0]["uri"].as_str().unwrap_or_default().to_string();
    let p: Vec<&str> = bench.trim_start_matches("bentrix://").split('/').collect();
    let book = b.trade().book(TradeBookArgs::new(p[0], p[1], p[3]))?;
    println!("{}", book["positions"]);
    Ok(())
}
```

Every tool is a method of its domain (`b.workspace()`, `b.chart()`, `b.trade()` …) taking one arguments value built with
`new` and its setters. A refusal is `bentrix::Error` carrying Bentrix's own sentence.

`bentrix::connect_with_key(Some("bxk_..."))` - and `connect()`, which reads `BENTRIX_AGENT_KEY` - present a key made on this computer (Settings › Agents › Add an agent, or one made on your account page): the key is the bearer, nothing is paired and `local.secret` is not read. Keep a key in your own secret store, never in a repository; it is the whole of the agent's access, and Settings › Agents lists it, narrows it and revokes it.

A key made on **another** computer (`bxr_...`, from that computer's Settings › Agents › Add an agent) goes through the engine library, `libbentrix`, which Bentrix's installer puts in its folder (`BENTRIX_FFI` names the file and `BENTRIX_FFI_DIR` its folder, if it is elsewhere): the library opens a sealed link to that computer and this client talks to it through a door on this one, so no application needs to run here. The same `key` argument and `BENTRIX_AGENT_KEY` carry it; the link ends with the process.

## Asynchronous

The client above blocks and needs no runtime. For a program that runs on tokio, the same client is available with the `async` feature - off by default, so a program that does not ask for it does not get tokio:

```bash
cargo add bentrix --features async
```

```rust
use bentrix::{aio, BuyOptions, Error};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let client = aio::connect().await?;
    let bench = aio::Bench::open(&client, None, false).await?;
    let answer = bench.buy_with(0.1, BuyOptions::new().sl(2300.0)).await?;
    println!("{} {:?}", answer.ok, bench.positions().await?.len());
    Ok(())
}
```

`aio::Client` is cheap to clone and shareable between tasks; `aio::Bench` owns a clone and has no lifetime, so it can be moved into a task. Every method of the blocking client is there, `async`, with the same arguments and the same answers.

- **One bench keeps its acts in the order you called them**, reads included: two acts started together on one bench run in call order. Two benches run side by side.
- **A call that is dropped or runs out of time is never sent again, and may have been carried out.** A call past its allowance is `Error::Timeout`; read the book before you send an order again.
- **Streams** (`watch`, the `*_pages` readers) have `next().await` and implement `futures_core::Stream`. `next()` is cancel-safe: dropping it inside a `select!` loses nothing and sends nothing twice.
- At most eight requests of one client are in flight; the next one waits.

## Changes

**0.3.906** - a call is written the way Rust writes one, a workbench answers records, and there is an asynchronous client. Nearly all of it is a break of the compiler's kind, and its message names the fix; no old spelling stays beside the new one.

- A member with optional arguments is two: `bench.buy(0.1)` and `bench.buy_with(0.1, BuyOptions::new().sl(2300.0))`. The old `bench.buy(0.1, ())` and `bench.buy(0.1, BuyOptions::new())` are `buy(0.1)` and `buy_with(0.1, BuyOptions::new())`; `impl From<()> for XOptions` is gone. The same in `aio::Bench`.
- `connect(Some("name"))` is `connect_as("name")`, and `connect(None)` is `connect()` (`aio::connect` and `aio::connect_as` the same). `connect_in(folder, name)` is unchanged.
- An event reader's wait is an `Option<Duration>` where it was `timeout_ms: u64`: `watch(..., Some(Duration::from_secs(30)))`, and `None` the default thirty seconds (`0` used to mean that; a wait of `Some(Duration::ZERO)` is refused in words, since a stream read forever that never waited would ask the server again without rest).
- `Bench::preview` takes a `Side` and `Bench::pending` an `OrderKind` (they took the wire's words as strings): `bench.pending(OrderKind::BuyLimit, 2300.0, 0.1)`.
- A workbench answers records, with public fields named as the engine names them (`position.price_open`): `positions()` is `Vec<Position>` (it was `Vec<Value>`), `orders()` `Vec<Order>`, `account()` `Account`, `deals()` `Vec<Deal>`, `events()` `Vec<Event>`, `quote()` `Option<Quote>`, `step()` `Option<Candle>`, `bars()` `Vec<Candle>`. An enumerated word is a `#[non_exhaustive]` enum with an `Unknown` member for a word this version does not know; a number the engine did not answer reads `NaN`, never zero. `bench.modify(&position, ..)` and `bench.close(&position)` take the record for its ticket.
- `Bench` has no lifetime (it was `Bench<'a>`): it owns its door, and a `Client` is `Clone`. A signature that wrote `Bench<'a>` drops the `'a`.
- `Error` is `#[non_exhaustive]` and has a `Timeout` variant: a `match` over it needs a wildcard arm, and a call that ran out of time (it may have been carried out, and it is never sent again) is `Error::Timeout` where it was `Error::Other(String)`.
- The application's catalogue is on a new major line (5; it was 4), and a client refuses an application on another major line (`verify_catalogue`): install the crate that matches the application. In the new line a few arguments of `marketwatch_set_view`, `settings_set` and `settings_get` that served a market view Bentrix no longer offers were removed; the methods this SDK generates follow, and the application refuses a removed argument.
- The README imports the crate by its own name; `use bentrix as mcp` is not needed.

New: the asynchronous client, `bentrix::aio` behind the cargo feature `async` (above), which the default build does not carry; `connect_with_key(Option<&str>)` and `key_of`: a key is the bearer and nothing is paired, and a key for another computer (`bxr_...`) is carried by the engine library's link; `connect()` follows the account's agents folder when a signed-in Bentrix points at it.

## Documentation

Every method, its arguments, the permission it needs and what it answers: **https://bentrix.net/en/docs/sdk/rust/**

## Licence

MIT — see [LICENSE](https://github.com/bentrixhq/bentrix-rust/blob/main/LICENSE). It covers this source code only: Bentrix's engine library (`libbentrix`) and the Bentrix application are Bentrix's own, under their own terms.
