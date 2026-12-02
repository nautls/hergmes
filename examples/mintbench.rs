//! What asking a full mempool for pending mints (`Query::PoolMints`) costs the engine task.
//!
//! ```sh
//! cargo run --release --example mintbench
//! ```
//!
//! The pool holds [`POOL_TXS`] txs, the node's cap, of three inputs and three outputs with five
//! tokens each. Over it, each figure the median and the slowest of [`RUNS`]:
//!
//! - `miss_1`, `miss_100`: one unknown id, and a request's most ([`MAX_IDS`]). The whole pool is
//!   walked, as for any token that does not exist.
//! - `hit_100`: as many ids, each minted by a pool tx whose minting box holds 3 KB of registers.
//! - `heavy_100`: the same, each mint tx [`HEAVY_OUTPUTS`] outputs of [`HEAVY_TOKENS`] tokens,
//!   about half of what the node's tx size limit lets in: a pool built to be slow.
//! - `pool_box`: `Query::PoolBox` of an unknown id, which scans every box of the pool, and
//!   `snapshot`: the same pool applied, which the engine does whenever it changes. For scale.
//!
//! `cold` figures follow a walk over [`FLUSH`] bytes, which evicts the pool from the CPU's
//! caches, as the engine's other work may have by the time a request comes. An example rather
//! than a test: it measures, and a time is no assertion on a shared CI machine.

use std::{hint::black_box, sync::Arc, time::Instant};

use hergmes::{
    api::tokens::MAX_IDS,
    engine::{Config, Engine, Event, Query, Reply},
    types::{
        HexBytes,
        ergo::{BoxId, Token, TokenId, UTxO, UnconfirmedTransaction},
    },
};
use support::{FIRST, block, digest, plain_box, tip, tree};

// Shared with the other examples, which use more of it.
#[allow(dead_code)]
mod support;

/// The node's default cap (node 6.0.8, `mempoolCapacity` in `application.conf`).
const POOL_TXS: u64 = 1_000;
const HEAVY_OUTPUTS: u64 = 200;
const HEAVY_TOKENS: u64 = 100;
const RUNS: usize = 201;
const FLUSH: usize = 256 << 20;
/// Where the pool's ids start, apart from the other examples' kinds, and the room a tx has.
const POOL_IDS: u64 = 1 << 59;
const TX_ROOM: u64 = 1 << 12;
/// Ids nothing holds.
const UNKNOWN: u64 = 1 << 58;

/// The box tx `t` spends first, so the token it can mint.
fn first_input(t: u64) -> BoxId {
    digest(POOL_IDS + t * TX_ROOM + 1)
}

/// A box holding `tokens` strangers' tokens.
fn holding(n: u64, tokens: u64) -> UTxO {
    let mut b = plain_box(n, &tree(n));
    b.tokens = (0..tokens)
        .map(|i| Token { id: digest(UNKNOWN - 1 - i), amount: 1 })
        .collect();
    b
}

/// Tx `t`, of `outputs` outputs with `tokens` tokens each. One that mints has the token last in
/// its last output, so it is found after everything else.
fn tx(t: u64, outputs: u64, tokens: u64, mints: bool) -> UnconfirmedTransaction {
    let base = POOL_IDS + t * TX_ROOM;
    let mut outputs: Vec<UTxO> = (0..outputs)
        .map(|o| holding(base + 10 + o, tokens))
        .collect();
    if mints {
        let minting = outputs.last_mut().expect("a tx has outputs");
        minting.tokens.push(Token { id: first_input(t), amount: 1 });
        minting.registers.r4 = Some(HexBytes::from(vec![0; 3_000]));
    }
    UnconfirmedTransaction {
        id: digest(base),
        inputs: (1..=3).map(|i| holding(base + i, 5)).collect(),
        proofs: vec![Default::default(); 3],
        data_inputs: Vec::new(),
        outputs,
    }
}

/// A full pool whose first `MAX_IDS` txs mint, each of the given shape.
fn pool(outputs: u64, tokens: u64) -> Arc<[UnconfirmedTransaction]> {
    let mints = MAX_IDS as u64;
    (0..POOL_TXS)
        .map(|t| if t < mints { tx(t, outputs, tokens, true) } else { tx(t, 3, 5, false) })
        .collect()
}

fn engine(txs: &Arc<[UnconfirmedTransaction]>) -> Engine {
    let mut engine = Engine::new(Config::DEFAULT);
    engine
        .apply(Event::BlockApplied(block(FIRST, &[])))
        .expect("the first block");
    apply(&mut engine, txs);
    engine
}

fn apply(engine: &mut Engine, txs: &Arc<[UnconfirmedTransaction]>) {
    let observed_tip = tip(engine);
    engine
        .apply(Event::MempoolSnapshot { txs: txs.clone(), observed_tip })
        .expect("a snapshot is never an error");
}

/// Times `run`, warm and cold. What it returns is dropped off the clock, as a reply is by the
/// request that asked.
fn measure<T>(name: &str, mut run: impl FnMut() -> T) {
    let mut flush = vec![0u8; FLUSH];
    let mut time = |cold: bool| {
        let mut us: Vec<f64> = (0..RUNS)
            .map(|_| {
                if cold {
                    flush
                        .iter_mut()
                        .step_by(64)
                        .for_each(|b| *b = b.wrapping_add(1));
                    black_box(&flush);
                }
                let started = Instant::now();
                let answer = black_box(run());
                let us = started.elapsed().as_secs_f64() * 1e6;
                drop(answer);
                us
            })
            .collect();
        us.sort_by(f64::total_cmp);
        (us[RUNS / 2], us[RUNS - 1])
    };
    let (warm, warm_max) = time(false);
    let (cold, cold_max) = time(true);
    println!(
        "{name:<10} warm_us={warm:.1} warm_max_us={warm_max:.1} cold_us={cold:.1} \
         cold_max_us={cold_max:.1}"
    );
}

/// Times a query for `ids`, checked first to find `found` mints.
fn mints(name: &str, engine: &mut Engine, ids: &[TokenId], found: usize) {
    let mut ask = |ids: Vec<TokenId>| match engine.query(Query::PoolMints(ids)) {
        Reply::PoolMints(mints) => mints,
        _ => unreachable!("a pool mints reply"),
    };
    assert_eq!(ask(ids.to_vec()).len(), found, "{name}");
    measure(name, || ask(ids.to_vec()));
}

fn main() {
    let unknown: Vec<TokenId> = (0..MAX_IDS as u64).map(|n| digest(UNKNOWN + n)).collect();
    let minted: Vec<TokenId> = (0..MAX_IDS as u64).map(first_input).collect();

    let txs = pool(3, 5);
    let mut normal = engine(&txs);
    mints("miss_1", &mut normal, &unknown[..1], 0);
    mints("miss_100", &mut normal, &unknown, 0);
    mints("hit_100", &mut normal, &minted, MAX_IDS);
    measure("pool_box", || normal.query(Query::PoolBox(unknown[0])));
    measure("snapshot", || apply(&mut normal, &txs));

    let mut heavy = engine(&pool(HEAVY_OUTPUTS, HEAVY_TOKENS));
    mints("heavy_100", &mut heavy, &minted, MAX_IDS);
}
