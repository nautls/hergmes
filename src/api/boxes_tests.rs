//! The box service against `SimChain`. Random histories of blocks, reorgs, pool changes,
//! indexer lag and follower ticks; whenever the engine, the indexer and the engine's snapshot
//! are all at the node's state, every box of the node's branch and pool is served, confirmed
//! with its height or pending without one, with the tx that spends it, and no other is.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::Mutex,
    time::Duration,
};

use proptest::prelude::*;
use wiremock::{Mock, MockServer, ResponseTemplate, matchers::path};

use super::*;
use crate::{
    adapters::{Follower, blocks::Sync, follower},
    clients::NodeClient,
    engine::{Config, Engine, Event},
    fixtures,
    sim::{self, Chain, Endpoint, SimChain, SimConfig, SimOp, strategy, testing::ready},
    types::{Digest, address::Network, ergo::UnconfirmedTransaction},
};

const MAX_REORG: u8 = 3;

#[derive(Debug, Clone)]
enum Op {
    Chain(SimOp),
    /// One follower tick, a second after the last: blocks, then the mempool.
    Tick,
    /// The indexer ends any lag and catches up.
    Settle,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        5 => strategy::op(MAX_REORG).prop_map(Op::Chain),
        4 => Just(Op::Tick),
        1 => Just(Op::Settle),
    ]
}

#[derive(Debug, Default)]
struct Seen {
    checked: bool,
    confirmed: bool,
    pending: bool,
    pending_spent: bool,
    spent_by_pool: bool,
    spent_by_block: bool,
    orphaned: bool,
}

struct Harness {
    sim: SimChain,
    engine: Mutex<Engine>,
    follower: Follower<SimChain>,
    boxes: Boxes<SimChain>,
    now: tokio::time::Instant,
    /// Boxes that were unspent on some branch, for the not-found case: a reorg can drop them.
    known: BTreeSet<BoxId>,
    seen: Seen,
}

impl Harness {
    fn new() -> Self {
        let sim = SimChain::new(Chain::new(SimConfig::default()));
        Self {
            follower: Follower::new(sim.clone(), follower::Config::default()),
            boxes: Boxes::new(sim.clone()),
            engine: Mutex::new(Engine::new(Config::default())),
            now: tokio::time::Instant::now(),
            known: BTreeSet::new(),
            seen: Seen::default(),
            sim,
        }
    }

    fn run(&mut self, op: &Op) {
        match op {
            Op::Chain(op) => {
                let mut chain = self.sim.lock();
                self.known.extend(chain.utxo().values().map(|b| b.id));
                chain.apply(op);
            }
            Op::Tick => {
                let tick = ready(self.follower.tick(&self.engine, self.now))
                    .expect("SimChain serves /info");
                self.now += Duration::from_secs(1);
                if let Ok(Sync::Refused(error)) = tick.blocks {
                    panic!("the engine refused a block event: {error}");
                }
            }
            Op::Settle => self.sim.lock().settle_indexer(),
        }
        self.check();
    }

    /// The node's pool, if the engine's snapshot is that pool at the node's tip and the
    /// engine and indexer are there too: then the relay knows what the node knows.
    fn synced(&self) -> Option<Vec<UnconfirmedTransaction>> {
        let chain = self.sim.lock();
        let tip = chain.tip();
        let indexed = chain.indexed_height();
        if chain.is_recovering() || indexed.indexed_height != tip.height {
            return None;
        }
        let mut engine = self.engine.lock().unwrap();
        if engine.tip() != Some(tip) {
            return None;
        }
        let Reply::MempoolSnapshot(Some((txs, observed))) = engine.query(Query::MempoolSnapshot)
        else {
            return None;
        };
        let pool = chain.mempool();
        let ids =
            |txs: &[UnconfirmedTransaction]| -> BTreeSet<_> { txs.iter().map(|t| t.id).collect() };
        (observed == tip && ids(&txs) == ids(&pool)).then_some(pool)
    }

    fn check(&mut self) {
        let Some(pool) = self.synced() else { return };
        self.seen.checked = true;
        let oracle = self.sim.lock().oracle();
        let utxo = oracle.utxo(oracle.tip().height);
        let confirmed: HashSet<BoxId> = utxo.values().map(|b| b.id).collect();
        let order = sim::pending_order(&confirmed, &pool);

        // Every box of the node's branch and the tx of it that spent each, from the blocks.
        let mut created = HashMap::new();
        let mut spent = HashMap::new();
        {
            let chain = self.sim.lock();
            for block in chain.branch(&chain.tip().header_id) {
                for tx in &block.txs {
                    spent.extend(tx.inputs.iter().map(|b| (b.id, tx.id)));
                    let height = block.header.height;
                    created.extend(tx.outputs.iter().map(|b| (b.id, (b.clone(), height))));
                }
            }
        }

        let named: BTreeSet<BoxId> = (pool.iter())
            .flat_map(|tx| tx.inputs.iter().chain(&tx.outputs).map(|b| b.id))
            .chain(created.keys().copied())
            .chain(self.known.iter().copied())
            .chain([Digest([0xee; 32])])
            .collect();
        for id in named {
            let in_block = spent
                .get(&id)
                .map(|&tx_id| SpentBy { tx_id, pending: false });
            let in_pool = (order.iter())
                .find(|tx| tx.inputs.iter().any(|b| b.id == id))
                .map(|tx| SpentBy { tx_id: tx.id, pending: true });
            let pending = (order.iter().flat_map(|tx| &tx.outputs)).find(|b| b.id == id);
            let expected = match (created.get(&id), pending) {
                (Some((b, height)), _) => Some(FoundBox {
                    utxo: b.clone(),
                    inclusion_height: Some(*height),
                    spent_by: in_block.or(in_pool),
                }),
                (None, Some(b)) => Some(FoundBox {
                    utxo: Arc::new(b.clone()),
                    inclusion_height: None,
                    spent_by: in_pool,
                }),
                (None, None) => None,
            };
            let calls = self.sim.calls().len();
            let answer = ready(self.boxes.by_id(&self.engine, &id));
            let node_calls = &self.sim.calls()[calls..];
            if expected
                .as_ref()
                .is_some_and(|b| b.inclusion_height.is_none())
            {
                assert_eq!(node_calls, [], "a pending box costs no node call");
            } else {
                assert_eq!(node_calls, [Endpoint::IndexedBox], "box {id}");
            }
            let seen = &mut self.seen;
            match &expected {
                Some(b) => match (b.inclusion_height, b.spent_by) {
                    (Some(_), None) => seen.confirmed = true,
                    (Some(_), Some(by)) if by.pending => seen.spent_by_pool = true,
                    (Some(_), Some(_)) => seen.spent_by_block = true,
                    (None, None) => seen.pending = true,
                    (None, Some(_)) => seen.pending_spent = true,
                },
                None => seen.orphaned |= self.known.contains(&id),
            }
            assert_eq!(answer, expected.ok_or(ApiError::BoxNotFound), "box {id}");
        }
    }
}

fn run(ops: &[Op]) -> Seen {
    let mut h = Harness::new();
    for op in ops {
        h.run(op);
    }
    h.seen
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    #[test]
    fn a_box_is_served_with_the_tx_that_spends_it(
        ops in prop::collection::vec(op(), 0..=40),
    ) {
        run(&ops);
    }
}

#[test]
fn random_histories_reach_every_answer() {
    let mut runner = proptest::test_runner::TestRunner::deterministic();
    let strategy = prop::collection::vec(op(), 30..=40);
    let mut all = Seen::default();
    for _ in 0..100 {
        let ops = proptest::strategy::ValueTree::current(
            &proptest::strategy::Strategy::new_tree(&strategy, &mut runner).unwrap(),
        );
        let seen = run(&ops);
        all.checked |= seen.checked;
        all.confirmed |= seen.confirmed;
        all.pending |= seen.pending;
        all.pending_spent |= seen.pending_spent;
        all.spent_by_pool |= seen.spent_by_pool;
        all.spent_by_block |= seen.spent_by_block;
        all.orphaned |= seen.orphaned;
    }
    let Seen {
        checked,
        confirmed,
        pending,
        pending_spent,
        spent_by_pool,
        spent_by_block,
        orphaned,
    } = all;
    for (name, reached) in [
        ("the relay at the node's state", checked),
        ("a confirmed box served", confirmed),
        ("a pending box served", pending),
        ("a pending box a pool tx spends", pending_spent),
        ("a confirmed box a pool tx spends", spent_by_pool),
        ("a box a block spent", spent_by_block),
        ("a box only an orphaned branch has", orphaned),
    ] {
        assert!(reached, "no random history reached: {name}");
    }
}

/// Through the node client. Without a pool snapshot only the recorded spent box is served: the
/// others may be spent or created in the pool. With one, the recorded unspent box is served unspent, the
/// recorded spent one with the tx that spent it, the unknown one is not found, and a node
/// failure is the node's error, not a missing box.
#[tokio::test]
async fn the_recorded_boxes_through_the_node_client() {
    let server = MockServer::start().await;
    let id_of = |name: &str| -> BoxId {
        let path = fixtures::manifest()["fixtures"][name]["path"]
            .as_str()
            .unwrap()
            .to_owned();
        path.rsplit('/').next().unwrap().parse().unwrap()
    };
    let (unspent, spent) = (id_of("box_by_id_unspent"), id_of("box_by_id_spent"));
    let (unknown, failing, busy) = (Digest([0xab; 32]), Digest([1; 32]), Digest([2; 32]));
    let routes = [
        (
            unspent,
            ResponseTemplate::new(200)
                .set_body_raw(fixtures::text("box_by_id_unspent"), "application/json"),
        ),
        (
            spent,
            ResponseTemplate::new(200)
                .set_body_raw(fixtures::text("box_by_id_spent"), "application/json"),
        ),
        (
            unknown,
            ResponseTemplate::new(404)
                .set_body_raw(fixtures::text("box_by_id_unknown"), "application/json"),
        ),
        (failing, ResponseTemplate::new(500)),
        (busy, ResponseTemplate::new(503)),
    ];
    for (id, response) in routes {
        Mock::given(path(format!("/blockchain/box/byId/{id}")))
            .respond_with(response)
            .mount(&server)
            .await;
    }
    let node = NodeClient::new(reqwest::Client::new(), &server.uri(), Network::Mainnet);
    let boxes = Boxes::new(node);
    let engine = Mutex::new(Engine::new(Config::default()));

    let found = boxes.by_id(&engine, &spent).await.unwrap();
    assert!(found.spent_by.is_some_and(|by| !by.pending));
    for id in [unspent, unknown] {
        assert_eq!(boxes.by_id(&engine, &id).await.unwrap_err().code(), "not_ready");
    }
    {
        let mut engine = engine.lock().unwrap();
        let block = fixtures::load("indexed_block");
        engine.apply(Event::BlockApplied(block)).unwrap();
        let observed_tip = engine.tip().unwrap();
        let txs = Arc::from([]);
        engine
            .apply(Event::MempoolSnapshot { txs, observed_tip })
            .unwrap();
    }

    for (id, name) in [(unspent, "box_by_id_unspent"), (spent, "box_by_id_spent")] {
        let found = boxes.by_id(&engine, &id).await.unwrap();
        let recorded: crate::types::ergo::BoxById = fixtures::load(name);
        assert_eq!(*found.utxo, recorded.indexed.utxo);
        assert_eq!(found.inclusion_height, Some(recorded.indexed.inclusion_height));
        let spent_by = (recorded.spent_by).map(|tx_id| SpentBy { tx_id, pending: false });
        assert_eq!(found.spent_by, spent_by);
        assert_eq!(found.spent_by.is_some(), id == spent);
    }
    assert_eq!(boxes.by_id(&engine, &unknown).await, Err(ApiError::BoxNotFound));
    assert_eq!(boxes.by_id(&engine, &failing).await.unwrap_err().code(), "node_error");
    assert_eq!(boxes.by_id(&engine, &busy).await.unwrap_err().code(), "node_unavailable");
}
