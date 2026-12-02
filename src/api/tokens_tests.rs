//! The token metadata service: what a request is answered with, against `SimChain`; which ids
//! reach the node and what is kept, against the node client and the recorded batch.

use std::{sync::Mutex, time::Duration};

use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_json, method, path, path_regex},
};

use super::*;
use crate::{
    adapters::{EngineGone, Follower, follower},
    clients::NodeClient,
    engine::{Config, Engine, EngineError, Event, Output},
    fixtures::{self, load, sample},
    sim::{
        Chain, Endpoint, GENESIS_TOKENS, SimChain, SimConfig, SimTx,
        testing::{tx, utxo},
        token_id,
    },
    types::{
        address::Network,
        eip4::{Asset, AssetType, Eip4, Standard},
        ergo::BoxById,
    },
};

fn unknown() -> TokenId {
    "ab".repeat(32).parse().unwrap()
}

fn sim() -> (SimChain, Tokens<SimChain>) {
    let sim = SimChain::new(Chain::new(SimConfig::default()));
    (sim.clone(), Tokens::new(sim))
}

/// An engine with no pool, so it knows no pending mint.
fn engine() -> Mutex<Engine> {
    Mutex::new(Engine::new(Config::default()))
}

fn joined(ids: &[TokenId]) -> String {
    ids.iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn ids_of(tokens: &[Arc<TokenMetadata>]) -> Vec<TokenId> {
    tokens.iter().map(|t| t.id).collect()
}

fn eip4(token: &TokenMetadata) -> &Eip4 {
    match &token.standard {
        Standard::Eip4(eip4) => eip4,
        Standard::None => panic!("{} follows EIP-4", token.id),
    }
}

/// Every genesis token as the indexer lists it, in request order, duplicates once and the
/// unknown id left out; ids in either case.
#[tokio::test]
async fn known_tokens_are_served_in_request_order_once_each() {
    let (sim, tokens) = sim();
    let mut ids: Vec<TokenId> = GENESIS_TOKENS
        .iter()
        .rev()
        .map(|(name, ..)| token_id(name))
        .collect();
    ids.insert(2, unknown());
    let mut asked = joined(&ids);
    asked.push(',');
    asked.push_str(&ids[0].to_string().to_uppercase());

    let served = tokens.metadata(&engine(), Some(&asked)).await.unwrap();
    let expected: Vec<TokenMetadata> = {
        let chain = sim.lock();
        chain
            .tokens(&ids)
            .into_iter()
            .map(|t| {
                let minting = chain.indexed_box(&t.minting_box_id).unwrap();
                TokenMetadata::minted(t, &minting.indexed.utxo)
            })
            .collect()
    };
    assert_eq!(expected.len(), GENESIS_TOKENS.len());
    assert_eq!(served.iter().map(|t| (**t).clone()).collect::<Vec<_>>(), expected);
    for token in &served {
        assert!(!eip4(token).name.is_empty(), "a genesis token is EIP-4 by its name");
    }
}

/// Tokens never change, so a token served once costs no node call again; an unknown id is
/// asked again, since the indexer may reach its mint later.
#[tokio::test]
async fn known_tokens_are_kept_and_unknown_ids_asked_again() {
    let (sim, tokens) = sim();
    let nft = token_id("nft-a");
    let asked = joined(&[nft, unknown()]);
    tokens.metadata(&engine(), Some(&asked)).await.unwrap();
    let calls = sim.calls().len();

    tokens
        .metadata(&engine(), Some(&nft.to_string()))
        .await
        .unwrap();
    assert_eq!(sim.calls().len(), calls, "no node call for a kept token");

    let served = tokens.metadata(&engine(), Some(&asked)).await.unwrap();
    assert_eq!(ids_of(&served), [nft]);
    assert_eq!(sim.calls()[calls..], [Endpoint::Tokens], "the unknown id is asked again");
}

/// Each token found reads its minting box once, and none is read again once kept; an unknown
/// id has no box to read.
#[tokio::test]
async fn each_token_found_reads_its_minting_box_once() {
    let (sim, tokens) = sim();
    let asked = joined(&[token_id("nft-a"), unknown(), token_id("nft-b")]);
    tokens.metadata(&engine(), Some(&asked)).await.unwrap();
    assert_eq!(sim.calls(), [Endpoint::Tokens, Endpoint::IndexedBox, Endpoint::IndexedBox]);

    tokens.metadata(&engine(), Some(&asked)).await.unwrap();
    assert_eq!(sim.calls()[3..], [Endpoint::Tokens], "only the unknown id is asked again");
}

/// A mint is served pending once the engine has it in its pool, at no more than the node call
/// that does not find it, until it is indexed, and confirmed from then on. Pending metadata is
/// never kept: another tx can mint the id.
#[tokio::test]
async fn a_mint_is_served_pending_then_confirmed() {
    let (sim, tokens) = sim();
    let engine = engine();
    let mut follower = Follower::new(sim.clone(), follower::Config::default());
    let mut now = tokio::time::Instant::now();
    let mut tick = async || {
        follower.tick(&engine, now).await.unwrap();
        now += Duration::from_secs(60);
    };
    let (id, first, second) = {
        let mut chain = sim.lock();
        let input = chain.utxo().into_values().next().unwrap().id;
        let to = chain.trees()[0].clone();
        (input, chain.mint(&input, 7, &to), chain.mint(&input, 9, &to))
    };
    let nft = token_id("nft-a");
    let asked = joined(&[id, nft, unknown()]);
    tokens.metadata(&engine, Some(&asked)).await.unwrap();

    let pending = |tx: &SimTx, emission| TokenMetadata {
        id,
        minting_tx_id: tx.id,
        emission,
        standard: Standard::None,
        pending: true,
    };
    sim.lock().submit(first.clone());
    tick().await;
    let calls = sim.calls().len();
    let served = tokens.metadata(&engine, Some(&asked)).await.unwrap();
    assert_eq!(ids_of(&served), [id, nft], "in request order, the unknown id left out");
    assert_eq!(*served[0], pending(&first, 7));
    assert!(!served[1].pending);
    assert_eq!(sim.calls()[calls..], [Endpoint::Tokens]);

    // Replaced by a tx minting the same id.
    sim.lock().drop_tx(&first.id);
    sim.lock().submit(second.clone());
    tick().await;
    let served = tokens.metadata(&engine, Some(&asked)).await.unwrap();
    assert_eq!(*served[0], pending(&second, 9));

    // Mined, but not indexed yet: the engine waits for the indexer, so it still has the mint.
    sim.lock().set_indexer_lag(1);
    sim.lock().mine_txs(vec![second.clone()]);
    tick().await;
    let served = tokens.metadata(&engine, Some(&asked)).await.unwrap();
    assert_eq!(*served[0], pending(&second, 9));

    sim.lock().settle_indexer();
    tick().await;
    let served = tokens.metadata(&engine, Some(&asked)).await.unwrap();
    assert_eq!(*served[0], TokenMetadata { pending: false, ..pending(&second, 9) });
}

/// An engine that a block with `mint` reaches, indexed already, right before or right after it
/// answers for its pool's mints.
struct MinedAround {
    engine: Mutex<Engine>,
    sim: SimChain,
    mint: Arc<SimTx>,
    before: bool,
}

impl MinedAround {
    fn mine(&self) {
        let block = {
            let mut chain = self.sim.lock();
            let mined = chain.mine_txs(vec![self.mint.clone()]);
            chain.oracle().indexed_block(mined.height)
        };
        (self.engine.lock().unwrap())
            .apply(Event::BlockApplied(block))
            .unwrap();
    }
}

impl EngineHandle for MinedAround {
    async fn apply(&self, event: Event) -> Result<Result<Vec<Output>, EngineError>, EngineGone> {
        self.engine.apply(event).await
    }

    async fn query(&self, query: Query) -> Result<Reply, EngineGone> {
        let mints = matches!(query, Query::PoolMints(_));
        if mints && self.before {
            self.mine();
        }
        let reply = self.engine.query(query).await;
        if mints && !self.before {
            self.mine();
        }
        reply
    }
}

/// A mint confirmed while a request for it runs is served, on whichever side of the pool's
/// answer its block lands.
#[tokio::test]
async fn a_mint_confirmed_during_a_request_is_served() {
    for before in [true, false] {
        let (sim, tokens) = sim();
        let (id, mint) = {
            let mut chain = sim.lock();
            let input = chain.utxo().into_values().next().unwrap().id;
            let to = chain.trees()[0].clone();
            (input, chain.mint(&input, 7, &to))
        };
        sim.lock().submit(mint.clone());
        let engine = MinedAround { engine: engine(), sim: sim.clone(), mint, before };
        Follower::new(sim, follower::Config::default())
            .tick(&engine, tokio::time::Instant::now())
            .await
            .unwrap();

        let served = tokens
            .metadata(&engine, Some(&id.to_string()))
            .await
            .unwrap();
        assert_eq!(ids_of(&served), [id], "mined before the answer: {before}");
        assert!(!served[0].pending, "the indexer knew it by its answer");
    }
}

/// A mint the indexer has is served confirmed, though the engine has not seen its block and
/// still holds it in its pool.
#[tokio::test]
async fn a_confirmed_mint_is_never_served_pending() {
    let (sim, tokens) = sim();
    let engine = engine();
    let mut follower = Follower::new(sim.clone(), follower::Config::default());
    let (id, mint) = {
        let mut chain = sim.lock();
        let input = chain.utxo().into_values().next().unwrap().id;
        let to = chain.trees()[0].clone();
        (input, chain.mint(&input, 7, &to))
    };
    sim.lock().submit(mint.clone());
    follower
        .tick(&engine, tokio::time::Instant::now())
        .await
        .unwrap();
    sim.lock().mine_txs(vec![mint]);

    let pool = engine.lock().unwrap().query(Query::PoolMints(vec![id]));
    assert!(matches!(pool, Reply::PoolMints(mints) if mints.len() == 1));
    let served = tokens
        .metadata(&engine, Some(&id.to_string()))
        .await
        .unwrap();
    assert_eq!(served.len(), 1);
    assert!(!served[0].pending);
}

/// A token the indexer lists whose minting box it no longer knows, as after a reorg that put
/// the mint back in the pool, is served pending.
#[tokio::test]
async fn a_mint_back_in_the_pool_is_served_pending() {
    let server = MockServer::start().await;
    let tokens = node(&server).await;
    let recorded: Vec<Value> = load("tokens_eip4");
    Mock::given(path("/blockchain/tokens"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([recorded[0]])))
        .mount(&server)
        .await;
    minting_boxes(&server, "box_by_id_unknown").await;

    let minting = load::<BoxById>("minting_box_picture").indexed.utxo;
    let id: TokenId = recorded[0]["id"].as_str().unwrap().parse().unwrap();
    let mut input = utxo(1, 0, 1, &[]);
    input.id = id;
    let mut mint = tx(2, vec![input], vec![minting.clone()]);
    mint.id = minting.transaction_id;
    let engine = engine();
    {
        let mut engine = engine.lock().unwrap();
        let chain = Chain::new(SimConfig::default());
        let tip = chain.tip();
        let block = chain.oracle().indexed_block(tip.height);
        engine.apply(Event::BlockApplied(block)).unwrap();
        let txs = vec![mint].into();
        engine
            .apply(Event::MempoolSnapshot { txs, observed_tip: tip })
            .unwrap();
    }
    let served = tokens
        .metadata(&engine, Some(&id.to_string()))
        .await
        .unwrap();
    assert_eq!(served.len(), 1);
    assert!(served[0].pending);
    assert_eq!(served[0].minting_tx_id, minting.transaction_id);
    assert_eq!(eip4(&served[0]).name.as_ref(), "Token Name");
    assert!(eip4(&served[0]).asset.is_some());
    assert!(tokens.cache.get(&id).is_none());
}

#[tokio::test]
async fn ids_are_refused_before_any_node_call() {
    let (sim, tokens) = sim();
    let id = token_id("nft-a").to_string();
    let over = vec![id.as_str(); MAX_IDS + 1].join(",");
    for (ids, code) in [
        (None, "invalid_ids"),
        (Some(""), "invalid_ids"),
        (Some(over.as_str()), "invalid_ids"),
        (Some("abcd"), "invalid_token_id"),
        (Some(&format!("{id},")), "invalid_token_id"),
        (Some(&format!("{id},,{id}")), "invalid_token_id"),
        (Some(&format!("{id}0")), "invalid_token_id"),
        (Some(&format!(" {id}")), "invalid_token_id"),
    ] {
        let error = tokens.metadata(&engine(), ids).await.unwrap_err();
        assert_eq!(error.code(), code, "{ids:?}");
    }
    assert!(sim.calls().is_empty(), "no node call");

    let most = vec![id.as_str(); MAX_IDS].join(",");
    assert_eq!(tokens.metadata(&engine(), Some(&most)).await.unwrap().len(), 1);
}

async fn node(server: &MockServer) -> Tokens<NodeClient> {
    Tokens::new(NodeClient::new(reqwest::Client::new(), &server.uri(), Network::Mainnet))
}

/// Answers every minting box read with the recorded box `name`, whatever its id.
async fn minting_boxes(server: &MockServer, name: &str) {
    Mock::given(method("GET"))
        .and(path_regex("^/blockchain/box/byId/"))
        .respond_with(
            ResponseTemplate::new(fixtures::status(name))
                .set_body_raw(fixtures::text(name), "application/json"),
        )
        .mount(server)
        .await;
}

/// The recorded EIP-4 mints: the picture NFT with its type and artwork from its minting box,
/// the plain token with none.
#[tokio::test]
async fn the_recorded_mints_are_served_with_their_assets() {
    let server = MockServer::start().await;
    let tokens = node(&server).await;
    let manifest = fixtures::manifest();
    let fixtures = &manifest["fixtures"];
    Mock::given(path("/blockchain/tokens"))
        .and(body_json(&fixtures["tokens_eip4"]["body"]))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(fixtures::text("tokens_eip4"), "application/json"),
        )
        .expect(1)
        .mount(&server)
        .await;
    for name in ["minting_box_picture", "minting_box_plain"] {
        Mock::given(method("GET"))
            .and(path(fixtures[name]["path"].as_str().unwrap()))
            .respond_with(
                ResponseTemplate::new(200).set_body_raw(fixtures::text(name), "application/json"),
            )
            .expect(1)
            .mount(&server)
            .await;
    }
    let ids: Vec<TokenId> =
        serde_json::from_value(fixtures["tokens_eip4"]["body"].clone()).unwrap();
    let served = tokens
        .metadata(&engine(), Some(&joined(&ids)))
        .await
        .unwrap();
    assert_eq!(ids_of(&served), ids);
    for (token, name) in served
        .iter()
        .zip(["minting_box_picture", "minting_box_plain"])
    {
        let minting: Value = load(name);
        assert_eq!(token.minting_tx_id.to_string(), minting["transactionId"].as_str().unwrap());
        assert_eq!(token.standard.as_str(), "eip-4", "{name}");
    }

    let picture = eip4(&served[0])
        .asset
        .as_deref()
        .expect("the picture NFT has an asset");
    assert_eq!(picture.asset_type, AssetType::NftPicture);
    assert!(picture.artwork_hash.is_some());
    assert!(
        picture
            .artwork_url
            .as_deref()
            .unwrap()
            .starts_with("https://")
    );
    assert!(
        picture
            .artwork_cover
            .as_deref()
            .unwrap()
            .starts_with("https://")
    );
    assert_eq!(eip4(&served[1]).asset, None, "the plain token has none");

    tokens
        .metadata(&engine(), Some(&joined(&ids)))
        .await
        .unwrap();
}

/// A token whose minting box the indexer no longer knows (a reorg since its listing) has no
/// mint tx to serve: it is left out and not kept, so it is asked again.
#[tokio::test]
async fn a_token_whose_minting_box_is_unknown_is_left_out_and_not_kept() {
    let server = MockServer::start().await;
    let tokens = node(&server).await;
    let nft = sample("nft");
    let recorded: Vec<Value> = load("tokens");
    Mock::given(path("/blockchain/tokens"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([recorded[0]])))
        .expect(2)
        .mount(&server)
        .await;
    minting_boxes(&server, "box_by_id_unknown").await;

    for _ in 0..2 {
        assert!(
            tokens
                .metadata(&engine(), Some(&nft))
                .await
                .unwrap()
                .is_empty()
        );
    }
}

/// A `503` reading a minting box fails the request; a token whose box was read before it is
/// kept, so a retry asks only for the rest.
#[tokio::test]
async fn a_503_reading_a_minting_box_fails_the_request_and_keeps_the_reads_done() {
    let server = MockServer::start().await;
    let tokens = node(&server).await;
    let recorded: Vec<Value> = load("tokens");
    let [nft, small] = ["nft", "smallSupplyToken"].map(sample);
    Mock::given(path("/blockchain/tokens"))
        .and(body_json(json!([nft, small])))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([recorded[0], recorded[1]])))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/blockchain/tokens"))
        .and(body_json(json!([nft])))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([recorded[0]])))
        .expect(1)
        .mount(&server)
        .await;
    let read = format!("/blockchain/box/byId/{}", recorded[1]["boxId"].as_str().unwrap());
    Mock::given(path(read))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(fixtures::text("minting_box_plain"), "application/json"),
        )
        .expect(1)
        .mount(&server)
        .await;
    // Answered after the read that succeeds, so that one is done when this one fails.
    Mock::given(path_regex("^/blockchain/box/byId/"))
        .respond_with(
            ResponseTemplate::new(503)
                .insert_header("Retry-After", "3")
                .set_delay(Duration::from_millis(100)),
        )
        .mount(&server)
        .await;

    let both = format!("{nft},{small}");
    let error = tokens.metadata(&engine(), Some(&both)).await.unwrap_err();
    assert_eq!(error, ApiError::NodeUnavailable { retry_after: Some(Duration::from_secs(3)) });
    let [nft_id, small_id]: [TokenId; 2] = [&nft, &small].map(|id| id.parse().unwrap());
    assert!(tokens.cache.get(&nft_id).is_none());
    assert!(tokens.cache.get(&small_id).is_some(), "the read done before the failure is kept");

    tokens.metadata(&engine(), Some(&both)).await.unwrap_err();
}

/// The node is asked only for the ids not kept, once each, in request order.
#[tokio::test]
async fn only_missing_ids_reach_the_node() {
    let server = MockServer::start().await;
    let tokens = node(&server).await;
    let recorded: Vec<Value> = load("tokens");
    let [nft, small, large] = ["nft", "smallSupplyToken", "largeSupplyToken"].map(sample);
    minting_boxes(&server, "minting_box_plain").await;
    Mock::given(method("POST"))
        .and(path("/blockchain/tokens"))
        .and(body_json(json!([nft])))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([recorded[0]])))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/blockchain/tokens"))
        .and(body_json(json!([small, large])))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!([recorded[1], recorded[2]])))
        .expect(1)
        .mount(&server)
        .await;

    tokens.metadata(&engine(), Some(&nft)).await.unwrap();
    let served = tokens
        .metadata(&engine(), Some(&format!("{small},{nft},{small},{large}")))
        .await
        .unwrap();
    let names: Vec<&str> = served.iter().map(|t| &*eip4(t).name).collect();
    assert_eq!(names, ["ERGUSD-PT", "Emission Contract NFT", "Reemission Token"]);
}

/// The recorded batch, its unknown id left out.
#[tokio::test]
async fn the_recorded_batch_is_served() {
    let server = MockServer::start().await;
    let tokens = node(&server).await;
    let requested = fixtures::manifest()["fixtures"]["tokens"]["body"].clone();
    minting_boxes(&server, "minting_box_plain").await;
    Mock::given(path("/blockchain/tokens"))
        .and(body_json(&requested))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(fixtures::text("tokens"), "application/json"),
        )
        .mount(&server)
        .await;
    let ids: Vec<TokenId> = serde_json::from_value(requested).unwrap();
    let served = tokens
        .metadata(&engine(), Some(&joined(&ids)))
        .await
        .unwrap();
    assert_eq!(ids_of(&served), [ids[0], ids[1], ids[3]]);
}

/// A node `503` fails the whole request with its wait, even if some ids are kept.
#[tokio::test]
async fn a_503_fails_the_request_with_its_wait() {
    let server = MockServer::start().await;
    let tokens = node(&server).await;
    Mock::given(path("/blockchain/tokens"))
        .respond_with(ResponseTemplate::new(503).insert_header("Retry-After", "7"))
        .mount(&server)
        .await;
    let error = tokens
        .metadata(&engine(), Some(&sample("nft")))
        .await
        .unwrap_err();
    assert_eq!(error, ApiError::NodeUnavailable { retry_after: Some(Duration::from_secs(7)) });
}

/// A token weighs its strings and its asset's, so the budget bounds tokens with long
/// descriptions too.
#[test]
fn the_cache_stays_within_its_budget() {
    let with = |n: u8, description: usize, asset: Option<Asset>| TokenMetadata {
        id: crate::sim::testing::digest(n),
        minting_tx_id: crate::sim::testing::digest(n),
        emission: 1,
        pending: false,
        standard: Standard::Eip4(Eip4 {
            name: "n".into(),
            description: "d".repeat(description).into(),
            decimals: 0,
            asset: asset.map(Box::new),
        }),
    };
    let token = |n, description| with(n, description, None);
    assert_eq!(weight(&token(0, 1000)) - weight(&token(0, 0)), 1000);
    let nft = with(
        0,
        0,
        Some(Asset {
            asset_type: AssetType::NftPicture,
            artwork_hash: None,
            artwork_url: Some("u".repeat(1000).into()),
            artwork_cover: None,
        }),
    );
    assert!(weight(&nft) - weight(&token(0, 0)) > 1000, "an asset's links are weighed");

    let cache = cache(1 << 20);
    for n in 0..=u8::MAX {
        // About the longest a box can hold.
        let token = Arc::new(token(n, 4000));
        cache.insert(token.id, token);
    }
    cache.run_pending_tasks();
    assert!(cache.weighted_size() <= 1 << 20, "{}", cache.weighted_size());
    assert!(cache.entry_count() >= 200, "{}", cache.entry_count());
}
