//! The box service: one box by id, spent or not, for clients that hold an id and want the box,
//! like Fleet's `getBoxes({ where: { boxId } })`, or a past state of a contract.
//!
//! A box id is not a key: the read keeps no engine state and streams nothing, so it is outside
//! the key policy. It costs one engine query and at most one node call.

use std::sync::Arc;

use crate::{
    adapters::EngineHandle,
    api::{ApiError, http::DEFAULT_RETRY},
    clients::NodeSource,
    engine::{Query, Reply},
    types::ergo::{BoxId, TxId, UTxO},
};

/// A box, spent or not: confirmed, with the height of the block that included it, or created
/// by a pool tx, with none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundBox {
    pub utxo: Arc<UTxO>,
    pub inclusion_height: Option<u32>,
    /// `None` while a tx can spend it.
    pub spent_by: Option<SpentBy>,
}

/// The tx that spends a box. A pending one can still be dropped or replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpentBy {
    pub tx_id: TxId,
    pub pending: bool,
}

pub struct Boxes<S> {
    source: S,
}

impl<S: NodeSource> Boxes<S> {
    pub fn new(source: S) -> Self {
        Self { source }
    }

    /// The box `id`, spent or not, and by which tx; `box_not_found` if neither the pool nor
    /// the indexer has it. Without a pool snapshot, as after a reorg until the next one, only a
    /// box a block spent is served: any other may be pending or spent in the pool, and is
    /// `not_ready`.
    ///
    /// The engine's pool snapshot first: a box a pool tx creates is served from it, with no
    /// node call, so until the engine applies the block that confirms it, it is still pending,
    /// and a spend in that block is not seen: asking the indexer would cost a call for every
    /// pending box. Any other is the indexer's, which keeps spent boxes; for these a spend in a
    /// block wins over one in the pool, since the snapshot can be older than the block. Not
    /// `/utxo/withPool/byId`, which has no box a block spent and can't tell a confirmed box from a
    /// pending one (node 6.0.8, `UtxoApiRoute.withPoolById`). Not the box cache either: it
    /// can't say whether a box is spent, so a hit would still need the indexer. Nothing read
    /// is kept: a reorg can undo a spend.
    pub async fn by_id(
        &self,
        engine: &impl EngineHandle,
        id: &BoxId,
    ) -> Result<FoundBox, ApiError> {
        let pool = match engine.query(Query::PoolBox(*id)).await? {
            Reply::PoolBox(answer) => answer,
            other => unreachable!("`Query::PoolBox` answered {other:?}"),
        };
        let pending = (pool.as_ref())
            .and_then(|p| p.spent_by)
            .map(|tx_id| SpentBy { tx_id, pending: true });
        let no_pool = pool.is_none();
        if let Some(utxo) = pool.and_then(|p| p.created) {
            return Ok(FoundBox { utxo, inclusion_height: None, spent_by: pending });
        }
        let found = (self.source.indexed_box(id).await).map_err(|e| ApiError::from(&e))?;
        if no_pool && found.as_ref().is_none_or(|b| b.spent_by.is_none()) {
            return Err(ApiError::NotReady { retry_after: DEFAULT_RETRY });
        }
        let found = found.ok_or(ApiError::BoxNotFound)?;
        let confirmed = found
            .spent_by
            .map(|tx_id| SpentBy { tx_id, pending: false });
        Ok(FoundBox {
            utxo: Arc::new(found.indexed.utxo),
            inclusion_height: Some(found.indexed.inclusion_height),
            spent_by: confirmed.or(pending),
        })
    }
}

#[cfg(test)]
#[path = "boxes_tests.rs"]
mod tests;
