use std::time::Duration;

use silver_beacon_state_data::SLOTS_PER_EPOCH;
use silver_common::{Nanos, Pending, SszCache, Unblocked, Waiting, ssz_view::NUMBER_OF_COLUMNS};

use crate::{
    BlockRoot,
    validate::{ColumnSource, PendingColumn},
};

const MAX_GOSSIP_KEYS: usize = 2 * SLOTS_PER_EPOCH as usize;
/// Sync fetches columns at most this many slots above its tail, one key per
/// Gloas slot.
const MAX_FETCHED_KEYS: usize = 128;
const MAX_KEYS: usize = MAX_GOSSIP_KEYS + MAX_FETCHED_KEYS;
const EXPIRY_SWEEP: Duration = Duration::from_secs(12);

pub(super) struct ColumnMeta {
    pub(super) block_root: BlockRoot,
    pub(super) column_index: u8,
    pub(super) source: ColumnSource,
}

/// Sidecars that cannot be checked until a block validates, keyed by that
/// block's root: its own on Gloas, its parent's on Fulu. Nothing ties a held
/// sidecar to its block yet, so a key keeps the first copy of each column.
/// Gossip opens at most its own quota of keys, so it never crowds out
/// sidecars this node asked for. Every sidecar dropped here is reported to the
/// caller.
pub(super) struct PendingColumns {
    waiting: Waiting<BlockRoot, ColumnMeta>,
    /// An epoch: range sync delivers a batch's blocks well within it, and a
    /// missing parent is fetched by root sooner still.
    hold: Duration,
    swept_at: Nanos,
}

impl PendingColumns {
    pub(super) fn new(hold: Duration) -> Self {
        Self { waiting: Waiting::new(MAX_KEYS), hold, swept_at: Nanos::now() }
    }

    pub(super) fn park(
        &mut self,
        blocker: BlockRoot,
        block_root: BlockRoot,
        column_index: u64,
        column: PendingColumn,
    ) -> bool {
        debug_assert!(column_index < NUMBER_OF_COLUMNS as u64);
        let column_index = column_index as u8;
        let siblings = self.waiting.waiting_on(&blocker);
        if siblings.is_empty() && column.source.gossip_subnet.is_some() {
            // A key is gossip's when gossip parked its first sidecar.
            let opened_by_gossip = |held: &[Pending<ColumnMeta>]| {
                held.first().is_some_and(|first| first.meta.source.gossip_subnet.is_some())
            };
            let gossip_keys = self.waiting.iter().filter(|(_, held)| opened_by_gossip(held));
            if gossip_keys.count() >= MAX_GOSSIP_KEYS {
                return false;
            }
        }
        let duplicate = siblings.iter().any(|held| {
            held.meta.block_root == block_root && held.meta.column_index == column_index
        });
        if duplicate || siblings.len() >= NUMBER_OF_COLUMNS {
            return false;
        }
        let PendingColumn { sidecar, source } = column;
        let meta = ColumnMeta { block_root, column_index, source };
        self.waiting.park(blocker, Pending { read: sidecar, meta })
    }

    pub(super) fn unblock(
        &mut self,
        blocker: &BlockRoot,
    ) -> impl Iterator<Item = Unblocked<ColumnMeta>> + use<> {
        if !self.waiting.waiting_on(blocker).is_empty() {
            silver_log::info!(root = hex::encode(blocker), "draining data columns for root");
        }
        self.waiting.unblock(blocker)
    }

    pub(super) fn reject(&mut self, blocker: &BlockRoot, dropped: impl FnMut(&ColumnMeta)) {
        self.drop_where(|on, _| on == blocker, dropped);
    }

    /// The age is the time since this reader took the sidecar.
    pub(super) fn expire(&mut self, now: Nanos, dropped: impl FnMut(&ColumnMeta)) {
        if now.saturating_sub(self.swept_at).0 < EXPIRY_SWEEP.as_nanos() as u64 {
            return;
        }
        self.swept_at = now;
        let hold = self.hold.as_nanos() as u64;
        self.drop_where(|_, held| now.saturating_sub(held.read.acquired).0 >= hold, dropped);
    }

    pub(super) fn retain_from(&mut self, seq: u64, dropped: impl FnMut(&ColumnMeta)) {
        self.drop_where(
            |_, held| held.meta.source.ssz_cache == SszCache::DataColumns && held.read.seq() < seq,
            dropped,
        );
    }

    fn drop_where(
        &mut self,
        mut drop: impl FnMut(&BlockRoot, &Pending<ColumnMeta>) -> bool,
        mut dropped: impl FnMut(&ColumnMeta),
    ) {
        self.waiting.retain(|blocker, held| {
            let drop = drop(blocker, held);
            if drop {
                dropped(&held.meta);
            }
            !drop
        });
    }

    #[cfg(test)]
    pub(super) fn contains(&self, key: &BlockRoot) -> bool {
        !self.waiting.waiting_on(key).is_empty()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.waiting.iter().next().is_none()
    }

    #[cfg(test)]
    pub(super) fn len_of(&self, key: &BlockRoot) -> usize {
        self.waiting.waiting_on(key).len()
    }
}

#[cfg(test)]
mod tests {
    use silver_common::{
        IngestionTime, P2pStreamId, StreamProtocol, TCache, TCacheId, TCacheProducer, TCacheReader,
        TProducer, TReadMode,
    };

    use super::*;

    /// Declared before the reader its reads point into.
    struct Rig {
        columns: PendingColumns,
        producer: TProducer,
        reader: TCacheReader,
    }

    impl Rig {
        fn new() -> Self {
            let producer = TCache::producer(TCacheId::RpcColumns, 1 << 16);
            let reader =
                TCacheReader::single(producer.cache_ref(), "pending_columns", TReadMode::Sliding)
                    .unwrap();
            let hold = Duration::from_secs(384);
            Self { columns: PendingColumns::new(hold), producer, reader }
        }

        fn park(&mut self, key: usize, gossip: bool) -> bool {
            self.producer.loop_start();
            let read = self.producer.write_with(8, |buf| buf.fill(0xAB)).expect("room");
            let source = ColumnSource {
                stream_id: P2pStreamId::new(1, 0, StreamProtocol::GossipSub, true),
                ssz_cache: SszCache::Rpc,
                domain: None,
                gossip_subnet: gossip.then_some(0),
                recv_ts: IngestionTime::now(),
            };
            let column = PendingColumn { sidecar: self.reader.acquire(read), source };
            let mut root = [0u8; 32];
            root[..8].copy_from_slice(&(key as u64).to_le_bytes());
            self.columns.park(root, root, 0, column)
        }
    }

    #[test]
    fn fetched_sidecars_keep_a_full_fetch_ceiling_beside_gossip() {
        let mut rig = Rig::new();
        for key in 0..MAX_GOSSIP_KEYS {
            assert!(rig.park(key, true), "gossip key {key}");
        }
        assert!(!rig.park(MAX_GOSSIP_KEYS, true), "gossip is at its quota");

        for key in MAX_GOSSIP_KEYS..MAX_KEYS {
            assert!(rig.park(key, false), "fetched key {key}");
        }
        assert!(!rig.park(MAX_KEYS, false), "every key is taken");
    }
}
