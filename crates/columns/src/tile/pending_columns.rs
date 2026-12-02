use std::time::Duration;

use silver_beacon_state_data::SLOTS_PER_EPOCH;
use silver_common::{Nanos, Pending, SszCache, Waiting, ssz_view::NUMBER_OF_COLUMNS};

use crate::{
    BlockRoot,
    availability::ColumnTracker,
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
/// Gossip opens at most half the keys, so it never crowds out sidecars this
/// node asked for. Every sidecar dropped here leaves the received columns.
pub(super) struct PendingColumns {
    pub(super) waiting: Waiting<BlockRoot, ColumnMeta>,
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
        if siblings.is_empty() && !self.opens_key(column.source.gossip_subnet.is_some()) {
            return false;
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

    /// A key is gossip's when gossip parked its first sidecar.
    fn opens_key(&self, gossip: bool) -> bool {
        let keys = self.waiting.iter().count();
        let gossip_keys = || {
            let opened_by_gossip = |held: &[Pending<ColumnMeta>]| {
                held.first().is_some_and(|first| first.meta.source.gossip_subnet.is_some())
            };
            self.waiting.iter().filter(|(_, held)| opened_by_gossip(held)).count()
        };
        keys < MAX_KEYS && (!gossip || gossip_keys() < MAX_GOSSIP_KEYS)
    }

    pub(super) fn reject(&mut self, blocker: &BlockRoot, tracker: &mut ColumnTracker) {
        self.drop_where(|on, _| on == blocker, tracker);
    }

    /// The age is the time since this reader took the sidecar.
    pub(super) fn expire(&mut self, now: Nanos, tracker: &mut ColumnTracker) {
        if now.saturating_sub(self.swept_at).0 < EXPIRY_SWEEP.as_nanos() as u64 {
            return;
        }
        self.swept_at = now;
        let hold = self.hold.as_nanos() as u64;
        self.drop_where(|_, held| now.saturating_sub(held.read.acquired).0 >= hold, tracker);
    }

    pub(super) fn retain_from(&mut self, seq: u64, tracker: &mut ColumnTracker) {
        self.drop_where(
            |_, held| held.meta.source.ssz_cache == SszCache::DataColumns && held.read.seq() < seq,
            tracker,
        );
    }

    fn drop_where(
        &mut self,
        mut drop: impl FnMut(&BlockRoot, &Pending<ColumnMeta>) -> bool,
        tracker: &mut ColumnTracker,
    ) {
        self.waiting.retain(|blocker, held| {
            let dropped = drop(blocker, held);
            if dropped {
                tracker.forget(held.meta.block_root, held.meta.column_index);
            }
            !dropped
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
