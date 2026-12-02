use std::{collections::hash_map::Entry, hash::Hash};

use fxhash::FxHashMap;

use crate::TRead;

/// Items pinned in a tcache until their blocker clears, bucketed by it. An
/// item waits for one blocker; a chain of waits is an unblock, then a park on
/// the next blocker. Duplicates and expiry are the owner's rules.
pub struct Waiting<Blocker, Meta> {
    blocked_on: FxHashMap<Blocker, Vec<Pending<Meta>>>,
    max_keys: usize,
}

pub struct Pending<Meta> {
    pub read: TRead,
    pub meta: Meta,
}

#[must_use]
pub enum Unblocked<Meta> {
    Ready(Pending<Meta>),
    /// The ring overwrote the bytes; the pin is already dropped.
    Lost(Meta),
}

impl<Blocker: Copy + Eq + Hash, Meta> Waiting<Blocker, Meta> {
    pub fn new(max_keys: usize) -> Self {
        assert!(max_keys > 0);
        Self { blocked_on: FxHashMap::default(), max_keys }
    }

    /// False when a new blocker would pass `max_keys`.
    pub fn park(&mut self, blocker: Blocker, pending: Pending<Meta>) -> bool {
        let keys = self.blocked_on.len();
        match self.blocked_on.entry(blocker) {
            Entry::Occupied(mut bucket) => bucket.get_mut().push(pending),
            Entry::Vacant(bucket) if keys < self.max_keys => {
                bucket.insert(vec![pending]);
            }
            Entry::Vacant(_) => return false,
        }
        true
    }

    /// The bucket leaves the map first, so an item parked again on the same
    /// blocker while the caller iterates is not yielded.
    pub fn unblock(
        &mut self,
        blocker: &Blocker,
    ) -> impl Iterator<Item = Unblocked<Meta>> + use<Blocker, Meta> {
        let bucket = self.blocked_on.remove(blocker).unwrap_or_default();
        bucket.into_iter().map(|pending| {
            if pending.read.is_live() {
                Unblocked::Ready(pending)
            } else {
                Unblocked::Lost(pending.meta)
            }
        })
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&Blocker, &Pending<Meta>) -> bool) {
        self.blocked_on.retain(|blocker, bucket| {
            bucket.retain(|pending| keep(blocker, pending));
            !bucket.is_empty()
        });
    }

    pub fn waiting_on(&self, blocker: &Blocker) -> &[Pending<Meta>] {
        self.blocked_on.get(blocker).map_or(&[], Vec::as_slice)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Blocker, &[Pending<Meta>])> {
        self.blocked_on.iter().map(|(blocker, bucket)| (blocker, bucket.as_slice()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{TCache, TCacheId, TCacheProducer, TCacheRead, TCacheReader, TProducer, TReadMode};

    const RING: usize = 1 << 16;

    /// Declared before the reader its reads point into.
    struct Rig {
        waiting: Waiting<u8, u32>,
        producer: TProducer,
        reader: TCacheReader,
    }

    impl Rig {
        fn new(max_keys: usize) -> Self {
            let producer = TCache::producer(TCacheId::NetworkProcessing, RING);
            let reader =
                TCacheReader::single(producer.cache_ref(), "waiting", TReadMode::Sliding).unwrap();
            Self { waiting: Waiting::new(max_keys), producer, reader }
        }

        fn write(&mut self, len: usize) -> TCacheRead {
            self.producer.loop_start();
            self.producer.write_with(len, |buf| buf.fill(0xAB)).expect("room in the ring")
        }

        fn pending(&mut self, meta: u32) -> Pending<u32> {
            let read = self.write(8);
            Pending { read: self.reader.acquire(read), meta }
        }

        fn park(&mut self, blocker: u8, meta: u32) -> bool {
            let pending = self.pending(meta);
            self.waiting.park(blocker, pending)
        }

        /// Reads far enough ahead that the reader drops its oldest pins.
        fn lap(&mut self) {
            const CHUNK: usize = 1 << 10;
            for _ in 0..2 * RING / CHUNK {
                let read = self.write(CHUNK);
                drop(self.reader.acquire(read));
                self.reader.free();
            }
        }

        fn unblock(&mut self, blocker: u8) -> (Vec<u32>, Vec<u32>) {
            let (mut ready, mut lost) = (Vec::new(), Vec::new());
            for unblocked in self.waiting.unblock(&blocker) {
                match unblocked {
                    Unblocked::Ready(pending) => ready.push(pending.meta),
                    Unblocked::Lost(meta) => lost.push(meta),
                }
            }
            (ready, lost)
        }
    }

    #[test]
    fn unblock_hands_back_its_bucket_in_park_order() {
        let mut rig = Rig::new(2);
        assert!(rig.park(1, 10));
        assert!(rig.park(2, 20));
        assert!(rig.park(1, 11));
        assert_eq!(rig.waiting.waiting_on(&1).len(), 2);

        assert_eq!(rig.unblock(1), (vec![10, 11], vec![]));
        assert!(rig.waiting.waiting_on(&1).is_empty());
        assert_eq!(rig.unblock(1), (vec![], vec![]), "a bucket unblocks once");
        assert_eq!(rig.waiting.iter().map(|(blocker, _)| *blocker).collect::<Vec<_>>(), [2]);
    }

    #[test]
    fn a_new_blocker_past_the_key_cap_is_refused() {
        let mut rig = Rig::new(1);
        assert!(rig.park(1, 10));
        assert!(!rig.park(2, 20), "a second key");
        assert!(rig.park(1, 11), "a known key takes more items");
        assert!(rig.waiting.waiting_on(&2).is_empty());
    }

    #[test]
    fn an_overwritten_item_unblocks_as_lost() {
        let mut rig = Rig::new(2);
        assert!(rig.park(1, 10));
        rig.lap();
        assert!(rig.park(1, 11));

        assert_eq!(rig.unblock(1), (vec![11], vec![10]));
    }

    #[test]
    fn retain_drops_items_and_their_empty_buckets() {
        let mut rig = Rig::new(2);
        assert!(rig.park(1, 10));
        assert!(rig.park(1, 11));
        assert!(rig.park(2, 20));

        rig.waiting.retain(|blocker, pending| *blocker == 1 && pending.meta == 11);
        assert_eq!(rig.waiting.iter().count(), 1, "the emptied bucket is gone");
        assert!(rig.park(2, 21), "and its key is free again");
        assert_eq!(rig.unblock(1), (vec![11], vec![]));
    }

    /// The caller may park on the blocker it is unblocking.
    #[test]
    fn an_item_parked_during_unblock_waits_for_the_next() {
        let mut rig = Rig::new(1);
        assert!(rig.park(1, 10));
        let mut yielded = 0;
        for unblocked in rig.waiting.unblock(&1) {
            let Unblocked::Ready(pending) = unblocked else { panic!("the read is live") };
            assert!(rig.waiting.park(1, pending));
            yielded += 1;
        }
        assert_eq!(yielded, 1);
        assert_eq!(rig.waiting.waiting_on(&1).len(), 1);
    }
}
