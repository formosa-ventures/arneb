//! Fixed-size loser tree for merging sorted inputs.

use std::cmp::Ordering;

/// An entry retains its leaf identity even when its key represents EOF.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TreeEntry<T> {
    pub(crate) lane: usize,
    pub(crate) key: T,
}

/// One loser per internal node, with leaves numbered K..2K.
/// Keys are owned scalar values (or a compact state for indirect comparison).
#[derive(Debug)]
pub(crate) struct LoserTree<const K: usize, T: Copy> {
    losers: [TreeEntry<T>; K],
    winner: Option<TreeEntry<T>>,
}

impl<const K: usize, T: Copy> LoserTree<K, T> {
    /// Build in O(K), including non-power-of-two fan-in.
    pub(crate) fn new(
        keys: [T; K],
        mut compare: impl FnMut(TreeEntry<T>, TreeEntry<T>) -> Ordering,
    ) -> Self {
        let mut tree = Self {
            losers: std::array::from_fn(|lane| TreeEntry {
                lane,
                key: keys[lane],
            }),
            winner: None,
        };
        if K != 0 {
            tree.winner = Some(tree.build(1, &keys, &mut compare));
        }
        tree
    }

    fn build(
        &mut self,
        node: usize,
        keys: &[T; K],
        compare: &mut impl FnMut(TreeEntry<T>, TreeEntry<T>) -> Ordering,
    ) -> TreeEntry<T> {
        if node >= K {
            let lane = node - K;
            return TreeEntry {
                lane,
                key: keys[lane],
            };
        }
        let left = self.build(node * 2, keys, compare);
        let right = self.build(node * 2 + 1, keys, compare);
        if compare(left, right) == Ordering::Greater {
            self.losers[node] = left;
            right
        } else {
            self.losers[node] = right;
            left
        }
    }

    pub(crate) fn winner(&self) -> Option<TreeEntry<T>> {
        self.winner
    }

    /// Replace only the changed winner's key and replay its path in O(log K).
    pub(crate) fn replay(
        &mut self,
        key: T,
        mut compare: impl FnMut(TreeEntry<T>, TreeEntry<T>) -> Ordering,
    ) {
        let Some(mut winner) = self.winner else {
            return;
        };
        winner.key = key;
        let mut parent = (winner.lane + K) / 2;
        while parent != 0 {
            let loser = &mut self.losers[parent];
            if compare(winner, *loser) == Ordering::Greater {
                std::mem::swap(&mut winner, loser);
            }
            parent /= 2;
        }
        self.winner = Some(winner);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check<const K: usize>() {
        let inputs: [Vec<i32>; K] =
            std::array::from_fn(|i| (0..7).map(|j| j * 3 + (i % 4) as i32).collect());
        let mut expected: Vec<_> = inputs.iter().flatten().copied().collect();
        expected.sort_unstable();
        let mut offsets = [0; K];
        let cmp = |a: usize, b: usize, offsets: &[usize; K]| match (
            inputs[a].get(offsets[a]),
            inputs[b].get(offsets[b]),
        ) {
            (Some(a), Some(b)) => a.cmp(b),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        };
        let mut tree = LoserTree::<K, ()>::new([(); K], |a, b| cmp(a.lane, b.lane, &offsets));
        let mut actual = Vec::new();
        while let Some(winner) = tree.winner().map(|entry| entry.lane) {
            let Some(value) = inputs[winner].get(offsets[winner]) else {
                break;
            };
            actual.push(*value);
            offsets[winner] += 1;
            tree.replay((), |a, b| cmp(a.lane, b.lane, &offsets));
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn merges_arbitrary_fan_in() {
        check::<0>();
        check::<1>();
        check::<2>();
        check::<3>();
        check::<4>();
        check::<5>();
        check::<8>();
        check::<17>();
    }

    fn check_cached_tree<const K: usize>() {
        use crate::sort_comparator::CachedKey;
        // Ragged inputs, empty lanes, real u64::MAX, equal keys and NULL.
        let inputs: [Vec<CachedKey>; K] = std::array::from_fn(|lane| {
            if lane % 5 == 0 {
                Vec::new()
            } else {
                let mut keys = vec![CachedKey::NullFirst];
                keys.extend((0..lane % 4 + 1).map(|_| CachedKey::Value(lane as u64 % 3)));
                keys.extend([CachedKey::Value(u64::MAX), CachedKey::NullLast]);
                keys
            }
        });
        let mut expected: Vec<_> = inputs
            .iter()
            .enumerate()
            .flat_map(|(lane, keys)| keys.iter().copied().map(move |key| (key, lane)))
            .collect();
        expected.sort_unstable();
        let mut offsets = [0; K];
        let compare = |a: TreeEntry<CachedKey>, b: TreeEntry<CachedKey>| {
            (a.key, a.lane).cmp(&(b.key, b.lane))
        };
        let mut tree = LoserTree::<K, CachedKey>::new(
            std::array::from_fn(|lane| inputs[lane].first().copied().unwrap_or(CachedKey::Max)),
            compare,
        );
        let mut actual = Vec::new();
        while let Some(winner) = tree.winner() {
            if winner.key == CachedKey::Max {
                break;
            }
            assert_eq!(winner.key, inputs[winner.lane][offsets[winner.lane]]);
            actual.push((winner.key, winner.lane));
            offsets[winner.lane] += 1;
            let next = inputs[winner.lane]
                .get(offsets[winner.lane])
                .copied()
                .unwrap_or(CachedKey::Max);
            let mut comparisons = 0;
            tree.replay(next, |a, b| {
                comparisons += 1;
                compare(a, b)
            });
            let depth = usize::BITS - K.next_power_of_two().leading_zeros() - 1;
            assert!(comparisons <= depth as usize);
        }
        assert_eq!(actual, expected);
        assert!(tree
            .winner()
            .is_none_or(|entry| entry.key == CachedKey::Max));
    }

    #[test]
    fn cached_tree_arbitrary_fan_in_ties_and_max() {
        check_cached_tree::<0>();
        check_cached_tree::<1>();
        check_cached_tree::<2>();
        check_cached_tree::<3>();
        check_cached_tree::<5>();
        check_cached_tree::<8>();
        check_cached_tree::<9>();
        check_cached_tree::<17>();
        check_cached_tree::<32>();
        check_cached_tree::<33>();
        check_cached_tree::<63>();
        check_cached_tree::<64>();
    }

    #[test]
    fn replay_compares_only_the_winners_path() {
        let mut values: [i32; 8] = std::array::from_fn(|i| i as i32);
        let mut comparisons = 0;
        let mut tree = LoserTree::<8, ()>::new([(); 8], |a, b| {
            comparisons += 1;
            values[a.lane].cmp(&values[b.lane])
        });
        assert_eq!(comparisons, 7);
        assert_eq!(tree.winner().map(|entry| entry.lane), Some(0));
        values[0] = 99;
        comparisons = 0;
        tree.replay((), |a, b| {
            comparisons += 1;
            values[a.lane].cmp(&values[b.lane])
        });
        assert_eq!(comparisons, 3);
        assert_eq!(tree.winner().map(|entry| entry.lane), Some(1));
    }
}
