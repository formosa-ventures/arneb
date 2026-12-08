//! Fixed-size loser tree for merging sorted inputs.

use std::cmp::Ordering;

/// One loser per internal node, with leaves numbered K..2K.
#[derive(Debug)]
pub(crate) struct LoserTree<const K: usize> {
    losers: [usize; K],
    winner: Option<usize>,
}

impl<const K: usize> LoserTree<K> {
    /// Build in O(K), including non-power-of-two fan-in.
    pub(crate) fn new(mut compare: impl FnMut(usize, usize) -> Ordering) -> Self {
        let mut tree = Self {
            losers: [0; K],
            winner: None,
        };
        if K != 0 {
            tree.winner = Some(tree.build(1, &mut compare));
        }
        tree
    }

    fn build(&mut self, node: usize, compare: &mut impl FnMut(usize, usize) -> Ordering) -> usize {
        if node >= K {
            return node - K;
        }
        let left = self.build(node * 2, compare);
        let right = self.build(node * 2 + 1, compare);
        if compare(left, right) == Ordering::Greater {
            self.losers[node] = left;
            right
        } else {
            self.losers[node] = right;
            left
        }
    }

    pub(crate) fn winner(&self) -> Option<usize> {
        self.winner
    }

    /// Replay only the changed winner's path in O(log K).
    pub(crate) fn replay(&mut self, mut compare: impl FnMut(usize, usize) -> Ordering) {
        let Some(mut winner) = self.winner else {
            return;
        };
        let mut parent = (winner + K) / 2;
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
        let mut tree = LoserTree::<K>::new(|a, b| cmp(a, b, &offsets));
        let mut actual = Vec::new();
        while let Some(winner) = tree.winner() {
            let Some(value) = inputs[winner].get(offsets[winner]) else {
                break;
            };
            actual.push(*value);
            offsets[winner] += 1;
            tree.replay(|a, b| cmp(a, b, &offsets));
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

    #[test]
    fn replay_compares_only_the_winners_path() {
        let mut values: [i32; 8] = std::array::from_fn(|i| i as i32);
        let mut comparisons = 0;
        let mut tree = LoserTree::<8>::new(|a, b| {
            comparisons += 1;
            values[a].cmp(&values[b])
        });
        assert_eq!(comparisons, 7);
        assert_eq!(tree.winner(), Some(0));
        values[0] = 99;
        comparisons = 0;
        tree.replay(|a, b| {
            comparisons += 1;
            values[a].cmp(&values[b])
        });
        assert_eq!(comparisons, 3);
        assert_eq!(tree.winner(), Some(1));
    }
}
