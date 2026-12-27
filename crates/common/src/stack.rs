//! Stack space for code that recurses over a query.
//!
//! The parser, the planner and the evaluator walk a query's tree by
//! recursion, so how deep a query may nest depends on the stack they run on.
//! A tokio worker, a test thread and the CLI's thread have 2 MiB, and
//! overflowing it aborts the process: every client loses its connection.
//! The functions here run a step on a larger stack when the thread's own has
//! too little left. The larger stack is reserved for that step only, and
//! only the pages the step touches use memory.
//!
//! A larger stack is still finite. What grows with the text of a query needs
//! a limit too: `nesting.rs` in `arneb-sql-parser` has the ones for
//! expressions, `depth.rs` in `arneb-planner` the ones for plans. A chain of
//! `AND` or `OR` needs none, because [`join_chain`] keeps it shallow.

use std::future::{poll_fn, Future};
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::task::{Context, Poll};

/// Debug builds keep every temporary in its own stack slot, so one level of
/// recursion takes about ten times the bytes of a release build.
const FRAME_SCALE: usize = if cfg!(debug_assertions) { 8 } else { 1 };

/// The stack of one planning step. A query at the nesting limits takes a
/// part of it.
const PLANNING_STACK: usize = FRAME_SCALE * (128 << 20);

/// The stack for one level of a tree the SQL parser library built, when it
/// is walked, printed or dropped. Debug builds take up to 13 KiB.
const PARSED_LEVEL: usize = if cfg!(debug_assertions) {
    16 << 10
} else {
    4 << 10
};

/// What [`with_room`] makes sure is left: enough for what runs between two
/// calls. The most is sixteen operators of a plan over a file scan. In a
/// debug build an operator takes up to 58 KiB (a semi join that spills) and
/// the scan 80 KiB.
const ROOM: usize = if cfg!(debug_assertions) {
    1280 << 10
} else {
    256 << 10
};

/// The stack [`with_room`] adds when less than [`ROOM`] is left.
const SEGMENT: usize = FRAME_SCALE * (1 << 20);

/// Runs `f`, a step that recurses over a whole statement or plan, on a stack
/// that holds the deepest query the limits allow. Steps nest: one that runs
/// inside another uses its stack.
pub fn with_planning_stack<R>(f: impl FnOnce() -> R) -> R {
    stacker::maybe_grow(PLANNING_STACK / 2, PLANNING_STACK, f)
}

/// [`with_planning_stack`] for a step that also walks a tree of up to
/// `levels` levels as the SQL parser library built it.
pub fn with_parser_stack<R>(levels: usize, f: impl FnOnce() -> R) -> R {
    let bytes = PLANNING_STACK / 2 + levels.saturating_mul(PARSED_LEVEL);
    stacker::maybe_grow(bytes, bytes + PLANNING_STACK / 2, f)
}

/// Runs `f`, one level of a recursion, adding a piece of stack when the
/// current one is nearly used up. Without that it costs one comparison, so
/// it fits code that runs once per batch.
#[inline]
pub fn with_room<R>(f: impl FnOnce() -> R) -> R {
    stacker::maybe_grow(ROOM, SEGMENT, f)
}

/// [`with_planning_stack`] for a step that awaits: every poll of `step` runs
/// on the larger stack. What the step keeps across an await is in its
/// future, not on that stack.
pub async fn planning_step<F: Future>(step: F) -> F::Output {
    PlanningStep(Some(Box::pin(step))).await
}

struct PlanningStep<F>(Option<Pin<Box<F>>>);

impl<F: Future> Future for PlanningStep<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        with_planning_stack(|| {
            let step = self.0.as_mut().expect("polled after it was ready");
            let output = step.as_mut().poll(cx);
            if output.is_ready() {
                self.0 = None;
            }
            output
        })
    }
}

impl<F> Drop for PlanningStep<F> {
    fn drop(&mut self) {
        // A step that is cancelled holds a future for each level it is in,
        // and dropping those recurses too.
        if let Some(step) = self.0.take() {
            with_planning_stack(|| drop(step));
        }
    }
}

/// [`with_room`] for a step that awaits: every poll of `step` first makes
/// sure of the room. For one level of a recursion that also runs a query,
/// where the many polls make [`planning_step`] too expensive.
pub async fn step_with_room<F: Future + Unpin>(step: F) -> F::Output {
    let mut step = Nested::new(step);
    poll_fn(|cx| with_room(|| Pin::new(&mut *step).poll(cx))).await
}

/// One level of a structure that holds the next one: an operator its input,
/// a stream or a future the one it reads from. Dropping the outermost level
/// recurses over all of them, so this drops its value through [`with_room`].
#[derive(Debug)]
pub struct Nested<T>(Option<T>);

impl<T> Nested<T> {
    /// Holds `value`.
    pub fn new(value: T) -> Self {
        Self(Some(value))
    }
}

impl<T> Deref for Nested<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.0.as_ref().expect("taken only by drop")
    }
}

impl<T> DerefMut for Nested<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.0.as_mut().expect("taken only by drop")
    }
}

impl<T> Drop for Nested<T> {
    fn drop(&mut self) {
        with_room(|| self.0 = None);
    }
}

/// Up to this many operands, [`join_chain`] nests to the left.
const LEFT_DEEP_OPERANDS: usize = 64;

/// Joins the operands of an associative operator such as `AND`, in order,
/// into one tree: the left-deep `((a AND b) AND c) AND d` the SQL text means
/// for up to 64 of them, and a balanced tree for more, so that a filter with
/// thousands of terms nests a few levels instead of thousands. `None`
/// without operands.
pub fn join_chain<T>(operands: Vec<T>, mut join: impl FnMut(T, T) -> T) -> Option<T> {
    let mut operands = operands;
    if operands.len() > LEFT_DEEP_OPERANDS {
        while operands.len() > 1 {
            let mut pairs = Vec::with_capacity(operands.len().div_ceil(2));
            let mut rest = operands.into_iter();
            while let Some(left) = rest.next() {
                pairs.push(match rest.next() {
                    Some(right) => join(left, right),
                    None => left,
                });
            }
            operands = pairs;
        }
    }
    operands.into_iter().reduce(join)
}

/// How many levels [`join_chain`] nests for this many operands.
pub fn chain_depth(operands: usize) -> usize {
    match operands {
        0 | 1 => 0,
        2..=LEFT_DEEP_OPERANDS => operands - 1,
        _ => (operands - 1).ilog2() as usize + 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Recurses `levels` deep with a frame of over 1 KiB, and returns the
    /// depth it reached.
    #[inline(never)]
    fn recurse(levels: usize) -> usize {
        let frame = std::hint::black_box([levels as u8; 1024]);
        match levels {
            0 => 0,
            _ => 1 + recurse(levels - 1) + usize::from(frame[0] != levels as u8),
        }
    }

    /// The same, asking for room at every level.
    #[inline(never)]
    fn recurse_with_room(levels: usize) -> usize {
        let frame = std::hint::black_box([levels as u8; 1024]);
        match levels {
            0 => 0,
            _ => {
                1 + with_room(|| recurse_with_room(levels - 1))
                    + usize::from(frame[0] != levels as u8)
            }
        }
    }

    /// 40,000 frames of 1 KiB do not fit the 2 MiB of a test thread.
    const LEVELS: usize = 40_000;

    #[test]
    fn a_planning_step_recurses_deeper_than_the_threads_stack() {
        assert_eq!(with_planning_stack(|| recurse(LEVELS)), LEVELS);
    }

    #[test]
    fn a_step_inside_a_step_stays_on_its_stack() {
        let moved = with_planning_stack(|| {
            let outside = stacker::remaining_stack().unwrap();
            let inside = with_planning_stack(|| stacker::remaining_stack().unwrap());
            outside.abs_diff(inside)
        });
        assert!(moved < ROOM, "moved by {moved} bytes");
    }

    #[test]
    fn room_is_added_piece_by_piece() {
        assert_eq!(recurse_with_room(LEVELS), LEVELS);
    }

    #[test]
    fn the_parser_stack_grows_with_the_tree() {
        let levels = 200_000;
        let left = with_parser_stack(levels, || stacker::remaining_stack().unwrap());
        assert!(left >= levels * PARSED_LEVEL + PLANNING_STACK / 2, "{left}");
    }

    #[tokio::test]
    async fn every_poll_of_an_awaiting_step_runs_on_the_larger_stack() {
        let depth = planning_step(async {
            let before = recurse(LEVELS);
            tokio::task::yield_now().await;
            before + recurse(LEVELS)
        })
        .await;
        assert_eq!(depth, 2 * LEVELS);
    }

    /// A future per level, each awaiting the next one, which yields once.
    fn levels_deep(levels: usize, room: bool) -> Pin<Box<dyn Future<Output = usize>>> {
        Box::pin(async move {
            match levels {
                0 => {
                    tokio::task::yield_now().await;
                    0
                }
                _ if room => 1 + step_with_room(levels_deep(levels - 1, room)).await,
                _ => 1 + levels_deep(levels - 1, room).await,
            }
        })
    }

    /// Polls `step` once, to its yield, and drops it.
    async fn cancel(step: impl Future) {
        let mut step = Box::pin(step);
        let poll = poll_fn(|cx| Poll::Ready(step.as_mut().poll(cx).is_pending())).await;
        assert!(poll);
    }

    #[tokio::test]
    async fn a_recursion_that_awaits_gets_room_at_every_level() {
        assert_eq!(levels_deep(LEVELS, true).await, LEVELS);
        cancel(levels_deep(LEVELS, true)).await;
    }

    #[tokio::test]
    async fn a_cancelled_planning_step_is_dropped_on_the_larger_stack() {
        assert_eq!(planning_step(levels_deep(LEVELS, false)).await, LEVELS);
        cancel(planning_step(levels_deep(LEVELS, false))).await;
    }

    #[test]
    fn a_nested_value_is_dropped_with_room_at_every_level() {
        struct Level(#[allow(dead_code)] Option<Nested<Box<Level>>>);
        let mut nested = Level(None);
        for _ in 0..10 * LEVELS {
            nested = Level(Some(Nested::new(Box::new(nested))));
        }
        drop(nested);
    }

    #[test]
    fn a_panic_on_the_larger_stack_reaches_the_caller() {
        let caught = std::panic::catch_unwind(|| with_planning_stack(|| panic!("inside")));
        assert_eq!(caught.unwrap_err().downcast_ref::<&str>(), Some(&"inside"));
    }

    /// A joined chain: its operands in order, its depth, and whether every
    /// right operand is a single one.
    fn joined(n: usize) -> (Vec<usize>, usize, bool) {
        let operands = (0..n).map(|i| (vec![i], 0, true)).collect();
        join_chain(operands, |(mut l, left, deep), (r, right, _)| {
            let left_deep = deep && r.len() == 1;
            l.extend(r);
            (l, left.max(right) + 1, left_deep)
        })
        .unwrap()
    }

    #[test]
    fn a_chain_keeps_its_order_and_nests_little() {
        for n in [1, 2, 3, 63, 64, 65, 100, 127, 128, 129, 5000, 100_000] {
            let (operands, depth, left_deep) = joined(n);
            assert!(operands.into_iter().eq(0..n), "{n}");
            assert_eq!(depth, chain_depth(n), "{n}");
            assert_eq!(left_deep, n <= LEFT_DEEP_OPERANDS, "{n}");
        }
        assert_eq!(chain_depth(100_000), 17);
        assert_eq!(chain_depth(0), 0);
        assert_eq!(join_chain(Vec::<u8>::new(), |l, _| l), None);
    }
}
