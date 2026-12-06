//! A shard-wide allowance for sealed index builds. Each partition paces its
//! own jobs, but partitions that roll together build together, and their
//! separate allowances add up in every scheduler turn. That stretched each
//! turn, and with it every step of the rolls still running, which wait for
//! a turn between their metadata writes.

use std::cell::Cell;

/// Build polls per scheduler turn, across all partitions of the shard. A
/// poll runs at most two cooperative steps.
const BUILD_POLLS: u32 = 2;

thread_local! {
    /// Polls left in this turn. Unbounded outside a turn, so a journal
    /// driven on its own, such as one draining for shutdown, never waits
    /// for a turn that does not visit it.
    static LEFT: Cell<u32> = const { Cell::new(u32::MAX) };
}

/// One shard scheduler turn on this thread. Until it is dropped, the
/// shard's partitions may poll their sealed index builds a fixed number of
/// times in all.
#[derive(Debug)]
#[must_use = "the allowance ends when the turn is dropped"]
pub struct ShardTurn(());

impl ShardTurn {
    /// Start a turn with a fresh build allowance.
    pub fn start() -> Self {
        LEFT.set(BUILD_POLLS);
        Self(())
    }
}

impl Drop for ShardTurn {
    fn drop(&mut self) {
        LEFT.set(u32::MAX);
    }
}

/// Take one build poll. `false` once this turn spent them.
pub(super) fn take_build_poll() -> bool {
    let left = LEFT.get();
    if left == 0 {
        return false;
    }
    LEFT.set(left - 1);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_turn_bounds_build_polls_until_it_ends() {
        std::thread::spawn(|| {
            assert!(take_build_poll(), "unbounded outside a turn");
            let turn = ShardTurn::start();
            for _ in 0..BUILD_POLLS {
                assert!(take_build_poll());
            }
            assert!(!take_build_poll());
            drop(turn);
            assert!(take_build_poll(), "unbounded again after the turn");
            let _turn = ShardTurn::start();
            assert!(take_build_poll());
        })
        .join()
        .unwrap();
    }
}
