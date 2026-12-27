// Lines that end in "SHIELD" are new or changed by Reactive Technologies LLC,
// Copyright 2026. What is new in them is under the PolyForm Shield License 1.0.0
// only: see LICENSE at the top of the repository. The other lines stay under the
// licenses that NOTICE and THIRD-PARTY-NOTICES.txt name.

use std::cell::Cell; // SHIELD
use std::future::Future;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

thread_local! {
    static POLLED: Cell<bool> = const { Cell::new(false) }; // SHIELD
} // SHIELD

pub(crate) struct Turnless<F>(pub(crate) F); // SHIELD

impl<F: Future + Unpin> Future for Turnless<F> { // SHIELD
    type Output = F::Output; // SHIELD

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> { // SHIELD
        struct Restore(bool); // SHIELD
        impl Drop for Restore { // SHIELD
            fn drop(&mut self) {
                POLLED.set(self.0); // SHIELD
            } // SHIELD
        } // SHIELD
        let _restore = cfg!(debug_assertions).then(|| Restore(POLLED.replace(true))); // SHIELD
        Pin::new(&mut self.0).poll(context) // SHIELD
    } // SHIELD
} // SHIELD

pub(super) fn assert_none_is_polled() { // SHIELD
    debug_assert!(
        !POLLED.get(), // SHIELD
        "an operation of an event waits for a turn: give it a task (asyncrt::enqueue_on_own_task)" // SHIELD
    ); // SHIELD
} // SHIELD
