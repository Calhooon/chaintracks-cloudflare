//! The timer a time limit ends on: the platform's `setTimeout`, set at the
//! first poll and cleared on drop, so a limit that is not reached leaves
//! nothing behind and writes nothing to the log.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use wasm_bindgen::prelude::*;

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_name = setTimeout)]
    fn set_timeout(call: &js_sys::Function, ms: i32) -> JsValue;

    #[wasm_bindgen(js_name = clearTimeout)]
    fn clear_timeout(handle: &JsValue);
}

/// Ready `ms` milliseconds after its first poll.
pub(crate) struct Timeout {
    ms: u64,
    shared: Rc<Shared>,
    set: Option<Set>,
}

/// What the platform's call and the future both hold.
#[derive(Default)]
struct Shared {
    ended: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

/// A timeout the platform holds: its handle, and the closure it calls, owned
/// here so that it is freed with the timer.
struct Set {
    handle: JsValue,
    _call: Closure<dyn FnMut()>,
}

impl Timeout {
    pub(crate) fn after_ms(ms: u64) -> Self {
        Self {
            ms,
            shared: Rc::default(),
            set: None,
        }
    }
}

impl Future for Timeout {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.shared.ended.get() {
            return Poll::Ready(());
        }
        // The task polling now is the one to wake.
        self.shared.waker.replace(Some(cx.waker().clone()));
        if self.set.is_none() {
            let shared = self.shared.clone();
            let call = Closure::<dyn FnMut()>::own_assert_unwind_safe(move || {
                shared.ended.set(true);
                let waker = shared.waker.take();
                if let Some(waker) = waker {
                    waker.wake();
                }
            });
            let ms = i32::try_from(self.ms).unwrap_or(i32::MAX);
            let handle = set_timeout(call.as_ref().unchecked_ref(), ms);
            self.set = Some(Set {
                handle,
                _call: call,
            });
        }
        Poll::Pending
    }
}

impl Drop for Timeout {
    /// Clears a timeout that has not ended, before its closure is freed: the
    /// platform never calls a freed closure.
    fn drop(&mut self) {
        if let Some(set) = &self.set {
            if !self.shared.ended.get() {
                clear_timeout(&set.handle);
            }
        }
    }
}
