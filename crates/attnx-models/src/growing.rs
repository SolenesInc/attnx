use std::cell::{Cell, Ref, RefCell};
use std::future::poll_fn;
use std::task::{Poll, Waker};

/// A value that one side builds piece by piece while the other looks at it.
#[derive(Default)]
pub struct Growing<T> {
    value: RefCell<T>,
    changed: Cell<bool>,
    waker: RefCell<Option<Waker>>,
}

impl<T> Growing<T> {
    pub fn new(value: T) -> Self {
        Growing {
            value: RefCell::new(value),
            changed: Cell::new(false),
            waker: RefCell::default(),
        }
    }

    pub fn change<R>(&self, change: impl FnOnce(&mut T) -> R) -> R {
        let result = change(&mut self.value.borrow_mut());
        self.changed.set(true);
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
        result
    }

    /// Waits until the value has changed since this last returned. One can wait at a time.
    pub async fn changed(&self) {
        poll_fn(|context| {
            if self.changed.replace(false) {
                return Poll::Ready(());
            }
            self.waker.replace(Some(context.waker().clone()));
            Poll::Pending
        })
        .await
    }

    pub fn now(&self) -> Ref<'_, T> {
        self.value.borrow()
    }

    pub fn into_inner(self) -> T {
        self.value.into_inner()
    }
}
