use std::cell::RefCell;
use std::collections::VecDeque;
use std::rc::Rc;

use futures::channel::oneshot;

/// Lets one job at a time through, in the order they asked.
#[derive(Clone, Default)]
pub(crate) struct Line(Rc<RefCell<Queue>>);

#[derive(Default)]
struct Queue {
    taken: bool,
    waiting: VecDeque<oneshot::Sender<Turn>>,
}

/// The line is held until this is dropped. A job that is dropped while it waits, or while its turn
/// is on the way to it, passes the turn on.
pub(crate) struct Turn(Line);

impl Line {
    pub async fn turn(&self) -> Turn {
        let waiting = {
            let mut queue = self.0.borrow_mut();
            if !std::mem::replace(&mut queue.taken, true) {
                return Turn(self.clone());
            }
            let (sender, receiver) = oneshot::channel();
            queue.waiting.push_back(sender);
            receiver
        };
        waiting.await.expect("the line keeps every waiting job")
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        let next = {
            let mut queue = self.0.0.borrow_mut();
            // Skipping those who left one by one, instead of calling each, keeps the stack flat.
            while queue
                .waiting
                .pop_front_if(|next| next.is_canceled())
                .is_some()
            {}
            let next = queue.waiting.pop_front();
            queue.taken = next.is_some();
            next
        };
        if let Some(next) = next {
            // A job that leaves with the turn in its hands drops it, which calls the one after.
            drop(next.send(Turn(self.0.clone())));
        }
    }
}
