use std::time::Duration;

use attnx_kernel::Clock;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use worker::{Date, Delay};

pub struct ObjectClock;

impl Clock for ObjectClock {
    fn now(&self) -> u64 {
        Date::now().as_millis()
    }

    fn sleep_until(&self, time: u64) -> LocalBoxFuture<'static, ()> {
        let left = time.saturating_sub(self.now());
        Delay::from(Duration::from_millis(left)).boxed_local()
    }
}
