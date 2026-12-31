use std::time::{Duration, SystemTime, UNIX_EPOCH};

use attnx_kernel::Clock;
use futures::FutureExt;
use futures::future::LocalBoxFuture;

pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> u64 {
        let since = SystemTime::now().duration_since(UNIX_EPOCH);
        since.map_or(0, |since| since.as_millis() as u64)
    }

    fn sleep_until(&self, time: u64) -> LocalBoxFuture<'static, ()> {
        async move {
            let mut slept = false;
            // A timer can end a little before the system's clock is there.
            while let left @ 1.. = time.saturating_sub(SystemClock.now()) {
                slept = true;
                tokio::time::sleep(Duration::from_millis(left)).await;
            }
            if !slept {
                tokio::task::yield_now().await;
            }
        }
        .boxed_local()
    }
}
