use std::convert::Infallible;
use std::future::{Future, pending};
use std::pin::pin;

use attnx_kernel::{Run, SessionError, Step, Task};
use futures::future::{Either, select};

use crate::documents::Live;

/// How often those who watch see what has changed. pi-durable shows it as often.
const SHOW_EVERY: u64 = 100;
/// How much of what was shown a crash can lose. pi-durable stores it as often.
const STORE_EVERY: u64 = 1000;

/// Works until `work` has its answer. Whenever `changed` returns meanwhile, `put` puts what is new
/// into the live document.
pub(crate) async fn show_while<T: Task, R>(
    run: &Run<T>,
    work: impl Future<Output = R>,
    changed: impl AsyncFn(),
    put: impl Fn(&mut Live),
) -> Result<R, SessionError> {
    match select(pin!(work), pin!(show(run, changed, put))).await {
        Either::Left((answer, _)) => Ok(answer),
        Either::Right((Err(ended), _)) => Err(ended),
    }
}

async fn show<T: Task>(
    run: &Run<T>,
    changed: impl AsyncFn(),
    put: impl Fn(&mut Live),
) -> Result<Infallible, SessionError> {
    let (session, conversation) = (run.session(), run.conversation());
    let mut stored_at = session.now();
    let mut all_stored = true;
    loop {
        let due = async {
            match all_stored {
                true => pending().await,
                false => session.sleep_until(stored_at + STORE_EVERY).await,
            }
        };
        select(pin!(changed()), pin!(due)).await;
        let now = session.now();
        all_stored = now >= stored_at + STORE_EVERY;
        if all_stored {
            stored_at = now;
            run.commit(async |tx| {
                put(tx.doc::<Live>(conversation, Live::default).await?);
                Ok::<_, SessionError>(Step::Stay)
            })
            .await?;
        } else {
            session.show::<Live>(conversation, &put).await?;
        }
        session.sleep_until(now + SHOW_EVERY).await;
    }
}
