use std::marker::PhantomData;
use std::rc::Rc;

use crate::document::{self, Document, Place};
use crate::records::DocumentAddress;
use crate::session::{Life, Session, SessionError};
use crate::work::Watcher;

/// A document as it changes, until this is dropped.
pub struct Watch<T: Document> {
    session: Session,
    place: Place,
    address: DocumentAddress,
    /// The last answer.
    shown: Option<Option<Rc<Life>>>,
    watcher: Rc<Watcher>,
    of: PhantomData<T>,
}

impl<T: Document> Watch<T> {
    pub(crate) fn new(session: Session, place: Place) -> Self {
        Watch {
            session,
            address: place.address(T::KIND),
            place,
            shown: None,
            watcher: Rc::default(),
            of: PhantomData,
        }
    }

    /// The document, or none while there is none. The first call answers at once. Each later one
    /// waits until the document differs from the last answer, so changes between two calls show as
    /// one. The error of a session that has ended comes after the last change.
    ///
    /// Dropping a call before it answers loses nothing. Poll it until it answers or drop it, because
    /// one that is kept and not polled can hold up every commit.
    pub async fn next(&mut self) -> Result<Option<T>, SessionError> {
        let session = &*self.session.0;
        let differs = session.differs(&self.address, self.shown.as_ref(), &self.watcher);
        let (life, commit) = differs.await?;
        session.stored(commit).await?;
        self.shown = Some(life.clone());
        life.map(|life| {
            document::read(
                life.document.lifetime,
                &self.place,
                life.version,
                &life.value,
            )
        })
        .transpose()
    }
}
