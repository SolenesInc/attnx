use attnx_kernel::{
    EntryId, EntryQuery, NewEntry, ROOT_CONVERSATION, Run, Runner, ScanOrder, Session,
    SessionError, Signal, SqliteStorage, Step, Task, TaskError, TaskId, TaskOutcome, TaskOwner,
    TaskQuery, Tasks,
};
use attnx_storage_tests::{CASES, check_sql};
use futures::lock::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use worker::{
    DurableObject, Env, Error, Request, Response, Result, State, durable_object, event,
    wasm_bindgen,
};

mod clock;
mod program;
mod sql;

#[durable_object]
pub struct SessionObject {
    sql: sql::ObjectSql,
    session: Mutex<Option<Session>>,
}

impl DurableObject for SessionObject {
    fn new(state: State, _env: Env) -> Self {
        console_error_panic_hook::set_once();
        SessionObject {
            sql: sql::ObjectSql::of(state),
            session: Mutex::default(),
        }
    }

    async fn fetch(&self, mut request: Request) -> Result<Response> {
        match request.path().as_str() {
            "/case" => {
                let name = object_name(&request)?;
                let case = CASES.iter().find(|case| case.name == name);
                let storage = SqliteStorage::open(self.sql.clone()).map_err(failed)?;
                case.ok_or("no such case")?.run(&storage).await;
                Response::ok("passed")
            }
            "/sql" => {
                check_sql(&self.sql);
                Response::ok("passed")
            }
            "/say" => answer(self.say().await),
            "/said" => answer(self.said().await),
            "/walk" => answer(self.walk().await),
            "/stop" => answer(self.stop().await),
            "/program" => answer(program::run(self.sql.clone(), request.text().await?).await),
            "/marks" => Response::from_json(&program::marks(&self.sql)?),
            _ => Response::error("no such path", 404),
        }
    }
}

impl SessionObject {
    async fn session(&self) -> std::result::Result<Session, SessionError> {
        let mut open = self.session.lock().await;
        if let Some(session) = &*open {
            return Ok(session.clone());
        }
        let storage = SqliteStorage::open(self.sql.clone());
        let storage = storage.map_err(|error| SessionError::Failed(error.to_string()))?;
        let session = Session::open(storage, clock::ObjectClock).await?;
        Ok(open.insert(session).clone())
    }

    /// Stores an entry, and answers once it is stored.
    async fn say(&self) -> std::result::Result<EntryId, SessionError> {
        let session = self.session().await?;
        let said = async |tx: &mut attnx_kernel::Tx<'_>| {
            tx.append_entry(ROOT_CONVERSATION, entry("said", Value::Null))
                .await
        };
        session.commit(said).await
    }

    /// Every entry in order, as its ID and what it holds.
    async fn said(&self) -> std::result::Result<Vec<(EntryId, Value)>, SessionError> {
        let query = EntryQuery {
            conversation: ROOT_CONVERSATION,
            oldest: None,
            newest: None,
            order: Some(ScanOrder::Ascending),
        };
        let session = self.session().await?;
        let page = session
            .read(|records| records.scan_entries(query, usize::MAX, None))
            .await?;
        let entries = page.items.into_iter();
        Ok(entries
            .map(|entry| (entry.id, entry.data.unwrap_or_default()))
            .collect())
    }

    /// Runs the walk of this session, which it starts when there is none, and answers how it ended.
    async fn walk(&self) -> std::result::Result<TaskOutcome, SessionError> {
        let session = self.session().await?;
        let runner = Runner::new(session.clone(), Tasks::default().with(Walk));
        let walk = match self.current_walk(&session).await? {
            Some(walk) => walk,
            None => {
                let owner = TaskOwner::Conversation(ROOT_CONVERSATION);
                let create =
                    async |tx: &mut attnx_kernel::Tx<'_>| tx.create_task::<Walk>(owner, ()).await;
                session.commit(create).await?
            }
        };
        runner.drive().await?;
        session.wait_for_task(walk).await
    }

    async fn stop(&self) -> std::result::Result<(), SessionError> {
        let session = self.session().await?;
        let walk = self.current_walk(&session).await?;
        let walk = walk.ok_or_else(|| SessionError::Rejected("nothing walks".into()))?;
        let stop = async |tx: &mut attnx_kernel::Tx<'_>| tx.signal(walk, "stop", &Stop).await;
        session.commit(stop).await?;
        Ok(())
    }

    async fn current_walk(
        &self,
        session: &Session,
    ) -> std::result::Result<Option<TaskId>, SessionError> {
        let tasks = session.read(|records| records.scan_tasks(TaskQuery::default(), 1, None));
        Ok(tasks.await?.items.first().map(|task| task.id))
    }
}

/// Stores one numbered entry in each phase until it is told to stop.
struct Walk;

impl Task for Walk {
    const KIND: &'static str = "walk";
    const VERSION: u32 = 1;
    type Input = ();
    type Checkpoint = u32;
    type Output = u32;

    fn start(_: &()) -> u32 {
        0
    }

    async fn run(&self, run: &Run<Self>, step: u32) -> std::result::Result<(), TaskError> {
        let stops = run.signal::<Stop>("stop").await?.is_some();
        run.commit(async |tx| {
            if stops {
                return Ok(Step::Done(step));
            }
            tx.append_entry(ROOT_CONVERSATION, entry("step", json!(step)))
                .await?;
            Ok::<_, SessionError>(Step::Go(step + 1))
        })
        .await?;
        Ok(())
    }

    async fn abort(&self, _: &Run<Self>, _: u32) -> std::result::Result<(), TaskError> {
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Stop;

impl Signal for Stop {
    const NAME: &'static str = "stop";
    const VERSION: u32 = 1;
}

fn entry(kind: &str, data: Value) -> NewEntry {
    NewEntry {
        kind: kind.into(),
        data: Some(data),
        ..NewEntry::default()
    }
}

fn answer(result: std::result::Result<impl Serialize, SessionError>) -> Result<Response> {
    Response::from_json(&result.map_err(failed)?)
}

fn failed(error: impl std::fmt::Display) -> Error {
    Error::RustError(error.to_string())
}

fn object_name(request: &Request) -> Result<String> {
    let url = request.url()?;
    let mut query = url.query_pairs();
    let name = query.find(|(key, _)| key == "object");
    Ok(name.ok_or("the request names no object")?.1.into_owned())
}

#[event(fetch)]
async fn fetch(request: Request, env: Env, _context: worker::Context) -> Result<Response> {
    if request.path() == "/cases" {
        let names: Vec<&str> = CASES.iter().map(|case| case.name).collect();
        return Response::from_json(&names);
    }
    let name = object_name(&request)?;
    let sessions = env.durable_object("SESSIONS")?;
    let object = sessions.id_from_name(&name)?;
    object.get_stub()?.fetch_with_request(request).await
}
