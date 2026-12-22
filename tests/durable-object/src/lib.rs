use attnx_kernel::{
    ConversationId, EntryId, EntryQuery, ROOT_CONVERSATION, Records, ScanOrder, SqliteStorage,
    Storage, Write,
};
use attnx_storage_tests::{CASES, check_sql};
use serde_json::{Value, json};
use worker::{
    DurableObject, Env, Error, Request, Response, Result, State, durable_object, event,
    wasm_bindgen,
};

mod sql;

/// Batches in one commit call of `/grow`.
const GROUP: usize = 8;

#[durable_object]
pub struct Session {
    storage: SqliteStorage<sql::ObjectSql>,
    sql: sql::ObjectSql,
}

impl DurableObject for Session {
    fn new(state: State, _env: Env) -> Self {
        console_error_panic_hook::set_once();
        let sql = sql::ObjectSql::of(state);
        let storage = SqliteStorage::open(sql.clone()).expect("the storage opens");
        Session { storage, sql }
    }

    async fn fetch(&self, request: Request) -> Result<Response> {
        match request.path().as_str() {
            "/run" => {
                let name = object_name(&request)?;
                let case = CASES.iter().find(|case| case.name == name);
                case.ok_or("no such case")?.run(&self.storage).await;
                Response::ok("passed")
            }
            "/sql" => {
                check_sql(&self.sql);
                Response::ok("passed")
            }
            "/grow" => Response::from_json(&self.grow().await.map_err(failed)?),
            "/entries" => Response::from_json(&self.entries().await.map_err(failed)?),
            _ => Response::error("no such path", 404),
        }
    }
}

impl Session {
    /// Stores one entry in each batch of a group and answers with the entries it stored.
    async fn grow(&self) -> Result<Vec<EntryId>, String> {
        let text = |error: attnx_kernel::StorageError| error.to_string();
        if self
            .storage
            .conversation(ROOT_CONVERSATION)
            .await
            .map_err(text)?
            .is_none()
        {
            let root = serde_json::from_value(json!({"id": ROOT_CONVERSATION}));
            let root = root.map_err(|error| error.to_string())?;
            let stored = self
                .storage
                .commit(&[vec![Write::Conversation(root)]])
                .await;
            stored.map_err(|error| error.to_string())?;
        }
        let mut ids = Vec::new();
        let mut batches = Vec::new();
        for _ in 0..GROUP {
            let id = EntryId::from(self.storage.mint_id().await.map_err(text)?);
            ids.push(id);
            batches.push(vec![entry(id, ROOT_CONVERSATION)?]);
        }
        let stored = self
            .storage
            .commit(&batches)
            .await
            .map_err(|error| error.to_string())?;
        match stored.refused {
            Some(refusal) => Err(refusal.to_string()),
            None => Ok(ids),
        }
    }

    async fn entries(&self) -> Result<Vec<EntryId>, String> {
        let query = EntryQuery {
            conversation: ROOT_CONVERSATION,
            oldest: None,
            newest: None,
            order: Some(ScanOrder::Ascending),
        };
        let page = self.storage.scan_entries(query, usize::MAX, None).await;
        let entries = page.map_err(|error| error.to_string())?.items;
        Ok(entries.into_iter().map(|entry| entry.id).collect())
    }
}

fn entry(id: EntryId, conversation: ConversationId) -> Result<Write, String> {
    let record: Value = json!({"id": id, "conversationId": conversation, "kind": "message"});
    serde_json::from_value(record)
        .map(Write::Entry)
        .map_err(|error| error.to_string())
}

fn failed(error: String) -> Error {
    Error::RustError(error)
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
