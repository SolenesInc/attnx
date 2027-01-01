use serde::Serialize;
use tireless::SessionError;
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
}

impl DurableObject for SessionObject {
    fn new(state: State, _env: Env) -> Self {
        console_error_panic_hook::set_once();
        SessionObject {
            sql: sql::ObjectSql::of(state),
        }
    }

    async fn fetch(&self, mut request: Request) -> Result<Response> {
        match request.path().as_str() {
            "/program" => answer(program::run(self.sql.clone(), request.text().await?).await),
            "/marks" => Response::from_json(&program::marks(&self.sql)?),
            _ => Response::error("no such path", 404),
        }
    }
}

fn answer(result: std::result::Result<impl Serialize, SessionError>) -> Result<Response> {
    Response::from_json(&result.map_err(|error| Error::RustError(error.to_string()))?)
}

fn object_name(request: &Request) -> Result<String> {
    let url = request.url()?;
    let mut query = url.query_pairs();
    let name = query.find(|(key, _)| key == "object");
    Ok(name.ok_or("the request names no object")?.1.into_owned())
}

#[event(fetch)]
async fn fetch(request: Request, env: Env, _context: worker::Context) -> Result<Response> {
    let name = object_name(&request)?;
    let sessions = env.durable_object("SESSIONS")?;
    let object = sessions.id_from_name(&name)?;
    object.get_stub()?.fetch_with_request(request).await
}
