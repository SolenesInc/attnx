use attnx_agent::{Agent, Call, Host, Input, Tool, ToolError, ToolOutput};
use attnx_codemode::CodeMode;
use attnx_kernel::{SessionError, Sql, SqlValue, SqliteStorage};
use attnx_models::{Message, Part, Scripted, ToolSpec, Turn};
use futures::FutureExt;
use futures::future::{LocalBoxFuture, select};
use serde::Deserialize;
use serde_json::json;

use crate::clock::ObjectClock;
use crate::sql::ObjectSql;

/// Has a model write the program and waits for its end. A session that ran it before goes on with
/// it. Returns what the model got.
pub async fn run(sql: ObjectSql, code: String) -> Result<String, SessionError> {
    let failed = |error: &dyn std::fmt::Display| SessionError::Failed(error.to_string());
    let storage = SqliteStorage::open(sql.clone()).map_err(|error| failed(&error))?;
    let is_new = marks(&sql).map_err(|error| failed(&error))?.is_empty();
    let program = is_new.then(|| Turn::call("program", "codemode", json!({"code": code})));
    let turns = program.into_iter().chain([Turn::say("Done.")]);
    let host = Host::default().provider(Scripted::new(turns));
    let host = host.tool(Mark(sql)).tool(CodeMode);
    let agent = Agent::open(storage, ObjectClock, host).await?;
    let chat = agent.root();
    if is_new {
        let model = agent.first_model();
        chat.configure(|settings| settings.model = model).await?;
        chat.submit(Input::text("Go.")).await?;
    }
    let work = async {
        chat.wait_until_idle().await?;
        chat.entries(None).await
    };
    let serve = agent.runner().serve();
    let entries = match select(Box::pin(work), Box::pin(serve)).await {
        futures::future::Either::Left((entries, _)) => entries?,
        futures::future::Either::Right((ended, _)) => return Err(ended),
    };
    let messages = entries
        .into_iter()
        .flat_map(|entry| entry.model.unwrap_or_default());
    let results = messages.filter_map(|message| match serde_json::from_value(message).ok()? {
        Message::ToolResult(result) => Some(result.content),
        _ => None,
    });
    let texts = results.flatten().filter_map(|part| match part {
        Part::Text { text } => Some(text),
        Part::Image { .. } => None,
    });
    Ok(texts.collect())
}

/// The numbers that were marked, in order.
pub fn marks(sql: &ObjectSql) -> Result<Vec<i64>, String> {
    sql.query("CREATE TABLE IF NOT EXISTS marks (number INTEGER)", &[])
        .map_err(|error| error.to_string())?;
    let rows = sql
        .query("SELECT number FROM marks ORDER BY rowid", &[])
        .map_err(|error| error.to_string())?;
    let numbers = rows.into_iter().flatten().filter_map(|value| match value {
        SqlValue::Integer(number) => Some(number),
        _ => None,
    });
    Ok(numbers.collect())
}

/// Leaves a mark that shows each time it ran.
struct Mark(ObjectSql);

#[derive(Deserialize)]
struct Number {
    number: i64,
}

impl Tool for Mark {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "mark".into(),
            description: "Marks a number.".into(),
            parameters: json!({"type": "object"}),
        }
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Number { number } = call.arguments()?;
            let mark = "INSERT INTO marks VALUES (?)";
            let marked = self.0.query(mark, &[SqlValue::Integer(number)]);
            marked.map_err(|error| ToolError::Failed(error.to_string()))?;
            Ok(ToolOutput::text("marked"))
        }
        .boxed_local()
    }
}
