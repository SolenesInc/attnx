//! Code mode: the model writes a program that calls the tools, instead of one call at a time.

mod machine;

use std::collections::BTreeMap;

use attnx_agent::{
    Call, Calls, MAX_BYTES, MAX_LINES, MAX_STORE_BYTES, MAX_STORE_VALUE_BYTES, NestedCall,
    PROGRAM_MAX_BYTES, ProgramLaunch, Tool, ToolError, ToolOutput,
};
use attnx_models::{Part, ToolCall, ToolSpec};
use attnx_telemetry::ToolCallEnd;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde::Deserialize;
use serde_json::{Value, json};

pub use crate::machine::active_vms;
#[cfg(not(target_arch = "wasm32"))]
#[doc(hidden)]
pub use crate::machine::wait_for_stretches;
use crate::machine::{Stretch, Worker};

/// How many calls and notes the model hears of at the end.
const TOLD: usize = 20;
/// How many bytes of a call the model sees there.
const CALL: usize = 100;
/// How many bytes of a note, or of why a call failed. The longest that attnx writes itself has 150.
const NOTE: usize = 500;

/// Runs a program that calls the other tools of the agent. After a crash it goes on where it was.
pub struct CodeMode;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    code: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProgramArguments {
    code: String,
    #[serde(default)]
    background: bool,
    #[serde(default)]
    description: Option<String>,
}

impl Tool for CodeMode {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "codemode".into(),
            description: format!(
                "Run a program that calls your other tools. Use it for work that takes many calls, \
                 or when you need only a part of what the calls return. The code is the body of an \
                 async function, in JavaScript or in TypeScript with types that can be erased. \
                 Call a tool as `await tools.read({{path: \"a.txt\"}})`, with the arguments that it \
                 has as your tool (tool lookup tolerates unambiguous case and separator \
                 differences). Return shapes: `tools.bash` returns \
                 `{{output, exitCode, truncated, fullOutputPath?, note?}}` (up to {} KiB head+tail; \
                 non-zero exit codes return in `exitCode` instead of throwing; `background: true` \
                 returns a status string; timeouts and start failures throw); MCP tools return \
                 parsed JSON when the server returns JSON or structuredContent, otherwise text (up \
                 to {} KiB), and throw on MCP errors; `tools.read` returns text (up to {} KiB); \
                 other tools return text without images and throw on error. Make calls at the same \
                 time with `Promise.all` or `Promise.allSettled`. Keep JSON values across programs \
                 in this conversation with `store(key, value)` (pass `undefined` to delete; up to \
                 {} KiB per value, {} KiB total; saved together only when the program succeeds and \
                 no written key changed while it ran) and read them with `load(key)` (returns \
                 `undefined` if absent; kept values survive compaction). You get what the program \
                 returns (compact JSON for non-strings), and what it writes with console.log: at \
                 most the last {MAX_LINES} lines or {} KB. The program has no modules, network, \
                 files or timers of its own.",
                PROGRAM_MAX_BYTES / 1024,
                PROGRAM_MAX_BYTES / 1024,
                PROGRAM_MAX_BYTES / 1024,
                MAX_STORE_VALUE_BYTES / 1024,
                MAX_STORE_BYTES / 1024,
                MAX_BYTES / 1024
            ),
            parameters: json!({
                "type": "object",
                "properties": {"code": {"type": "string"}},
                "required": ["code"],
                "additionalProperties": false,
            }),
        }
    }

    fn program_spec(&self) -> Option<ToolSpec> {
        let mut spec = self.spec();
        spec.description.push_str(
            " Pass `background: true` to start the program in the background and return its ID \
             immediately, with an optional short `description` as its label. One message arrives \
             when it finishes, so keep working or end your turn. The user can also move a running \
             program to the background, which returns its ID here and sends one message when it \
             finishes.",
        );
        spec.parameters = json!({
            "type": "object",
            "properties": {
                "code": {
                    "type": "string",
                    "description": "JavaScript or TypeScript body of an async function."
                },
                "background": {
                    "type": "boolean",
                    "description": "Start this program in the background and return its ID immediately."
                },
                "description": {
                    "type": "string",
                    "description": "Short label shown while the program runs and in its completion notice."
                }
            },
            "required": ["code"],
            "additionalProperties": false,
        });
        Some(spec)
    }

    fn program_launch(&self, call: &ToolCall) -> Result<Option<ProgramLaunch>, ToolError> {
        let args: ProgramArguments = serde_json::from_value(Value::Object(call.arguments.clone()))
            .map_err(|error| ToolError::Arguments(error.to_string()))?;
        Ok(Some(ProgramLaunch {
            background: args.background,
            description: args.description,
        }))
    }

    /// The program does nothing but compute and make calls, and those never run twice.
    fn can_repeat(&self) -> bool {
        true
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let code = if call.is_program() {
                call.arguments::<ProgramArguments>()?.code
            } else {
                call.arguments::<Arguments>()?.code
            };
            let tools: Vec<String> = call.tools().map(|tool| tool.name.clone()).collect();
            let mut calls = call.calls().await?;
            // Two programs that begin at the same time get different numbers.
            let seed = (calls.began_at() << 20) ^ call.number();
            let mut notes = Vec::new();
            let (end, store_updates) = match Worker::start(
                code,
                tools,
                calls.start_values().clone(),
                calls.began_at(),
                seed,
            )
            .await
            {
                Ok((mut worker, first)) => {
                    follow(&mut worker, first, call, &mut calls, &mut notes).await
                }
                Err(why) => (Err(why), BTreeMap::new()),
            };
            calls.stop().await?;
            result(end, store_updates, call, &calls, notes).await
        }
        .boxed_local()
    }
}

/// Runs the program to its end, and collects what the tools say about their output.
async fn follow(
    worker: &mut Worker,
    mut stretch: Stretch,
    call: &Call<'_>,
    calls: &mut Calls<'_>,
    notes: &mut Vec<String>,
) -> (
    Result<Option<String>, String>,
    BTreeMap<String, Option<Value>>,
) {
    loop {
        for line in stretch.lines {
            call.put_out(&(line + "\n"));
        }
        for (tool, arguments) in stretch.calls {
            calls.make(tool, arguments);
        }
        if let Some(end) = stretch.end {
            return (end, stretch.store_updates);
        }
        let heard = match calls.hear().await {
            Ok(Some(heard)) => heard,
            Ok(None) => {
                return (
                    Err("It waited for something that no call brings.".into()),
                    BTreeMap::new(),
                );
            }
            Err(ToolError::Failed(why) | ToolError::Arguments(why)) => {
                return (Err(why), BTreeMap::new());
            }
        };
        let output = heard.found.output;
        let result = if calls.structured()
            && let Some(value) = output.program_value
        {
            Ok(value)
        } else if output.is_error {
            Err(text(output.into_parts()))
        } else {
            let what = line(&heard.call);
            let said = output.notes.iter();
            notes.extend(said.map(|note| format!("{what}: {}", start_of(note, NOTE))));
            Ok(Value::String(text(output.content)))
        };
        stretch = match worker.hear(heard.number, heard.at, result).await {
            Ok(stretch) => stretch,
            Err(why) => return (Err(why), BTreeMap::new()),
        };
    }
}

/// What the model gets.
async fn result(
    end: Result<Option<String>, String>,
    store_updates: BTreeMap<String, Option<Value>>,
    call: &Call<'_>,
    calls: &Calls<'_>,
    said: Vec<String>,
) -> Result<ToolOutput, ToolError> {
    let is_error = end.is_err();
    let mut notes = Vec::new();
    let (title, count, told) = match end {
        Ok(returned) => {
            call.put_out(&returned.unwrap_or_default());
            let mut unheard = calls.unheard().await?;
            unheard.retain(|call| end_of(call).is_some());
            let first = unheard.len().saturating_sub(TOLD);
            let title = "It did not wait for these calls:";
            (title, unheard.len(), unheard.split_off(first))
        }
        Err(why) => {
            notes.push(format!("The program failed: {}", both_ends(&why)));
            let title = "It had made these calls, and nothing undoes them:";
            (title, calls.begun(), calls.last(TOLD).await?)
        }
    };
    let output = call.output();
    notes.extend(output.missing());
    let first = said.len().saturating_sub(TOLD);
    let about = "About the output of its calls:";
    notes.extend(list(about, said.len(), &said[first..]));
    let told: Vec<String> = told
        .iter()
        .map(|call| {
            let end = end_of(call).unwrap_or("done");
            format!("{}: {}", line(&call.call), start_of(end, NOTE))
        })
        .collect();
    notes.extend(list(title, count, &told));
    let store_expected = (!store_updates.is_empty()).then(|| {
        store_updates
            .keys()
            .map(|k| (k.clone(), calls.start_values().get(k).cloned()))
            .collect()
    });
    let text = Some(output.text()).filter(|text| !text.is_empty());
    Ok(ToolOutput {
        content: text.map(Part::text).into_iter().collect(),
        notes,
        is_error,
        store_updates,
        store_expected,
        ..ToolOutput::default()
    })
}

/// Why a call did not do what it should. None when it did.
fn end_of(call: &NestedCall) -> Option<&str> {
    let Some(found) = &call.found else {
        return Some("it never began");
    };
    if found.end == ToolCallEnd::Done {
        return None;
    }
    let why = found.output.notes.last().and_then(|why| why.lines().next());
    Some(why.unwrap_or("failed"))
}

/// A call as one short line.
fn line(call: &ToolCall) -> String {
    let arguments = Value::Object(call.arguments.clone()).to_string();
    format!("{} {}", call.name, start_of(&arguments, CALL))
}

fn start_of(text: &str, most: usize) -> String {
    let end = text.floor_char_boundary(most);
    let more = if end < text.len() { "…" } else { "" };
    format!("{}{more}", &text[..end])
}

/// The last lines of so many, under a title. None when there are no lines.
fn list(title: &str, count: usize, last: &[String]) -> Option<String> {
    let mut list = title.to_owned();
    if count > last.len() {
        list += &format!("\n- {} others before these", count - last.len());
    }
    for line in last {
        list += &format!("\n- {line}");
    }
    (!last.is_empty()).then_some(list)
}

/// As much of a text as a tool result holds: its start, which says what it is about, and its end.
fn both_ends(text: &str) -> String {
    if text.len() <= MAX_BYTES {
        return text.into();
    }
    let start = text.floor_char_boundary(MAX_BYTES / 2);
    let end = text.ceil_char_boundary(text.len() - MAX_BYTES / 2);
    format!("{}…\n…{}", &text[..start], &text[end..])
}

fn text(parts: Vec<Part>) -> String {
    let texts = parts.into_iter().filter_map(|part| match part {
        Part::Text { text } => Some(text),
        Part::Image { .. } => None,
    });
    texts.collect::<Vec<_>>().join("\n")
}
