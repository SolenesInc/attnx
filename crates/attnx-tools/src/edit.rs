use std::rc::Rc;

use attnx_agent::{Call, Tool, ToolError, ToolOutput};
use attnx_models::ToolSpec;
use futures::future::LocalBoxFuture;
use futures::{FutureExt, TryStreamExt};
use serde::Deserialize;
use serde_json::json;
use similar::TextDiff;

use crate::shared::{SharedFiles, failed};
use crate::splice::{Replacement, replace};

pub(crate) struct Edit(pub Rc<SharedFiles>);

#[derive(Deserialize)]
struct Arguments {
    path: String,
    edits: Vec<Replacement>,
}

impl Tool for Edit {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "edit".into(),
            description: "Replace parts of a file. Each old_text must occur exactly once in the \
                          file as it is now, and no two of them may overlap. Keep each old_text \
                          as short as it can be to occur only once. Put all changes of a file \
                          into one call."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Path of the file, relative or absolute",
                    },
                    "edits": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "old_text": {
                                    "type": "string",
                                    "description": "The text to replace, exactly as in the file",
                                },
                                "new_text": {
                                    "type": "string",
                                    "description": "What takes its place",
                                },
                            },
                            "required": ["old_text", "new_text"],
                            "additionalProperties": false,
                        },
                    },
                },
                "required": ["path", "edits"],
                "additionalProperties": false,
            }),
        }
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Arguments { path, edits } = call.arguments()?;
            let (resolved, _) = self.0.open(call, &path).await?;
            let lock = self.0.lock(&resolved);
            let _alone = lock.lock().await;
            let unreadable = |error| failed("read", &path, error);
            let content = self.0.files.read(&resolved).await.map_err(unreadable)?;
            let content = content.try_concat().await.map_err(unreadable)?;
            let before = String::from_utf8(content).map_err(|_| {
                ToolError::Failed(format!("Could not edit {path}: it is not a UTF-8 text."))
            })?;
            let after = replace(&before, &edits)
                .map_err(|why| ToolError::Failed(format!("Did not change {path}: {why}")))?;
            let written = self.0.files.write(&resolved, after.as_bytes()).await;
            written.map_err(|error| failed("write", &path, error))?;
            let diff = TextDiff::from_lines(&before, &after);
            let patch = diff.unified_diff().header(&path, &path).to_string();
            Ok(ToolOutput {
                details: Some(json!({"patch": patch})),
                ..ToolOutput::text(format!("Edited {path}."))
            })
        }
        .boxed_local()
    }
}
