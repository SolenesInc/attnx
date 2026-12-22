use std::rc::Rc;

use attnx_agent::{Call, Tool, ToolError, ToolOutput};
use attnx_models::ToolSpec;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde::Deserialize;
use serde_json::json;

use crate::shared::{SharedFiles, failed};

pub(crate) struct Write(pub Rc<SharedFiles>);

#[derive(Deserialize)]
struct Arguments {
    path: String,
    content: String,
}

impl Tool for Write {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "write".into(),
            description: "Write a file. It replaces the file that is there, or creates a new one \
                          with the folders that it needs."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": {
                        "type": "string",
                        "description": "Path of the file, relative or absolute",
                    },
                    "content": {
                        "type": "string",
                        "description": "The whole content of the file",
                    },
                },
                "required": ["path", "content"],
                "additionalProperties": false,
            }),
        }
    }

    fn run<'a>(&'a self, call: &'a Call<'a>) -> LocalBoxFuture<'a, Result<ToolOutput, ToolError>> {
        async move {
            let Arguments { path, content } = call.arguments()?;
            let resolved = self.0.resolve(call, &path).await?;
            let lock = self.0.lock(&resolved);
            let _alone = lock.lock().await;
            let written = self.0.files.write(&resolved, content.as_bytes()).await;
            written.map_err(|error| failed("write", &path, error))?;
            Ok(ToolOutput::text(format!("Wrote {path}.")))
        }
        .boxed_local()
    }
}
