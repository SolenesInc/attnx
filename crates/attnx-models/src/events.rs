use futures::StreamExt;
use futures::stream::LocalBoxStream;

/// Reads the data of server-sent events. The other fields of an event are skipped.
pub(crate) struct Events {
    body: LocalBoxStream<'static, Result<Vec<u8>, String>>,
    /// What came in after the last whole line.
    rest: Vec<u8>,
    data: Vec<String>,
}

impl Events {
    pub fn new(body: LocalBoxStream<'static, Result<Vec<u8>, String>>) -> Self {
        Events {
            body,
            rest: Vec::new(),
            data: Vec::new(),
        }
    }

    /// The data of the next event, or none once the stream has ended.
    pub async fn next(&mut self) -> Result<Option<String>, String> {
        let mut searched = 0;
        loop {
            let end = self.rest[searched..].iter().position(|&byte| byte == b'\n');
            let Some(end) = end else {
                searched = self.rest.len();
                match self.body.next().await {
                    Some(more) => self.rest.extend(more?),
                    None => return Ok(None),
                }
                continue;
            };
            let line: Vec<u8> = self.rest.drain(..=searched + end).collect();
            searched = 0;
            let line = String::from_utf8_lossy(&line);
            let line = line.trim_end_matches(['\n', '\r']);
            if let Some(data) = line.strip_prefix("data:") {
                self.data
                    .push(data.strip_prefix(' ').unwrap_or(data).into());
            } else if line.is_empty() && !self.data.is_empty() {
                return Ok(Some(std::mem::take(&mut self.data).join("\n")));
            }
        }
    }
}
