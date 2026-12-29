use serde::{Deserialize, Serialize};

/// The most that a tool result holds of a text. pi's tools keep as much.
pub const MAX_BYTES: usize = 50 * 1024;
pub const MAX_LINES: usize = 2000;
/// The most text a nested call returns to a calling program (such as code mode).
pub const PROGRAM_MAX_BYTES: usize = 1024 * 1024;

/// The end of a text that can grow without a limit.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Tail {
    text: String,
    dropped_bytes: usize,
    dropped_lines: usize,
}

impl Tail {
    pub fn push(&mut self, more: &str) {
        self.text.push_str(more);
        // Those who watch get the changes of the text, and most of them only add to its end when it
        // is cut seldom.
        if self.text.len() > 2 * MAX_BYTES {
            self.cut();
        }
    }

    /// Drops what is over the limits: whole lines, unless one line alone is too long.
    pub fn cut(&mut self) {
        let start = start_of_tail(&self.text);
        let dropped = &self.text[..start];
        self.dropped_bytes += dropped.len();
        self.dropped_lines += dropped.matches('\n').count();
        self.text.drain(..start);
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    /// Says how much is missing. None when nothing is.
    pub fn missing(&self) -> Option<String> {
        (self.dropped_bytes > 0).then(|| {
            format!(
                "This is only the end of the output. {} lines and {} bytes came before it.",
                self.dropped_lines, self.dropped_bytes
            )
        })
    }
}

fn start_of_tail(text: &str) -> usize {
    let mut start = text.len().saturating_sub(MAX_BYTES);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    let cuts_a_line = start > 0 && text.as_bytes()[start - 1] != b'\n';
    let last_line_ends = text.len().saturating_sub(1);
    if cuts_a_line
        && let Some(end) = text[start..].find('\n')
        && start + end < last_line_ends
    {
        start += end + 1;
    }
    let lines = text[start..].trim_end_matches('\n');
    match lines.rmatch_indices('\n').nth(MAX_LINES - 1) {
        Some((end, _)) => start + end + 1,
        None => start,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tail(text: &str) -> (String, usize, usize) {
        let mut tail = Tail::default();
        tail.push(text);
        tail.cut();
        (tail.text, tail.dropped_lines, tail.dropped_bytes)
    }

    #[test]
    fn keeps_whole_lines_from_the_end() {
        let line = format!("{}\n", "x".repeat(99));
        let short = "y\n";
        let long = "é".repeat(MAX_BYTES);
        for (text, kept, lines) in [
            (String::new(), 0, 0),
            ("no line end".into(), 11, 0),
            (short.repeat(MAX_LINES), 2 * MAX_LINES, 0),
            (short.repeat(MAX_LINES + 3), 2 * MAX_LINES, 3),
            (
                format!("{}end", short.repeat(MAX_LINES)),
                2 * MAX_LINES + 1,
                1,
            ),
            (line.repeat(1000), 51_200, 488),
            (line.repeat(1000) + "end", 51_103, 489),
            (long.clone(), MAX_BYTES, 0),
            (format!("{long}\n"), MAX_BYTES - 1, 0),
        ] {
            let (end, dropped_lines, dropped_bytes) = tail(&text);
            assert_eq!((end.len(), dropped_lines), (kept, lines));
            assert!(text.ends_with(&end));
            assert_eq!(dropped_bytes + end.len(), text.len());
        }
    }
}
