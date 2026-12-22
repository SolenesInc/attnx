use std::borrow::Cow;
use std::ops::Range;

use serde::Deserialize;
use unicode_normalization::UnicodeNormalization;

#[derive(Debug, Deserialize)]
pub(crate) struct Replacement {
    pub old_text: String,
    pub new_text: String,
}

/// Replaces each old text. When one does not occur as it is, typographic characters and spaces at
/// line ends do not count, because models get those wrong. Lines that no replacement touches stay
/// as they are in every case.
pub(crate) fn replace(content: &str, edits: &[Replacement]) -> Result<String, String> {
    if edits.is_empty() {
        return Err("there are no edits.".into());
    }
    let crlf = content
        .split_once('\n')
        .is_some_and(|(line, _)| line.ends_with('\r'));
    let line_end = if crlf { "\r\n" } else { "\n" };
    let (mark, content) = match content.strip_prefix('\u{feff}') {
        Some(content) => ("\u{feff}", content),
        None => ("", content),
    };
    let exact = content.replace("\r\n", "\n");
    let plain = |text: &str| text.replace("\r\n", "\n");
    let occurs = |edit: &Replacement| exact.contains(&plain(&edit.old_text));
    let (base, places) = match edits.iter().all(occurs) {
        true => {
            let places = find(&exact, edits, plain)?;
            (Cow::Borrowed(&exact), places)
        }
        false => {
            let loose = loosen(&exact);
            // The last line of an old text can go on in the file, so its spaces can count.
            let places = find(&loose, edits, |text| {
                let text = plain(text);
                let is_space = |character: char| character != '\n' && character.is_whitespace();
                let end = text.trim_end_matches(is_space).len();
                let trimmed = loosen(&text);
                let whole = trimmed.clone() + &plain_characters(&text[end..]);
                match loose.contains(&whole) {
                    true => whole,
                    false => trimmed,
                }
            })?;
            (Cow::Owned(loose), places)
        }
    };
    let mut replaced = String::from(mark);
    let mut places = places.into_iter().peekable();
    let mut line_start = 0;
    let mut done = 0;
    let mut lines = base.split_inclusive('\n');
    for original in content.split_inclusive('\n') {
        // A last line of spaces is empty in the base.
        let line = lines.next().unwrap_or_default();
        let end = line_start + line.len();
        let untouched = done <= line_start && places.peek().is_none_or(|(at, _)| at.start >= end);
        done = done.max(line_start);
        line_start = end;
        if untouched {
            replaced.push_str(original);
            continue;
        }
        while let Some((at, new)) = places.next_if(|(at, _)| at.start < end) {
            replaced.push_str(&base[done..at.start].replace('\n', line_end));
            replaced.push_str(&new.replace('\n', line_end));
            done = at.end;
        }
        if done < end {
            replaced.push_str(&base[done..end].replace('\n', line_end));
            done = end;
        }
    }
    match replaced[mark.len()..] == *content {
        true => Err("the new text is the same as the old text.".into()),
        false => Ok(replaced),
    }
}

/// Where each replacement goes, in the order of the text.
fn find(
    base: &str,
    edits: &[Replacement],
    view: impl Fn(&str) -> String,
) -> Result<Vec<(Range<usize>, String)>, String> {
    let mut places = Vec::new();
    for (index, edit) in edits.iter().enumerate() {
        let name = match edits.len() {
            1 => "old_text".into(),
            _ => format!("old_text of edit {}", index + 1),
        };
        let old = view(&edit.old_text);
        if old.is_empty() {
            return Err(format!("the {name} is empty."));
        }
        let mut found = occurrences(base, &old);
        let Some(start) = found.next() else {
            return Err(format!(
                "the {name} is not in the file. It must be the same as in the file, with all \
                 spaces and line breaks."
            ));
        };
        let more = found.count();
        if more > 0 {
            return Err(format!(
                "the {name} occurs {} times. Add lines around it, so that it occurs only once.",
                more + 1
            ));
        }
        let new = edit.new_text.replace("\r\n", "\n");
        places.push((start..start + old.len(), new));
    }
    places.sort_by_key(|(at, _)| at.start);
    match places
        .windows(2)
        .any(|pair| pair[0].0.end > pair[1].0.start)
    {
        true => Err("two edits overlap. Make them one.".into()),
        false => Ok(places),
    }
}

/// Where the text occurs. Two places can overlap.
fn occurrences(base: &str, text: &str) -> impl Iterator<Item = usize> {
    let step = text.chars().next().map_or(1, char::len_utf8);
    let mut from = 0;
    std::iter::from_fn(move || {
        let start = from + base[from..].find(text)?;
        from = start + step;
        Some(start)
    })
}

/// The text with plain characters in place of typographic ones, and without spaces at line ends.
/// It has as many lines as before.
fn loosen(text: &str) -> String {
    let lines = text.split('\n');
    let lines = lines.map(|line| plain_characters(line).trim_end().to_string());
    lines.collect::<Vec<_>>().join("\n")
}

fn plain_characters(text: &str) -> String {
    let plain = text.nfkc().map(|character| match character {
        '\u{2018}'..='\u{201b}' => '\'',
        '\u{201c}'..='\u{201f}' => '"',
        '\u{2010}'..='\u{2015}' | '\u{2212}' => '-',
        '\u{a0}' | '\u{2002}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}' => ' ',
        other => other,
    });
    plain.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edited(content: &str, edits: &[(&str, &str)]) -> Result<String, String> {
        let edits = edits.iter().map(|(old, new)| Replacement {
            old_text: (*old).into(),
            new_text: (*new).into(),
        });
        replace(content, &edits.collect::<Vec<_>>())
    }

    #[test]
    fn replaces_what_occurs_once() {
        for (content, edits, expected) in [
            ("a b c", &[("b", "x")][..], "a x c"),
            ("a\nb\nc\n", &[("b\n", "")], "a\nc\n"),
            ("a\nb\nc", &[("a\nb\nc", "x")], "x"),
            ("a\nb\nc", &[("\n", "\n\n")], "two"),
            ("a\nb\nc", &[("c", "z"), ("a", "x\ny")], "x\ny\nb\nz"),
            ("ab", &[("a", "1"), ("b", "2")], "12"),
            ("a\nb\nc\nd\n", &[("b\nc", "x")], "a\nx\nd\n"),
            ("a\nb\nc\nd\n", &[("b\nc\n", "")], "a\nd\n"),
            ("a\nbc\nd", &[("a\nb", "x"), ("c\nd", "y")], "xy"),
            ("\u{feff}a\nb", &[("a", "x")], "\u{feff}x\nb"),
        ] {
            let result = edited(content, edits);
            match expected {
                "two" => assert!(result.unwrap_err().contains("occurs 2 times")),
                _ => assert_eq!(result.as_deref(), Ok(expected)),
            }
        }
    }

    #[test]
    fn keeps_the_line_ends_of_the_file() {
        let crlf = "a\r\nb\r\nc\n";
        assert_eq!(edited(crlf, &[("a\nb", "x\ny")]).unwrap(), "x\r\ny\r\nc\n");
        assert_eq!(edited("a\nb\n", &[("a\r\nb", "x\r\ny")]).unwrap(), "x\ny\n");
    }

    #[test]
    fn forgives_typography_and_changes_no_other_line() {
        let content =
            "\u{201c}one\u{201d}  \nit\u{2019}s \u{2014} fine  \n\u{201c}three\u{201d}  \n";
        let expected = "\u{201c}one\u{201d}  \nit's - good\n\u{201c}three\u{201d}  \n";
        assert_eq!(
            edited(content, &[("it's - fine", "it's - good")]).unwrap(),
            expected
        );
    }

    #[test]
    fn counts_the_spaces_that_an_old_text_ends_with_where_the_line_goes_on() {
        for (content, old, new, expected) in [
            (
                "if ‘a’:\n    go()",
                "'a':\n    ",
                "'b':\n    ",
                "if 'b':\n    go()",
            ),
            (
                "if ‘a’ {\n\tgo()",
                "'a' {\n\t",
                "'b' {\n\t",
                "if 'b' {\n\tgo()",
            ),
            ("“x” it’s so", "it's ", "it is ", "\"x\" it is so"),
            ("“x”  \ny", "\"x\"  ", "z", "z\ny"),
            ("foo\ny", "foo ", "z", "z\ny"),
            ("‘a’\n  ", "'a'", "'b'", "'b'\n  "),
        ] {
            assert_eq!(edited(content, &[(old, new)]).unwrap(), expected);
        }
    }

    #[test]
    fn says_why_it_changes_nothing() {
        let twice = edited("aaa", &[("aa", "x")]).unwrap_err();
        assert!(twice.contains("occurs 2 times"), "{twice}");
        for (edits, why) in [
            (&[][..], "no edits"),
            (&[("", "x")], "is empty"),
            (&[("z", "x")], "is not in the file"),
            (
                &[("a", "x"), ("z", "x")],
                "old_text of edit 2 is not in the file",
            ),
            (&[("a b", "x"), ("b c", "y")], "overlap"),
            (&[("a", "a")], "the same as the old text"),
        ] {
            let error = edited("a b c", edits).unwrap_err();
            assert!(error.contains(why), "{error}");
        }
    }
}
