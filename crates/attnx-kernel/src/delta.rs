//! Changes to a JSON document, in the tuple form that Chord stores.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use serde_json::{Value, json};

pub type Path = Vec<Segment>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Segment {
    Index(usize),
    Key(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Op {
    Replace(Value),
    Set(Path, Value),
    Delete(Path),
    Append(Path, String),
    /// Removes this many UTF-16 code units from the front of a string.
    Trim(Path, usize),
    Splice {
        path: Path,
        index: usize,
        remove: usize,
        items: Vec<Value>,
    },
    /// `new[i] = old[permutation[i]]`
    Permute(Path, Vec<usize>),
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("a change does not fit the value at {0}")]
pub struct Misfit(String);

impl Serialize for Op {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Op::Replace(value) => ("r", value).serialize(serializer),
            Op::Set(path, value) => ("s", path, value).serialize(serializer),
            Op::Delete(path) => ("d", path).serialize(serializer),
            Op::Append(path, text) => ("a", path, text).serialize(serializer),
            Op::Trim(path, count) => ("t", path, count).serialize(serializer),
            Op::Splice {
                path,
                index,
                remove,
                items,
            } => ("p", path, index, remove, items).serialize(serializer),
            Op::Permute(path, permutation) => ("m", path, permutation).serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Op {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut parts = Vec::<Value>::deserialize(deserializer)?;
        let tag = match parts.first() {
            Some(Value::String(tag)) => tag.clone(),
            _ => return Err(D::Error::custom("a change starts with its name")),
        };
        let fields = Value::Array(parts.split_off(1));
        fn read<T: serde::de::DeserializeOwned, E: serde::de::Error>(
            fields: Value,
        ) -> Result<T, E> {
            serde_json::from_value(fields).map_err(E::custom)
        }
        Ok(match tag.as_str() {
            "r" => {
                let (value,) = read(fields)?;
                Op::Replace(value)
            }
            "s" => {
                let (path, value) = read(fields)?;
                Op::Set(path, value)
            }
            "d" => {
                let (path,) = read(fields)?;
                Op::Delete(path)
            }
            "a" => {
                let (path, text) = read(fields)?;
                Op::Append(path, text)
            }
            "t" => {
                let (path, count) = read(fields)?;
                Op::Trim(path, count)
            }
            "p" => {
                let (path, index, remove, items) = read(fields)?;
                Op::Splice {
                    path,
                    index,
                    remove,
                    items,
                }
            }
            "m" => {
                let (path, permutation) = read(fields)?;
                Op::Permute(path, permutation)
            }
            other => return Err(D::Error::custom(format!("unknown change {other:?}"))),
        })
    }
}

pub fn apply(root: &mut Value, ops: impl IntoIterator<Item = Op>) -> Result<(), Misfit> {
    ops.into_iter().try_for_each(|op| apply_one(root, op))
}

fn apply_one(root: &mut Value, op: Op) -> Result<(), Misfit> {
    match op {
        Op::Replace(value) => *root = value,
        Op::Set(path, value) => {
            let (parent, last) = parent(root, &path)?;
            match (parent, last) {
                (Value::Object(object), Segment::Key(key)) => {
                    object.insert(key.clone(), value);
                }
                (Value::Array(array), Segment::Index(index)) if *index == array.len() => {
                    array.push(value);
                }
                (Value::Array(array), Segment::Index(index)) if *index < array.len() => {
                    array[*index] = value;
                }
                _ => return Err(misfit(&path)),
            }
        }
        Op::Delete(path) => {
            let (parent, last) = parent(root, &path)?;
            match (parent, last) {
                (Value::Object(object), Segment::Key(key)) => {
                    object.shift_remove(key);
                }
                (Value::Array(array), Segment::Index(index)) if *index < array.len() => {
                    array.remove(*index);
                }
                _ => return Err(misfit(&path)),
            }
        }
        Op::Append(path, text) => match at(root, &path)? {
            Value::String(current) => current.push_str(&text),
            _ => return Err(misfit(&path)),
        },
        Op::Trim(path, count) => match at(root, &path)? {
            Value::String(current) => {
                let end = utf16_boundary(current, count).ok_or_else(|| misfit(&path))?;
                current.drain(..end);
            }
            _ => return Err(misfit(&path)),
        },
        Op::Splice {
            path,
            index,
            remove,
            items,
        } => match at(root, &path)? {
            Value::Array(array) => {
                let start = index.min(array.len());
                let end = start.saturating_add(remove).min(array.len());
                array.splice(start..end, items);
            }
            _ => return Err(misfit(&path)),
        },
        Op::Permute(path, permutation) => match at(root, &path)? {
            Value::Array(array) if array.len() == permutation.len() => {
                let reordered: Option<Vec<_>> = permutation
                    .iter()
                    .map(|from| array.get(*from).cloned())
                    .collect();
                *array = reordered.ok_or_else(|| misfit(&path))?;
            }
            _ => return Err(misfit(&path)),
        },
    }
    Ok(())
}

fn at<'a>(root: &'a mut Value, path: &[Segment]) -> Result<&'a mut Value, Misfit> {
    path.iter()
        .try_fold(root, |node, segment| match (node, segment) {
            (Value::Object(object), Segment::Key(key)) => object.get_mut(key),
            (Value::Array(array), Segment::Index(index)) => array.get_mut(*index),
            _ => None,
        })
        .ok_or_else(|| misfit(path))
}

fn parent<'a, 'p>(
    root: &'a mut Value,
    path: &'p [Segment],
) -> Result<(&'a mut Value, &'p Segment), Misfit> {
    let (last, above) = path.split_last().ok_or_else(|| misfit(path))?;
    Ok((at(root, above)?, last))
}

/// The byte offset after `units` UTF-16 code units, or none inside a surrogate pair.
fn utf16_boundary(text: &str, units: usize) -> Option<usize> {
    let mut left = units;
    for (offset, character) in text.char_indices() {
        if left == 0 {
            return Some(offset);
        }
        left = left.checked_sub(character.len_utf16())?;
    }
    Some(text.len())
}

fn misfit(path: &[Segment]) -> Misfit {
    Misfit(json!(path).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn changed(value: Value, ops: Value) -> Result<Value, Misfit> {
        let ops: Vec<Op> = serde_json::from_value(ops).unwrap();
        let mut value = value;
        apply(&mut value, ops).map(|()| value)
    }

    #[test]
    fn each_change_gives_the_value_chord_gives() {
        let cases = [
            (json!({"a": 1}), json!([["r", {"b": 2}]]), json!({"b": 2})),
            (
                json!({"a": {"b": 1}}),
                json!([["s", ["a", "b"], 2]]),
                json!({"a": {"b": 2}}),
            ),
            (
                json!({"a": [1]}),
                json!([["s", ["a", 1], 2]]),
                json!({"a": [1, 2]}),
            ),
            (
                json!({"a": 1, "b": 2, "c": 3}),
                json!([["d", ["a"]]]),
                json!({"b": 2, "c": 3}),
            ),
            (
                json!({"a": [1, 2, 3]}),
                json!([["d", ["a", 0]]]),
                json!({"a": [2, 3]}),
            ),
            (
                json!({"a": "he"}),
                json!([["a", ["a"], "y"]]),
                json!({"a": "hey"}),
            ),
            (
                json!({"a": "😀bc"}),
                json!([["t", ["a"], 2]]),
                json!({"a": "bc"}),
            ),
            (
                json!({"a": "bc"}),
                json!([["t", ["a"], 9]]),
                json!({"a": ""}),
            ),
            (
                json!([1, 2, 3]),
                json!([["p", [], 1, 1, [8, 9]]]),
                json!([1, 8, 9, 3]),
            ),
            (
                json!(["x", "y", "z"]),
                json!([["m", [], [2, 0, 1]]]),
                json!(["z", "x", "y"]),
            ),
        ];
        for (before, ops, after) in cases {
            let result = changed(before, ops.clone()).unwrap();
            assert_eq!(result.to_string(), after.to_string(), "{ops}");
        }
    }

    #[test]
    fn a_change_that_does_not_fit_is_refused() {
        let cases = [
            (json!({}), json!([["s", ["a", "b"], 1]])),
            (json!([1]), json!([["s", [2], 1]])),
            (json!([1]), json!([["d", [1]]])),
            (json!({"a": 1}), json!([["a", ["a"], "x"]])),
            (json!({"a": "😀"}), json!([["t", ["a"], 1]])),
            (json!([1, 2]), json!([["m", [], [0]]])),
        ];
        for (before, ops) in cases {
            assert!(changed(before, ops.clone()).is_err(), "{ops}");
        }
    }

    #[test]
    fn a_change_keeps_its_stored_form() {
        let stored = json!([
            ["r", null],
            ["s", ["a", 0], 1],
            ["d", ["a"]],
            ["a", ["a"], "x"],
            ["t", ["a"], 1],
            ["p", [], 0, 1, [2]],
            ["m", [], [1, 0]]
        ]);
        let ops: Vec<Op> = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(json!(ops), stored);
    }
}
