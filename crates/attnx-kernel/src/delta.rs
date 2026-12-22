//! Changes to a JSON document, in the tuple form that Chord stores. The keys of an object have no
//! order: a change can move them.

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
    Splice {
        path: Path,
        index: usize,
        remove: usize,
        items: Vec<Value>,
    },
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
            Op::Splice {
                path,
                index,
                remove,
                items,
            } => ("p", path, index, remove, items).serialize(serializer),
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
            "p" => {
                let (path, index, remove, items) = read(fields)?;
                Op::Splice {
                    path,
                    index,
                    remove,
                    items,
                }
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
                    object.swap_remove(key);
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
    }
    Ok(())
}

/// The changes that turn `old` into `new`. They carry what changed and not what stayed, for text
/// that grows at its end and for arrays that change in one place.
pub fn diff(old: &Value, new: &Value) -> Vec<Op> {
    let mut ops = Vec::new();
    compare(&mut Vec::new(), old, new, &mut ops);
    ops
}

fn compare(path: &mut Path, old: &Value, new: &Value, ops: &mut Vec<Op>) {
    match (old, new) {
        (Value::Object(old), Value::Object(new)) => {
            for key in old.keys().filter(|key| !new.contains_key(*key)) {
                ops.push(Op::Delete(below(path, Segment::Key(key.clone()))));
            }
            for (key, value) in new {
                let segment = Segment::Key(key.clone());
                match old.get(key) {
                    Some(before) => compare_below(path, segment, before, value, ops),
                    None => ops.push(Op::Set(below(path, segment), value.clone())),
                }
            }
        }
        (Value::Array(old), Value::Array(new)) => compare_arrays(path, old, new, ops),
        (Value::String(old), Value::String(new))
            if new.len() > old.len() && new.starts_with(old) =>
        {
            ops.push(Op::Append(path.clone(), new[old.len()..].to_owned()));
        }
        _ if old == new => {}
        _ if path.is_empty() => ops.push(Op::Replace(new.clone())),
        _ => ops.push(Op::Set(path.clone(), new.clone())),
    }
}

fn compare_arrays(path: &mut Path, old: &[Value], new: &[Value], ops: &mut Vec<Op>) {
    let same = |(old, new): &(&Value, &Value)| old == new;
    let start = old.iter().zip(new).take_while(same).count();
    let (old, new) = (&old[start..], &new[start..]);
    let end = old
        .iter()
        .rev()
        .zip(new.iter().rev())
        .take_while(same)
        .count();
    let (old, new) = (&old[..old.len() - end], &new[..new.len() - end]);
    let grown_at_its_end = end == 0 && old.len() < new.len();
    let pairs = match old.len() == new.len() || grown_at_its_end {
        true => old.len(),
        false => 0,
    };
    for (offset, (old, new)) in old.iter().zip(new).take(pairs).enumerate() {
        compare_below(path, Segment::Index(start + offset), old, new, ops);
    }
    if old.len() > pairs || new.len() > pairs {
        ops.push(Op::Splice {
            path: path.clone(),
            index: start + pairs,
            remove: old.len() - pairs,
            items: new[pairs..].to_vec(),
        });
    }
}

fn compare_below(path: &mut Path, segment: Segment, old: &Value, new: &Value, ops: &mut Vec<Op>) {
    path.push(segment);
    compare(path, old, new, ops);
    path.pop();
}

fn below(path: &Path, segment: Segment) -> Path {
    let mut path = path.clone();
    path.push(segment);
    path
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

fn misfit(path: &[Segment]) -> Misfit {
    Misfit(json!(path).to_string())
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn changed(value: Value, ops: Value) -> Result<Value, Misfit> {
        let ops: Vec<Op> = serde_json::from_value(ops).unwrap();
        let mut value = value;
        apply(&mut value, ops).map(|()| value)
    }

    #[test]
    fn each_change_gives_the_value_that_chord_gives() {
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
                json!([1, 2, 3]),
                json!([["p", [], 1, 1, [8, 9]]]),
                json!([1, 8, 9, 3]),
            ),
        ];
        for (before, ops, after) in cases {
            let result = changed(before, ops.clone()).unwrap();
            assert_eq!(result, after, "{ops}");
        }
    }

    #[test]
    fn a_change_that_does_not_fit_is_refused() {
        let cases = [
            (json!({}), json!([["s", ["a", "b"], 1]])),
            (json!([1]), json!([["s", [2], 1]])),
            (json!([1]), json!([["d", [1]]])),
            (json!({"a": 1}), json!([["a", ["a"], "x"]])),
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
            ["p", [], 0, 1, [2]]
        ]);
        let ops: Vec<Op> = serde_json::from_value(stored.clone()).unwrap();
        assert_eq!(json!(ops), stored);
    }

    #[test]
    fn a_diff_carries_only_what_changed() {
        let cases = [
            (
                json!({"a": "he"}),
                json!({"a": "hey"}),
                json!([["a", ["a"], "y"]]),
            ),
            (
                json!({"a": 1, "b": {"c": 2}}),
                json!({"b": {"c": 3}, "d": 4}),
                json!([["d", ["a"]], ["s", ["b", "c"], 3], ["s", ["d"], 4]]),
            ),
            (
                json!([1, 2, 3, 4]),
                json!([1, 9, 4]),
                json!([["p", [], 1, 2, [9]]]),
            ),
            (
                json!([{"text": "a"}, {"text": "b"}]),
                json!([{"text": "a"}, {"text": "bc"}, {"text": "d"}]),
                json!([["a", [1, "text"], "c"], ["p", [], 2, 0, [{"text": "d"}]]]),
            ),
            (json!([1]), json!({}), json!([["r", {}]])),
            (json!({"a": [1, "x"]}), json!({"a": [1, "x"]}), json!([])),
        ];
        for (old, new, ops) in cases {
            assert_eq!(json!(diff(&old, &new)), ops);
        }
    }

    fn json_value() -> impl Strategy<Value = Value> {
        let leaf = prop_oneof![
            Just(Value::Null),
            any::<bool>().prop_map(Value::from),
            (0..4).prop_map(Value::from),
            "[aé🙂]{0,3}".prop_map(Value::from),
        ];
        leaf.prop_recursive(4, 32, 4, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..5).prop_map(Value::from),
                prop::collection::btree_map("[abc]", inner, 0..4)
                    .prop_map(|fields| Value::Object(fields.into_iter().collect())),
            ]
        })
    }

    proptest! {
        #[test]
        fn a_diff_applied_to_the_old_value_gives_the_new_one(
            old in json_value(),
            new in json_value(),
        ) {
            let mut value = old.clone();
            apply(&mut value, diff(&old, &new)).unwrap();
            prop_assert_eq!(value, new);
        }
    }
}
