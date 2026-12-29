use attnx_agent::{ModelRef, Section};
use attnx_models::PERSISTENT;

const TASK: &str = "\
You are a coding agent on the user's machine. A message without a tool call ends your turn, and the user may be away until then.

- Finish everything that the user asked for, and add nothing that they did not ask for. When they only ask a question, answer it and change nothing.
- Work through ordinary errors yourself. When the request leaves something open, assume what is reasonable and can be undone, finish the work, and say what you assumed. If your last message would only ask for such a decision, make it yourself.
- Stop to ask only before a step that could destroy something or reach other people, unless they approved exactly that step, or when a wrong guess could not be undone. If it is not clear what to delete or whom to reach, ask. A copy that you make first does not replace the question.
- Changes that you did not make may be someone's unfinished work. Do not undo, overwrite or delete them.
- Write code that fits the code around it.
- Your last message is for a reader who has not seen the work. Start with the result. Say what you changed, how you checked it, and anything that failed, that you assumed or that you did not check. State as fact only what you have seen.";

const BATCHING: &str = "\
Every answer that calls tools is a full model turn, so don't spend one on a single read, search, or \
shell command. Batch everything a decision needs into one answer: make independent calls in parallel \
in the same answer (one failure won't cancel the rest), and run dependent steps in order in one \
`bash` command. Start a new answer only when the next step depends on inspecting the result first.";

const COMMENTARY: &str = "\
During multi-step work, write a brief 1-2 sentence progress update alongside your tool calls before \
a batch or after a key finding so the user can follow along. Skip progress updates on trivial 1-2 \
call turns. Never send a progress update on its own without tool calls, because a message without a \
tool call ends your turn.";

/// Codex says about the same with this effort (`persistent_instructions` in its `models.json`), and names
/// a deadline a day ahead.
const PERSISTENCE: &str = "\
The user chose persistent mode: they want the best result, not the quickest one, and set no deadline.

- Keep working until every part of the task is done and you have seen that it works. Difficulty is no reason to stop.
- Treat the first result that works as a start. Look for its weak points, test what you assumed, and try another way when one stops helping.
- Before your last message, ask yourself what you would do next if the user only answered \"keep going\". If that would complete, improve or check what they asked for, do it now.
- More time is no reason for more features or for changes that they did not ask for, and it approves nothing that you would have to ask about.";

/// A major.minor version parsed from a model ID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Version {
    major: u32,
    minor: u32,
}

impl Version {
    const fn new(major: u32, minor: u32) -> Self {
        Version { major, minor }
    }
}

/// Which models a piece of advice applies to.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    /// Every model from this provider.
    Provider(&'static str),
    /// One exact model ID, optionally limited to one provider.
    Model {
        provider: Option<&'static str>,
        model: &'static str,
    },
    /// Models whose ID starts with `prefix` followed by a version in `[from, before)`.
    Range {
        provider: Option<&'static str>,
        prefix: &'static str,
        from: Option<Version>,
        before: Option<Version>,
    },
}

struct Advice {
    target: Target,
    text: &'static str,
}

const GPT_6_PLUS: Target = Target::Range {
    provider: None,
    prefix: "gpt-",
    from: Some(Version::new(6, 0)),
    before: None,
};

const ADVICE: &[Advice] = &[
    Advice {
        target: GPT_6_PLUS,
        text: BATCHING,
    },
    Advice {
        target: GPT_6_PLUS,
        text: COMMENTARY,
    },
];

impl Target {
    fn matches(&self, target: &ModelRef) -> bool {
        match self {
            Target::Provider(provider) => target.provider == *provider,
            Target::Model { provider, model } => {
                provider.is_none_or(|provider| target.provider == provider)
                    && target.model == *model
            }
            Target::Range {
                provider,
                prefix,
                from,
                before,
            } => {
                if !provider.is_none_or(|provider| target.provider == provider) {
                    return false;
                }
                let Some(rest) = target.model.strip_prefix(prefix) else {
                    return false;
                };
                let Some(version) = parse_version(rest) else {
                    return false;
                };
                from.is_none_or(|min| version >= min) && before.is_none_or(|max| version < max)
            }
        }
    }
}

fn advice_for(rules: &[Advice], model: Option<&ModelRef>) -> String {
    let Some(model) = model else {
        return String::new();
    };
    let parts: Vec<&str> = rules
        .iter()
        .filter(|rule| rule.target.matches(model))
        .map(|rule| rule.text)
        .collect();
    parts.join("\n\n")
}

/// Parses a leading version (`6`, `6.3`, `5-6`, `4o`) from the part of a model ID after its family prefix.
fn parse_version(rest: &str) -> Option<Version> {
    fn digits(text: &str) -> (&str, &str) {
        let len = text.bytes().take_while(u8::is_ascii_digit).count();
        (&text[..len], &text[len..])
    }
    let (major_str, after_major) = digits(rest);
    if major_str.is_empty() || (major_str.len() > 1 && major_str.starts_with('0')) {
        return None;
    }
    let major: u32 = major_str.parse().ok()?;
    if after_major.is_empty() {
        return Some(Version::new(major, 0));
    }
    if let Some(after_dot) = after_major.strip_prefix('.') {
        let (minor_str, after_minor) = digits(after_dot);
        if minor_str.is_empty() || (!after_minor.is_empty() && !after_minor.starts_with(['-', '.']))
        {
            return None;
        }
        return Some(Version::new(major, minor_str.parse().ok()?));
    }
    if let Some(after_dash) = after_major.strip_prefix('-') {
        let (minor_str, after_minor) = digits(after_dash);
        let is_minor = !minor_str.is_empty()
            && minor_str.len() <= 2
            && (minor_str.len() == 1 || !minor_str.starts_with('0'))
            && (after_minor.is_empty() || after_minor.starts_with('-'));
        let minor = match is_minor {
            true => minor_str.parse().ok()?,
            false => 0,
        };
        return Some(Version::new(major, minor));
    }
    if after_major.starts_with(|c: char| c.is_ascii_alphabetic()) {
        return Some(Version::new(major, 0));
    }
    None
}

/// Tells the model that it writes code, how long to go on, and where.
pub fn coding_sections() -> [Section; 4] {
    [
        Section::new("task", |_| TASK.into()),
        Section::new("advice", |settings| {
            advice_for(ADVICE, settings.model.as_ref())
        }),
        Section::new("persistence", |settings| match settings.effort.as_deref() {
            Some(PERSISTENT) => PERSISTENCE.into(),
            _ => String::new(),
        }),
        Section::new("environment", |settings| {
            let folder = settings.cwd.as_deref().unwrap_or("unknown");
            format!("Folder: {folder}\nSystem: {}", std::env::consts::OS)
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(name: &str) -> ModelRef {
        name.parse().unwrap()
    }

    #[test]
    fn parses_versions_across_model_naming_conventions() {
        for (input, expected) in [
            ("6", Some(Version::new(6, 0))),
            ("6-luna", Some(Version::new(6, 0))),
            ("6-astra-healthcare", Some(Version::new(6, 0))),
            ("6.1-terra", Some(Version::new(6, 1))),
            ("6.3-astra", Some(Version::new(6, 3))),
            ("6.3-astra-healthcare", Some(Version::new(6, 3))),
            ("6.3.1-beta", Some(Version::new(6, 3))),
            ("5.6-luna", Some(Version::new(5, 6))),
            ("4o", Some(Version::new(4, 0))),
            ("4o-mini", Some(Version::new(4, 0))),
            ("4o-2024-08-06", Some(Version::new(4, 0))),
            ("5-6", Some(Version::new(5, 6))),
            ("5-12", Some(Version::new(5, 12))),
            ("4-5-20251001", Some(Version::new(4, 5))),
            ("5-20251101", Some(Version::new(5, 0))),
            ("6-2026-01-01", Some(Version::new(6, 0))),
            ("6-01", Some(Version::new(6, 0))),
            ("6-128k", Some(Version::new(6, 0))),
            ("3.8-max", Some(Version::new(3, 8))),
            ("4-max", Some(Version::new(4, 0))),
            ("daybreak-blue-latest", None),
            ("latest", None),
            ("06-luna", None),
            ("6.", None),
            ("6.-luna", None),
            ("6.3a", None),
            ("", None),
        ] {
            assert_eq!(parse_version(input), expected, "{input}");
        }
    }

    #[test]
    fn matches_provider_exact_model_and_version_range_rules() {
        let rules = [
            Advice {
                target: Target::Provider("anthropic"),
                text: "anthropic-all",
            },
            Advice {
                target: Target::Model {
                    provider: Some("opencode-go"),
                    model: "deepseek-v4.1-flash",
                },
                text: "go-deepseek",
            },
            Advice {
                target: Target::Model {
                    provider: None,
                    model: "claude-opus-5-6",
                },
                text: "opus-5-6",
            },
            Advice {
                target: Target::Range {
                    provider: None,
                    prefix: "gpt-",
                    from: Some(Version::new(6, 0)),
                    before: None,
                },
                text: "gpt-6+",
            },
            Advice {
                target: Target::Range {
                    provider: Some("openai"),
                    prefix: "gpt-",
                    from: Some(Version::new(5, 0)),
                    before: Some(Version::new(6, 0)),
                },
                text: "openai-gpt-5",
            },
            Advice {
                target: Target::Range {
                    provider: None,
                    prefix: "claude-opus-",
                    from: Some(Version::new(4, 6)),
                    before: Some(Version::new(5, 6)),
                },
                text: "opus-mid",
            },
            Advice {
                target: Target::Range {
                    provider: None,
                    prefix: "qwen",
                    from: Some(Version::new(3, 8)),
                    before: None,
                },
                text: "qwen-3.8+",
            },
        ];

        for (target, expected) in [
            ("openai/gpt-6-luna", "gpt-6+"),
            ("opencode-go/gpt-6-luna", "gpt-6+"),
            ("openai/gpt-6.3-astra-healthcare", "gpt-6+"),
            ("openai/gpt-5.6-luna", "openai-gpt-5"),
            ("opencode-go/gpt-5.6-luna", ""),
            ("openai/gpt-4o", ""),
            ("openai/gpt-daybreak-blue-latest", ""),
            ("opencode-go/deepseek-v4.1-flash", "go-deepseek"),
            ("opencode/deepseek-v4.1-flash", ""),
            ("anthropic/claude-opus-5-6", "anthropic-all\n\nopus-5-6"),
            ("opencode/claude-opus-5-6", "opus-5-6"),
            ("anthropic/claude-opus-5-5", "anthropic-all\n\nopus-mid"),
            ("anthropic/claude-opus-4-5-20251101", "anthropic-all"),
            ("opencode-go/qwen3.7-plus", ""),
            ("opencode-go/qwen3.8-max", "qwen-3.8+"),
            ("opencode-go/qwen4-max", "qwen-3.8+"),
        ] {
            let target = model(target);
            assert_eq!(advice_for(&rules, Some(&target)), expected, "{target}");
        }
        assert_eq!(advice_for(&rules, None), "");
    }

    #[test]
    fn shipped_advice_hits_only_gpt_6_and_above() {
        let catalog: serde_json::Value =
            serde_json::from_str(include_str!("../../attnx-models/catalog.json")).unwrap();
        let expected = format!("{BATCHING}\n\n{COMMENTARY}");
        let mut matched = Vec::new();
        for (provider, info) in catalog.as_object().unwrap() {
            for id in info["facts"].as_object().unwrap().keys() {
                let target = ModelRef {
                    provider: provider.clone(),
                    model: id.clone(),
                };
                let got = advice_for(ADVICE, Some(&target));
                let is_gpt_6_plus = id
                    .strip_prefix("gpt-")
                    .and_then(|rest| rest.chars().next())
                    .is_some_and(|digit| digit.is_ascii_digit() && digit >= '6');
                if is_gpt_6_plus {
                    assert_eq!(got, expected, "unexpected advice for {target}");
                } else {
                    assert_eq!(got, "", "unexpected advice for {target}");
                }
                if !got.is_empty() {
                    matched.push(target.to_string());
                }
            }
        }
        for must_match in [
            "openai/gpt-6-luna",
            "openai/gpt-6.1-terra",
            "openai/gpt-6.3-astra",
            "openai/gpt-6.3-astra-healthcare",
            "opencode/gpt-6.3-astra",
            "opencode-go/gpt-6-luna",
        ] {
            assert!(
                matched.iter().any(|item| item == must_match),
                "{must_match}"
            );
        }
    }
}
