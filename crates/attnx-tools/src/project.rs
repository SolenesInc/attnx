//! What a user and a project tell every agent: files named AGENTS.md, and skills
//! (https://agents.md, https://agentskills.io).

use std::rc::Rc;

use attnx_agent::{Section, SectionText, Settings, Skill, SkillList};
use futures::{FutureExt, TryStreamExt};
use serde::Deserialize;

use crate::machine::{FileError, Files};

/// The first of each pair counts, and the other one when that is not there.
const OF_USER: [&str; 2] = ["~/.agents/AGENTS.md", "~/.claude/CLAUDE.md"];
const OF_FOLDER: [&str; 2] = ["AGENTS.md", "CLAUDE.md"];
const SKILLS_OF_USER: &str = "~/.agents/skills";
const SKILLS_OF_FOLDER: &str = ".agents/skills";

/// Tells the model what the user and the project ask of every agent, and which skills they have.
pub fn project_sections(files: Rc<dyn Files>) -> [Section; 2] {
    let section = |name: &str, write: fn(Rc<dyn Files>, Settings) -> SectionText| {
        let files = files.clone();
        Section::found(name, move |settings| write(files.clone(), settings.clone()))
    };
    [
        section("agents-md", |files, settings| {
            async move { rules(&*files, settings.cwd.as_deref()).await }.boxed_local()
        }),
        section("skills", |files, settings| {
            async move { skills(&*files, settings.cwd.as_deref()).await }.boxed_local()
        }),
    ]
}

/// Lists the skills of the user and the project, including those the user must name.
pub fn project_skills(files: Rc<dyn Files>) -> impl Fn(&Settings) -> SkillList + 'static {
    move |settings| {
        let files = files.clone();
        let cwd = settings.cwd.clone();
        async move {
            find_skills(&*files, cwd.as_deref())
                .await
                .into_iter()
                .map(|skill| {
                    let description = skill.description();
                    Skill {
                        name: skill.name,
                        description,
                    }
                })
                .collect()
        }
        .boxed_local()
    }
}

async fn rules(files: &dyn Files, cwd: Option<&str>) -> String {
    let mut found = Vec::new();
    let mut add = async |paths: [String; 2]| {
        for path in paths {
            let Ok(path) = files.resolve(None, &path).await else {
                continue;
            };
            let text = match text_of(files, &path, |_| false).await {
                Ok(text) => text,
                Err(FileError::NotFound) => continue,
                Err(error) => format!("This file cannot be read: {error}"),
            };
            found.push(format!("<file path=\"{path}\">\n{}\n</file>", text.trim()));
            return;
        }
    };
    add(OF_USER.map(Into::into)).await;
    for folder in folders(files, cwd).await {
        add(OF_FOLDER.map(|name| format!("{folder}/{name}"))).await;
    }
    if found.is_empty() {
        return String::new();
    }
    format!(
        "This is what the user and the project ask of you. Where two files differ, the later one \
         counts.\n\n{}",
        found.join("\n\n")
    )
}

/// The folders of the project down to `cwd`. A project starts where git keeps its data.
async fn folders(files: &dyn Files, cwd: Option<&str>) -> Vec<String> {
    let Ok(cwd) = files.resolve(cwd, ".").await else {
        return Vec::new();
    };
    let mut folders = vec![cwd.clone()];
    loop {
        let folder = folders.last().map_or("", String::as_str);
        let git = format!("{folder}/.git");
        if !matches!(files.read(&git).await, Err(FileError::NotFound)) {
            folders.reverse();
            return folders;
        }
        match folder.rsplit_once('/') {
            Some((parent, _)) => folders.push(parent.into()),
            None => return vec![cwd],
        }
    }
}

struct FoundSkill {
    name: String,
    path: String,
    about: Result<About, String>,
}

impl FoundSkill {
    /// So does one whose start cannot be read, because it could ask for that there.
    fn waits_for_its_name(&self) -> bool {
        self.about
            .as_ref()
            .map_or(true, |about| about.waits_for_its_name)
    }

    fn description(&self) -> String {
        self.about
            .iter()
            .flat_map(|about| about.description.split_whitespace())
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// What a skill says of itself, at the start of its file.
#[derive(Deserialize)]
struct About {
    description: String,
    #[serde(default, rename = "disable-model-invocation")]
    waits_for_its_name: bool,
}

async fn find_skills(files: &dyn Files, cwd: Option<&str>) -> Vec<FoundSkill> {
    let mut places = folders(files, cwd).await;
    // The closest one counts of two that have the same name.
    places.reverse();
    let mut places: Vec<String> = places
        .into_iter()
        .map(|folder| format!("{folder}/{SKILLS_OF_FOLDER}"))
        .collect();
    places.extend(files.resolve(None, SKILLS_OF_USER).await);
    let mut skills: Vec<FoundSkill> = Vec::new();
    for place in places {
        let mut names = files.list(&place).await.unwrap_or_default();
        names.sort();
        for name in names {
            let path = format!("{place}/{name}/SKILL.md");
            if skills.iter().any(|skill| skill.name == name) {
                continue;
            }
            let about = match text_of(files, &path, |text| front(text).is_some()).await {
                Ok(text) => about(&text),
                Err(FileError::NotFound) => continue,
                Err(error) => Err(error.to_string()),
            };
            skills.push(FoundSkill { name, path, about });
        }
    }
    skills
}

async fn skills(files: &dyn Files, cwd: Option<&str>) -> String {
    let skills = find_skills(files, cwd).await;
    let (named, free): (Vec<_>, Vec<_>) =
        skills.iter().partition(|skill| skill.waits_for_its_name());
    if skills.is_empty() {
        return String::new();
    }
    let mut text = String::from(
        "A skill says how to do a certain kind of work. When one fits the task, or the user names \
         it, as in /name, read its file before you start, and do as it says. Paths in it start \
         from its folder.\n",
    );
    for skill in free {
        let description = skill.description();
        text += &format!("\n- {} ({}): {description}", skill.name, skill.path);
    }
    if !named.is_empty() {
        text += "\n\nRead one of these only when the user names it:\n";
    }
    for skill in named {
        text += &format!("\n- {} ({})", skill.name, skill.path);
        if let Err(error) = &skill.about {
            text += &format!(": its description cannot be read, {error}");
        }
    }
    text
}

fn about(text: &str) -> Result<About, String> {
    let front =
        front(text).ok_or("the file does not start with a description between two lines ---")?;
    let options = serde_saphyr::options! { with_snippet: false };
    serde_saphyr::from_str_with_options(front, options).map_err(|error| error.to_string())
}

/// The part between the first line, which is `---`, and the next line like it.
fn front(text: &str) -> Option<&str> {
    let (first, rest) = text.trim_start_matches('\u{feff}').split_once('\n')?;
    let (front, _) = rest.split_once("\n---")?;
    (first.trim_end() == "---").then_some(front)
}

/// What a file says, or its start as soon as that is `enough`.
async fn text_of(
    files: &dyn Files,
    path: &str,
    enough: impl Fn(&str) -> bool,
) -> Result<String, FileError> {
    let mut pieces = files.read(path).await?;
    let mut content = Vec::new();
    while let Some(piece) = pieces.try_next().await? {
        content.extend(piece);
        if enough(&String::from_utf8_lossy(&content)) {
            break;
        }
    }
    Ok(String::from_utf8_lossy(&content).into_owned())
}
