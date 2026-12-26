use crate::limits::locked;
use crate::protocol::{UNAVAILABLE, USERNAME, valid_room_id, valid_username};
use crate::store::write_atomic;
use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, Metadata, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use time::OffsetDateTime;

const MAX_REASON: usize = 200;
const MAX_PATTERN: usize = 200;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Room,
    RoomPattern,
    Username,
    UsernamePattern,
}

pub const KINDS: [Kind; 4] = [Kind::Room, Kind::RoomPattern, Kind::Username, Kind::UsernamePattern];

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Room => "room",
            Self::RoomPattern => "room_pattern",
            Self::Username => "username",
            Self::UsernamePattern => "username_pattern",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        KINDS.into_iter().find(|kind| kind.name() == name)
    }

    pub fn close_code(self) -> u16 {
        match self {
            Self::Room | Self::RoomPattern => UNAVAILABLE,
            Self::Username | Self::UsernamePattern => USERNAME,
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Entry {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub reason: String,
    #[serde(with = "time::serde::rfc3339")]
    pub added: OffsetDateTime,
}

type Table = BTreeMap<String, Entry>;

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Blocks {
    rooms: Option<Table>,
    room_patterns: Option<Table>,
    usernames: Option<Table>,
    username_patterns: Option<Table>,
    #[serde(skip)]
    room_rules: Vec<(String, Regex)>,
    #[serde(skip)]
    username_rules: Vec<(String, Regex)>,
}

#[derive(Debug, PartialEq)]
pub enum BlockError {
    Invalid(String),
    Failed(String),
}

fn compile(pattern: &str) -> Result<Regex, String> {
    if pattern.is_empty() || pattern.len() > MAX_PATTERN {
        return Err(format!("a pattern is 1 to {MAX_PATTERN} characters"));
    }
    let rule = RegexBuilder::new(pattern)
        .case_insensitive(true)
        .size_limit(1 << 20)
        .build()
        .map_err(|error| error.to_string())?;
    if rule.is_match("") {
        return Err("the pattern matches an empty string, so it would block everything".into());
    }
    Ok(rule)
}

fn compile_all(table: &Table) -> Result<Vec<(String, Regex)>, String> {
    table
        .keys()
        .map(|pattern| match compile(pattern) {
            Ok(rule) => Ok((pattern.clone(), rule)),
            Err(error) => Err(format!("pattern {pattern:?}: {error}")),
        })
        .collect()
}

impl Blocks {
    fn parse(text: &str) -> Result<Self, String> {
        if text.trim().is_empty() {
            return Ok(Self::default());
        }
        let mut blocks: Self = serde_json::from_str(text).map_err(|error| error.to_string())?;
        let names = std::mem::take(blocks.table_mut(Kind::Username));
        *blocks.table_mut(Kind::Username) =
            names.into_iter().map(|(name, entry)| (name.to_lowercase(), entry)).collect();
        blocks.prepare()?;
        Ok(blocks)
    }

    fn prepare(&mut self) -> Result<(), String> {
        for kind in KINDS {
            self.table_mut(kind);
        }
        self.room_rules = compile_all(self.table(Kind::RoomPattern))?;
        self.username_rules = compile_all(self.table(Kind::UsernamePattern))?;
        Ok(())
    }

    pub fn table(&self, kind: Kind) -> &Table {
        static EMPTY: Table = Table::new();
        let table = match kind {
            Kind::Room => &self.rooms,
            Kind::RoomPattern => &self.room_patterns,
            Kind::Username => &self.usernames,
            Kind::UsernamePattern => &self.username_patterns,
        };
        table.as_ref().unwrap_or(&EMPTY)
    }

    fn table_mut(&mut self, kind: Kind) -> &mut Table {
        let table = match kind {
            Kind::Room => &mut self.rooms,
            Kind::RoomPattern => &mut self.room_patterns,
            Kind::Username => &mut self.usernames,
            Kind::UsernamePattern => &mut self.username_patterns,
        };
        table.get_or_insert_default()
    }

    fn same_entries(&self, other: &Self) -> bool {
        KINDS.into_iter().all(|kind| self.table(kind) == other.table(kind))
    }

    pub fn room_matches(&self, id: &str) -> Vec<(Kind, &str, &Entry)> {
        let exact = self.table(Kind::Room).get_key_value(id).map(|(id, entry)| (Kind::Room, id.as_str(), entry));
        let patterns = self.room_rules.iter().filter(|(_, rule)| rule.is_match(id));
        exact
            .into_iter()
            .chain(
                patterns
                    .map(|(pattern, _)| (Kind::RoomPattern, pattern.as_str(), &self.table(Kind::RoomPattern)[pattern])),
            )
            .collect()
    }

    pub fn check(&self, room: &str, username: &str) -> Option<Kind> {
        if self.table(Kind::Room).contains_key(room) {
            return Some(Kind::Room);
        }
        if self.room_rules.iter().any(|(_, rule)| rule.is_match(room)) {
            return Some(Kind::RoomPattern);
        }
        if self.table(Kind::Username).contains_key(&username.to_lowercase()) {
            return Some(Kind::Username);
        }
        let plain: String = username.chars().filter(char::is_ascii_alphanumeric).collect();
        self.username_rules.iter().any(|(_, rule)| rule.is_match(&plain)).then_some(Kind::UsernamePattern)
    }
}

type Stamp = (u64, u64, i64, i64, u64);

fn stamp(metadata: &Metadata) -> Stamp {
    (metadata.dev(), metadata.ino(), metadata.mtime(), metadata.mtime_nsec(), metadata.len())
}

pub struct Blocklist {
    path: PathBuf,
    current: Mutex<Arc<Blocks>>,
    seen: Mutex<Option<Option<Stamp>>>,
}

impl Blocklist {
    pub fn open(path: PathBuf) -> Result<Self, String> {
        let list = Self { path, current: Mutex::default(), seen: Mutex::new(None) };
        list.reload()?;
        Ok(list)
    }

    pub fn current(&self) -> Arc<Blocks> {
        locked(&self.current).clone()
    }

    fn look(&self) -> Result<Option<Stamp>, String> {
        match std::fs::metadata(&self.path) {
            Ok(metadata) => Ok(Some(stamp(&metadata))),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.to_string()),
        }
    }

    fn read(&self) -> Result<Blocks, String> {
        let text = match std::fs::read_to_string(&self.path) {
            Ok(text) => text,
            Err(error) if error.kind() == ErrorKind::NotFound => String::new(),
            Err(error) => return Err(error.to_string()),
        };
        Blocks::parse(&text).map_err(|error| format!("{}: {error}", self.path.display()))
    }

    pub fn reload(&self) -> Result<bool, String> {
        let mut seen = locked(&self.seen);
        let now = self.look()?;
        if *seen == Some(now) {
            return Ok(false);
        }
        let blocks = self.read();
        *seen = Some(now);
        let blocks = Arc::new(blocks?);
        let mut current = locked(&self.current);
        let changed = !current.same_entries(&blocks);
        *current = blocks;
        Ok(changed)
    }

    pub fn set(&self, kind: Kind, value: &str, reason: &str, blocked: bool) -> Result<bool, BlockError> {
        let failed = |error: std::io::Error| BlockError::Failed(error.to_string());
        let valid = normalized(kind, value);
        if blocked && let Err(error) = &valid {
            return Err(BlockError::Invalid(error.clone()));
        }
        let mut seen = locked(&self.seen);
        let mut lock_path = self.path.clone().into_os_string();
        lock_path.push(".lock");
        let lock: File = OpenOptions::new().create(true).truncate(false).write(true).open(lock_path).map_err(failed)?;
        lock.lock().map_err(failed)?;

        let mut blocks = self.read().map_err(BlockError::Failed)?;
        let table = blocks.table_mut(kind);
        let key = match valid {
            _ if !blocked && table.contains_key(value) => value.to_owned(),
            Ok(key) => key,
            Err(error) => return Err(BlockError::Invalid(error)),
        };
        let changed = table.contains_key(&key) != blocked;
        if changed {
            if blocked {
                let reason: String = reason.trim().chars().take(MAX_REASON).collect();
                let added = OffsetDateTime::now_utc().replace_nanosecond(0).expect("zero is a valid nanosecond");
                table.insert(key, Entry { reason, added });
            } else {
                table.remove(&key);
            }
            blocks.prepare().map_err(BlockError::Invalid)?;
            let mut text = serde_json::to_vec_pretty(&blocks).expect("a blocklist always encodes");
            text.push(b'\n');
            write_atomic(&self.path, &text, true).map_err(failed)?;
        }
        *locked(&self.current) = Arc::new(blocks);
        *seen = self.look().ok();
        Ok(changed)
    }
}

fn normalized(kind: Kind, value: &str) -> Result<String, String> {
    match kind {
        Kind::Room if valid_room_id(value) => Ok(value.to_owned()),
        Kind::Username if valid_username(value) => Ok(value.to_lowercase()),
        Kind::RoomPattern | Kind::UsernamePattern => compile(value.trim()).map(|_| value.trim().to_owned()),
        _ => Err(format!("not a valid {}", kind.name().replace('_', " "))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::tests::Folder;

    fn list(folder: &Folder) -> Blocklist {
        Blocklist::open(folder.path().join("blocklist.json")).unwrap()
    }

    #[test]
    fn blocks_are_saved_and_shared_through_the_file() {
        let folder = Folder::new("blocks");
        let (first, second) = (list(&folder), list(&folder));
        assert_eq!(first.set(Kind::Username, "BadName", " rude ", true), Ok(true));
        assert_eq!(first.set(Kind::Username, "badname", "", true), Ok(false));
        assert_eq!(second.set(Kind::Room, "p1", "", true), Ok(true));
        assert_eq!(second.current().table(Kind::Username)["badname"].reason, "rude");
        assert_eq!(first.reload(), Ok(true));
        assert_eq!(first.reload(), Ok(false));
        assert_eq!(first.current().check("p1", "ab"), Some(Kind::Room));
        assert_eq!(first.current().check("p2", "BADNAME"), Some(Kind::Username));
        assert_eq!(first.set(Kind::Room, "p1", "", false), Ok(true));
        assert_eq!(first.current().check("p1", "ab"), None);
    }

    #[test]
    fn patterns_see_through_separators() {
        let folder = Folder::new("patterns");
        let list = list(&folder);
        list.set(Kind::UsernamePattern, "^bad", "", true).unwrap();
        list.set(Kind::RoomPattern, r"^scratch-\d+$", "", true).unwrap();
        let blocks = list.current();
        assert_eq!(blocks.check("p1", "B_a-D.name"), Some(Kind::UsernamePattern));
        assert_eq!(blocks.check("p1", "notbad"), None);
        assert_eq!(blocks.check("scratch-12", "ab"), Some(Kind::RoomPattern));
        assert_eq!(blocks.room_matches("scratch-12").len(), 1);
        for bad in ["", "(", ".*", &"a".repeat(201)] {
            assert!(matches!(list.set(Kind::RoomPattern, bad, "", true), Err(BlockError::Invalid(_))), "{bad}");
        }
    }

    #[test]
    fn a_broken_file_keeps_the_last_good_list() {
        let folder = Folder::new("broken");
        let path = folder.path().join("blocklist.json");
        std::fs::write(&path, r#"{"usernames":{"ShoutY":{"added":"2026-01-02T03:04:05Z"}},"rooms":null}"#).unwrap();
        let list = list(&folder);
        assert_eq!(list.current().check("p1", "shouty"), Some(Kind::Username));
        std::fs::write(&path, "{").unwrap();
        assert!(list.reload().is_err());
        assert_eq!(list.current().check("p1", "shouty"), Some(Kind::Username));
        assert!(matches!(list.set(Kind::Room, "p1", "", true), Err(BlockError::Failed(_))));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "{");
        std::fs::remove_file(&path).unwrap();
        assert_eq!(list.reload(), Ok(true));
        assert_eq!(list.current().check("p1", "shouty"), None);
    }
}
