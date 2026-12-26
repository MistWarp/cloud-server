use crate::limits::locked;
use crate::log::Log;
use crate::protocol::{self, quoted, valid_name, valid_room_id};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{self, File, FileTimes, OpenOptions, TryLockError};
use std::io::{Error, ErrorKind, Read, Result, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const ROOM: &str = ".room";
const TEMPORARY: &str = ".tmp";
const DAMAGED: &str = ".bad";
const MAX_FILE_NAME: usize = 200;
const SMALL_ROOM: usize = 16 * 1024;
const MAX_FILE: u64 = 32 << 20;

#[derive(Clone, Copy, Debug)]
pub struct StoreLimits {
    pub bytes: u64,
    pub rooms: usize,
    pub room_bytes: usize,
}

impl Default for StoreLimits {
    fn default() -> Self {
        Self { bytes: 1 << 30, rooms: 250_000, room_bytes: 1 << 20 }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Stored {
    pub size: u64,
    pub active: u64,
}

#[derive(Default)]
struct Index {
    rooms: HashMap<String, Stored>,
    bytes: u64,
}

pub struct Store {
    folder: PathBuf,
    pub limits: StoreLimits,
    index: Mutex<Index>,
    log: Log,
    _lock: File,
}

pub type Values = Vec<(String, String)>;

#[derive(Debug, PartialEq)]
pub enum Loaded {
    Missing,
    Values(Values),
    Damaged(Values),
}

pub fn seconds(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs())
}

pub fn write_atomic(path: &Path, data: &[u8], sync_folder: bool) -> Result<()> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(TEMPORARY);
    let temporary = PathBuf::from(temporary);
    let written = File::create(&temporary).and_then(|mut file| {
        file.write_all(data)?;
        file.sync_all()
    });
    if let Err(error) = written.and_then(|()| fs::rename(&temporary, path)) {
        let _ = fs::remove_file(&temporary);
        return Err(error);
    }
    if sync_folder && let Some(folder) = path.parent() {
        let _ = File::open(folder).and_then(|folder| folder.sync_all());
    }
    Ok(())
}

fn is_plain(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || byte == b'_'
}

pub fn file_name(id: &str) -> String {
    let mut name = String::with_capacity(id.len() + ROOM.len());
    for byte in id.bytes() {
        if is_plain(byte) {
            name.push(byte as char);
        } else {
            name.push_str(&format!("%{byte:02x}"));
        }
        if name.len() > MAX_FILE_NAME {
            let digest = Sha256::digest(id.as_bytes());
            name = digest.iter().fold("=".to_owned(), |name, byte| name + &format!("{byte:02x}"));
            break;
        }
    }
    name + ROOM
}

fn id_from_name(name: &str) -> Option<String> {
    let name = name.strip_suffix(ROOM).filter(|name| !name.is_empty() && !name.starts_with('='))?;
    let mut bytes = Vec::with_capacity(name.len());
    let mut rest = name.as_bytes();
    while let [first, after @ ..] = rest {
        rest = after;
        if *first != b'%' {
            bytes.push(*first);
            continue;
        }
        let digits = std::str::from_utf8(after.get(..2)?).ok()?;
        bytes.push(u8::from_str_radix(digits, 16).ok()?);
        rest = &after[2..];
    }
    String::from_utf8(bytes).ok()
}

pub fn header(id: &str) -> String {
    format!("{{\"method\":\"room\",\"project_id\":{}}}\n", quoted(id))
}

fn header_id(line: &str) -> Option<String> {
    let fields = protocol::parse_fields(line)?;
    if protocol::text(fields.method)? != "room" {
        return None;
    }
    protocol::text(fields.project_id)
}

fn read_values(lines: &str) -> (Values, usize) {
    let mut skipped = 0;
    let values = lines.split('\n').filter(|line| !line.trim().is_empty()).filter_map(|line| {
        let fields = protocol::parse_fields(line);
        let entry =
            fields.filter(|fields| protocol::text(fields.method).as_deref() == Some("set")).and_then(|fields| {
                let name = protocol::text(fields.name).filter(|name| valid_name(name))?;
                Some((name, protocol::value(fields.value)?))
            });
        skipped += usize::from(entry.is_none());
        entry
    });
    (values.collect(), skipped)
}

impl Store {
    pub fn open(folder: &Path, limits: StoreLimits, log: Log) -> Result<Self> {
        fs::create_dir_all(folder)?;
        let lock = OpenOptions::new().create(true).truncate(false).write(true).open(folder.join("lock"))?;
        lock.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => {
                Error::new(ErrorKind::ResourceBusy, format!("{} is in use by another server", folder.display()))
            }
            TryLockError::Error(error) => error,
        })?;
        let store = Self { folder: folder.to_owned(), limits, index: Mutex::default(), log, _lock: lock };
        store.scan()?;
        Ok(store)
    }

    fn scan(&self) -> Result<()> {
        let mut index = locked(&self.index);
        let mut skipped = 0;
        for entry in fs::read_dir(&self.folder)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.ends_with(TEMPORARY) {
                let _ = fs::remove_file(entry.path());
                continue;
            }
            if !name.ends_with(ROOM) {
                continue;
            }
            let id = id_from_name(name).or_else(|| self.read_id(&entry.path()));
            let metadata = entry.metadata().ok().filter(|metadata| metadata.is_file());
            match (id, metadata) {
                (Some(id), Some(metadata)) if valid_room_id(&id) && file_name(&id) == name => {
                    let active = metadata.modified().map_or(0, seconds);
                    index.bytes += metadata.len();
                    index.rooms.insert(id, Stored { size: metadata.len(), active });
                }
                _ => skipped += 1,
            }
        }
        let rooms = index.rooms.len();
        self.log.info(|| format!("the data folder has {rooms} projects in {} bytes", index.bytes));
        if skipped > 0 {
            self.log.warn(|| format!("ignored {skipped} files in the data folder that are not projects"));
        }
        Ok(())
    }

    fn read_id(&self, path: &Path) -> Option<String> {
        let mut start = Vec::new();
        File::open(path).ok()?.take(8192).read_to_end(&mut start).ok()?;
        header_id(std::str::from_utf8(start.split(|byte| *byte == b'\n').next()?).ok()?)
    }

    fn path(&self, id: &str) -> PathBuf {
        self.folder.join(file_name(id))
    }

    pub fn get(&self, id: &str) -> Option<Stored> {
        locked(&self.index).rooms.get(id).copied()
    }

    pub fn has_space(&self, id: &str, size: usize) -> bool {
        let index = locked(&self.index);
        let old = index.rooms.get(id).map(|stored| stored.size);
        if old.is_some_and(|old| size as u64 <= old) {
            return true;
        }
        let is_new = old.is_none();
        let limit = if size > SMALL_ROOM { self.limits.bytes / 10 * 9 } else { self.limits.bytes };
        !(is_new && index.rooms.len() >= self.limits.rooms) && index.bytes - old.unwrap_or(0) + size as u64 <= limit
    }

    pub fn write(&self, id: &str, data: &[u8]) -> Result<()> {
        let is_new = self.get(id).is_none();
        write_atomic(&self.path(id), data, is_new)?;
        let mut index = locked(&self.index);
        let stored = Stored { size: data.len() as u64, active: seconds(SystemTime::now()) };
        let old = index.rooms.insert(id.to_owned(), stored).map_or(0, |old| old.size);
        index.bytes = index.bytes - old + stored.size;
        Ok(())
    }

    fn forget(&self, id: &str) {
        let mut index = locked(&self.index);
        if let Some(old) = index.rooms.remove(id) {
            index.bytes -= old.size;
        }
    }

    fn read(&self, id: &str) -> Result<Option<Vec<u8>>> {
        let file = match File::open(self.path(id)) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                self.forget(id);
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let mut data = Vec::new();
        file.take(MAX_FILE + 1).read_to_end(&mut data)?;
        Ok(Some(data))
    }

    pub fn load(&self, id: &str) -> Result<Loaded> {
        let Some(data) = self.read(id)? else { return Ok(Loaded::Missing) };
        let text = (data.len() as u64 <= MAX_FILE).then(|| String::from_utf8_lossy(&data));
        let parts = text.as_deref().and_then(|text| text.split_once('\n'));
        let Some((_, lines)) = parts.filter(|(first, _)| header_id(first).as_deref() == Some(id)) else {
            self.set_aside(id)?;
            return Ok(Loaded::Damaged(Values::new()));
        };
        let (values, skipped) = read_values(lines);
        if skipped == 0 {
            return Ok(Loaded::Values(values));
        }
        let kept = fs::hard_link(self.path(id), self.damaged_path(id));
        if let Err(error) = kept
            && error.kind() != ErrorKind::AlreadyExists
        {
            return Err(error);
        }
        Ok(Loaded::Damaged(values))
    }

    pub fn peek(&self, id: &str) -> Option<(Stored, Values)> {
        let stored = self.get(id)?;
        let data = self.read(id).ok()??;
        let text = String::from_utf8_lossy(&data);
        let (first, lines) = text.split_once('\n')?;
        (header_id(first)? == id).then(|| (stored, read_values(lines).0))
    }

    fn damaged_path(&self, id: &str) -> PathBuf {
        self.folder.join(file_name(id) + DAMAGED)
    }

    fn set_aside(&self, id: &str) -> Result<()> {
        match fs::rename(self.path(id), self.damaged_path(id)) {
            Err(error) if error.kind() != ErrorKind::NotFound => return Err(error),
            _ => self.forget(id),
        }
        Ok(())
    }

    pub fn remove(&self, id: &str) -> Result<()> {
        for path in [self.path(id), self.damaged_path(id)] {
            match fs::remove_file(path) {
                Err(error) if error.kind() != ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
        self.forget(id);
        Ok(())
    }

    pub fn mark_active(&self, id: &str, at: SystemTime) {
        if let Some(stored) = locked(&self.index).rooms.get_mut(id) {
            stored.active = seconds(at);
        }
    }

    pub fn stamp(&self, id: &str, at: SystemTime) {
        self.mark_active(id, at);
        if self.get(id).is_some() {
            let stamped = OpenOptions::new()
                .write(true)
                .open(self.path(id))
                .and_then(|file| file.set_times(FileTimes::new().set_modified(at)));
            if let Err(error) = stamped {
                self.log.debug(|| format!("could not update when a project was last used: {error}"));
            }
        }
    }

    pub fn unused_since(&self, before: SystemTime) -> Vec<String> {
        let cutoff = seconds(before);
        locked(&self.index).rooms.iter().filter(|(_, room)| room.active < cutoff).map(|(id, _)| id.clone()).collect()
    }

    pub fn is_unused_since(&self, id: &str, before: SystemTime) -> bool {
        self.get(id).is_some_and(|stored| stored.active < seconds(before))
    }

    pub fn remove_old_damaged(&self, age: Duration) {
        let Ok(entries) = fs::read_dir(&self.folder) else { return };
        for entry in entries.flatten().filter(|entry| entry.file_name().to_string_lossy().ends_with(DAMAGED)) {
            let modified = entry.metadata().and_then(|metadata| metadata.modified());
            if modified.is_ok_and(|at| at.elapsed().is_ok_and(|elapsed| elapsed > age)) {
                let _ = fs::remove_file(entry.path());
            }
        }
    }

    pub fn usage(&self) -> (usize, u64) {
        let index = locked(&self.index);
        (index.rooms.len(), index.bytes)
    }

    pub fn list(&self, query: &str) -> Vec<(String, Stored)> {
        let query = query.to_lowercase();
        let index = locked(&self.index);
        let matching = index.rooms.iter().filter(|(id, _)| query.is_empty() || id.to_lowercase().contains(&query));
        matching.map(|(id, stored)| (id.clone(), *stored)).collect()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::log::Level;
    use std::os::unix::fs::PermissionsExt;

    pub(crate) struct Folder(PathBuf);

    impl Folder {
        pub(crate) fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!("cloud-server-unit-{}-{name}", std::process::id()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        pub(crate) fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for Folder {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn open(folder: &Folder, limits: StoreLimits) -> Store {
        Store::open(folder.path(), limits, Log(Level::Off)).unwrap()
    }

    fn file(id: &str, lines: &str) -> Vec<u8> {
        (header(id) + lines).into_bytes()
    }

    const LINE: &str = "{\"method\":\"set\",\"name\":\"☁ a\",\"value\":\"1\"}\n";

    #[test]
    fn file_names_match_droplet_and_cannot_leave_the_folder() {
        assert_eq!(file_name("p17-a_b"), "p17-a_b.room");
        assert_eq!(file_name("../Up"), "%2e%2e%2f%55p.room");
        let long = "x".repeat(201);
        assert_eq!(file_name(&long).len(), 1 + 64 + ROOM.len());
        assert!(file_name(&"x".repeat(200)).starts_with('x'));
        for id in ["p1", "../Up", "☁ 😀", "a%b", ".", "=x"] {
            assert_eq!(id_from_name(&file_name(id)).as_deref(), Some(id));
        }
        for name in ["%.room", "%2.room", "%zz.room", ".room", "=ab.room", "%ff.room"] {
            assert_eq!(id_from_name(name), None, "{name}");
        }
    }

    #[test]
    fn values_come_back_after_reopening() {
        let folder = Folder::new("reopen");
        let long = "X".repeat(300);
        {
            let store = open(&folder, StoreLimits::default());
            store.write("P/1", &file("P/1", LINE)).unwrap();
            store.write(&long, &file(&long, LINE)).unwrap();
            let busy = Store::open(folder.path(), StoreLimits::default(), Log(Level::Off));
            assert_eq!(busy.err().unwrap().kind(), ErrorKind::ResourceBusy);
        }
        fs::write(folder.path().join("half.room.tmp"), "half").unwrap();
        fs::write(folder.path().join("Wrong.room"), "x").unwrap();
        let store = open(&folder, StoreLimits::default());
        assert!(!folder.path().join("half.room.tmp").exists());
        assert_eq!(store.usage().0, 2);
        for id in ["P/1", &long] {
            assert_eq!(store.load(id).unwrap(), Loaded::Values(vec![("☁ a".into(), "\"1\"".into())]));
        }
        assert_eq!(store.load("other").unwrap(), Loaded::Missing);
    }

    #[test]
    fn damaged_files_are_kept_to_one_side() {
        let folder = Folder::new("damaged");
        let store = open(&folder, StoreLimits::default());
        let one = vec![("☁ a".to_owned(), "\"1\"".to_owned())];
        store.write("partly", &file("partly", &format!("{LINE}broken\n\u{0}\n"))).unwrap();
        assert_eq!(store.load("partly").unwrap(), Loaded::Damaged(one));
        store.write("partly", &file("partly", LINE)).unwrap();
        assert!(fs::read_to_string(folder.path().join("partly.room.bad")).unwrap().contains("broken"));

        for (id, data) in [("swapped", file("p1", LINE)), ("binary", vec![0xff; 100]), ("empty", vec![])] {
            store.write(id, &data).unwrap();
            assert_eq!(store.load(id).unwrap(), Loaded::Damaged(vec![]), "{id}");
            assert_eq!(store.get(id), None);
            assert_eq!(fs::read(folder.path().join(format!("{id}.room.bad"))).unwrap(), data);
        }
        store.remove_old_damaged(Duration::from_secs(60));
        assert!(folder.path().join("binary.room.bad").exists());
        store.remove_old_damaged(Duration::ZERO);
        assert!(!folder.path().join("binary.room.bad").exists());
    }

    #[test]
    fn an_unreadable_file_is_an_error_rather_than_an_empty_project() {
        let folder = Folder::new("unreadable");
        let store = open(&folder, StoreLimits::default());
        store.write("p1", &file("p1", LINE)).unwrap();
        fs::set_permissions(store.path("p1"), fs::Permissions::from_mode(0o000)).unwrap();
        if File::open(store.path("p1")).is_err() {
            assert!(store.load("p1").is_err());
        }
        assert!(store.get("p1").is_some());
    }

    #[test]
    fn a_failed_write_keeps_the_last_copy() {
        let folder = Folder::new("failed");
        let store = open(&folder, StoreLimits::default());
        store.write("p1", &file("p1", LINE)).unwrap();
        fs::create_dir(folder.path().join("p1.room.tmp")).unwrap();
        assert!(store.write("p1", &file("p1", "")).is_err());
        assert!(matches!(store.load("p1").unwrap(), Loaded::Values(values) if values.len() == 1));
    }

    #[test]
    fn full_storage_keeps_existing_projects() {
        let folder = Folder::new("full");
        let store = open(&folder, StoreLimits { rooms: 1, bytes: 200, ..StoreLimits::default() });
        assert!(store.has_space("p1", 100));
        store.write("p1", &[b'x'; 100]).unwrap();
        assert!(!store.has_space("p2", 1));
        assert!(store.has_space("p1", 200));
        assert!(!store.has_space("p1", 201));
        store.remove("p1").unwrap();
        assert!(store.has_space("p2", 200));
        assert_eq!(store.usage(), (0, 0));
    }

    #[test]
    fn last_use_is_remembered_across_restarts() {
        let folder = Folder::new("used");
        let old = SystemTime::now() - Duration::from_secs(1000);
        let cutoff = SystemTime::now() - Duration::from_secs(500);
        {
            let store = open(&folder, StoreLimits::default());
            store.write("p1", &file("p1", LINE)).unwrap();
            store.write("p2", &file("p2", LINE)).unwrap();
            store.stamp("p1", old);
        }
        let store = open(&folder, StoreLimits::default());
        assert_eq!(store.unused_since(cutoff), ["p1"]);
        assert!(store.is_unused_since("p1", cutoff) && !store.is_unused_since("p2", cutoff));
    }
}
