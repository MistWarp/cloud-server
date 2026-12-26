use crate::blocklist::{Blocks, Kind};
use crate::frame::Frame;
use crate::limits::{Place, Shares, locked};
use crate::protocol::{MAX_FRAME_OUT, quoted};
use crate::store::{Values, header};
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::{Notify, watch};

const VARIABLE_OVERHEAD: usize = 160;
const ROOM_OVERHEAD: usize = 1024;

pub struct Client {
    pub id: u64,
    pub place: Arc<Place>,
    pub username: String,
    pub address: Option<IpAddr>,
    pub user_agent: String,
    pub origin: String,
    pub packs: bool,
    pub since: Instant,
    pub seen: AtomicU64,
    wrote: AtomicU64,
    pub sending: AtomicBool,
    kicked: AtomicU16,
    pub kick: Notify,
}

pub struct About {
    pub username: String,
    pub address: Option<IpAddr>,
    pub user_agent: String,
    pub origin: String,
    pub packs: bool,
}

impl Client {
    pub fn new(id: u64, place: Arc<Place>, about: About) -> Self {
        Self {
            id,
            place,
            username: about.username,
            address: about.address,
            user_agent: about.user_agent,
            origin: about.origin,
            packs: about.packs,
            since: Instant::now(),
            seen: AtomicU64::new(0),
            wrote: AtomicU64::new(0),
            sending: AtomicBool::new(false),
            kicked: AtomicU16::new(0),
            kick: Notify::new(),
        }
    }

    pub fn kicked(&self) -> Option<u16> {
        Some(self.kicked.load(Relaxed)).filter(|code| *code != 0)
    }
}

pub struct Variable {
    pub name: Arc<str>,
    line: Arc<str>,
    prefix: usize,
    pub sequence: u64,
    pub writer: u64,
    owner: IpAddr,
}

impl Variable {
    fn new(name: Arc<str>, value: &str, owner: IpAddr) -> Self {
        let start = format!("{{\"method\":\"set\",\"name\":{},\"value\":", quoted(&name));
        let line = [start.as_str(), value, "}"].concat().into();
        Self { name, prefix: start.len(), line, sequence: 0, writer: 0, owner }
    }

    pub fn value(&self) -> &str {
        &self.line[self.prefix..self.line.len() - 1]
    }

    fn size(&self) -> usize {
        self.line.len() + 1
    }

    fn cost(&self) -> usize {
        self.line.len() + self.name.len() + VARIABLE_OVERHEAD
    }
}

#[derive(Clone, Default)]
pub struct Flush {
    from: u64,
    to: u64,
    pub frames: Arc<[Arc<Frame>]>,
}

pub struct Part {
    pub frame: Option<Frame>,
    pub is_last: bool,
}

pub struct State {
    pub variables: Vec<Variable>,
    index: HashMap<Arc<str>, usize>,
    bytes: usize,
    largest: usize,
    pub sequence: u64,
    flushed: u64,
    changed: Option<Instant>,
    flushing: bool,
    unsaved_since: Option<Instant>,
    save_after: Option<Instant>,
    last_saved: Option<Instant>,
    given_up: bool,
    sealed: bool,
    pub stored: bool,
    pub clients: Vec<Arc<Client>>,
    pub left: Option<Instant>,
    last_used: SystemTime,
}

pub struct RoomLimits {
    pub clients: usize,
    pub variables: usize,
    pub bytes: usize,
    pub stored_per_address: usize,
}

pub struct Room {
    pub id: String,
    limits: RoomLimits,
    shares: Arc<Shares>,
    owner: IpAddr,
    pub sent: AtomicUsize,
    pub saving: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    updates: watch::Sender<Flush>,
}

#[derive(Debug, PartialEq)]
pub enum Written {
    Quiet,
    StartFlushing,
    Ignored,
}

pub struct Flushed {
    pub clients: usize,
    pub delay: Duration,
}

impl Room {
    pub fn new(
        id: String,
        saved: Values,
        stored: bool,
        limits: RoomLimits,
        shares: Arc<Shares>,
        owner: IpAddr,
    ) -> Option<Self> {
        let mut newest: HashMap<String, (usize, String)> = HashMap::new();
        for (at, (name, value)) in saved.into_iter().enumerate() {
            newest.insert(name, (at, value));
        }
        let mut saved: Vec<_> = newest.into_iter().map(|(name, (at, value))| (at, name, value)).collect();
        saved.sort_unstable_by_key(|(at, ..)| *at);
        let extra = saved.len().saturating_sub(limits.variables);
        let mut state = State {
            variables: Vec::new(),
            index: HashMap::new(),
            bytes: header(&id).len(),
            largest: 0,
            sequence: 0,
            flushed: 0,
            changed: None,
            flushing: false,
            unsaved_since: (extra > 0).then(Instant::now),
            save_after: None,
            last_saved: None,
            given_up: false,
            sealed: false,
            stored,
            clients: Vec::new(),
            left: Some(Instant::now()),
            last_used: SystemTime::now(),
        };
        for (_, name, value) in saved.into_iter().skip(extra) {
            state.sequence += 1;
            let mut variable = Variable::new(name.into(), &value, owner);
            variable.sequence = state.sequence;
            state.bytes += variable.size();
            state.insert(variable);
        }
        state.flushed = state.sequence;
        state.largest = state.bytes;
        let cost = ROOM_OVERHEAD + state.variables.iter().map(Variable::cost).sum::<usize>();
        shares.take(owner, cost).then(|| Self {
            id,
            limits,
            shares,
            owner,
            sent: AtomicUsize::new(0),
            saving: tokio::sync::Mutex::default(),
            state: Mutex::new(state),
            updates: watch::Sender::new(Flush::default()),
        })
    }

    pub fn state(&self) -> std::sync::MutexGuard<'_, State> {
        locked(&self.state)
    }

    pub fn join(&self, client: &Arc<Client>) -> Option<watch::Receiver<Flush>> {
        let mut state = self.state();
        if state.clients.len() >= self.limits.clients {
            return None;
        }
        state.clients.push(client.clone());
        state.left = None;
        Some(self.updates.subscribe())
    }

    pub fn leave(&self, client: &Client) {
        let mut state = self.state();
        state.clients.retain(|other| other.id != client.id);
        if state.clients.is_empty() {
            state.left = Some(Instant::now());
            state.last_used = SystemTime::now();
        }
    }

    pub fn write(&self, client: &Client, name: &str, value: &str) -> (Written, usize) {
        let mut state = self.state();
        if state.sealed || client.kicked().is_some() {
            return (Written::Ignored, 0);
        }
        let existing = state.index.get(name).copied();
        let shared_name = existing.map_or_else(|| name.into(), |at| state.variables[at].name.clone());
        let mut variable = Variable::new(shared_name, value, client.place.network);
        let old = existing.map(|at| &state.variables[at]);
        let bytes = state.bytes + variable.size() - old.map_or(0, Variable::size);
        let growth = bytes.saturating_sub(state.largest);
        if bytes > self.limits.bytes || !client.place.may_store(growth, self.limits.stored_per_address) {
            return (Written::Ignored, 0);
        }
        match old {
            Some(old) if old.cost() == variable.cost() => variable.owner = old.owner,
            Some(old) if self.shares.take(variable.owner, variable.cost()) => {
                self.shares.give_back(old.owner, old.cost());
            }
            Some(old) if variable.cost() < old.cost() => {
                self.shares.give_back(old.owner, old.cost() - variable.cost());
                variable.owner = old.owner;
            }
            None if self.shares.take(variable.owner, variable.cost()) => {}
            _ => {
                client.place.did_not_store(growth);
                return (Written::Ignored, 0);
            }
        }
        state.bytes = bytes;
        state.largest = state.largest.max(bytes);
        state.sequence += 1;
        variable.sequence = state.sequence;
        variable.writer = client.id;
        client.wrote.store(state.sequence, Relaxed);
        let mut evicted = 0;
        if let Some(at) = existing {
            state.variables[at] = variable;
        } else {
            if state.variables.len() >= self.limits.variables {
                state.drop_oldest(&self.shares);
                evicted = 1;
            }
            state.insert(variable);
        }
        let now = Instant::now();
        state.changed.get_or_insert(now);
        state.unsaved_since.get_or_insert(now);
        state.given_up = false;
        let quiet = std::mem::replace(&mut state.flushing, true);
        (if quiet { Written::Quiet } else { Written::StartFlushing }, evicted)
    }

    pub fn unsent_bytes(&self) -> usize {
        let state = self.state();
        let unsent = state.variables.iter().filter(|variable| variable.sequence > state.flushed);
        unsent.map(Variable::size).sum::<usize>() * state.clients.len()
    }

    pub fn flush(&self) -> Option<Flushed> {
        let mut state = self.state();
        let Some(changed) = state.changed.take() else {
            state.flushing = false;
            self.updates.send_if_modified(|last| {
                *last = Flush { from: last.to, to: last.to, frames: Arc::default() };
                false
            });
            return None;
        };
        let (from, to) = (state.flushed, state.sequence);
        let mut frames = Vec::new();
        let mut seen = from;
        loop {
            let (part, next) = state.part(seen, None);
            seen = next;
            frames.extend(part.frame.map(Arc::new));
            if part.is_last {
                break;
            }
        }
        state.flushed = to;
        self.updates.send_replace(Flush { from, to, frames: frames.into() });
        Some(Flushed { clients: state.clients.len(), delay: changed.elapsed() })
    }

    pub fn shared_part(&self, client: &Client, flush: &Flush) -> bool {
        let usable = flush.from == client.seen.load(Relaxed) && client.wrote.load(Relaxed) <= flush.from;
        if usable {
            client.seen.store(flush.to, Relaxed);
        }
        usable
    }

    pub fn has_missed(client: &Client, flush: &Flush) -> bool {
        client.seen.load(Relaxed) < flush.to
    }

    pub fn own_part(&self, client: &Client) -> Part {
        let (part, seen) = self.state().part(client.seen.load(Relaxed), Some(client.id));
        client.seen.store(seen, Relaxed);
        part
    }

    pub fn kick_blocked(&self, blocks: &Blocks) -> Vec<Kind> {
        let state = self.state();
        let mut kinds = Vec::new();
        for client in &state.clients {
            if client.kicked().is_none()
                && let Some(kind) = blocks.check(&self.id, &client.username)
            {
                client.kicked.store(kind.close_code(), Relaxed);
                client.kick.notify_one();
                kinds.push(kind);
            }
        }
        kinds
    }

    pub fn save_due(&self, interval: Duration, gap: Duration) -> bool {
        let state = self.state();
        let now = Instant::now();
        let left = state.clients.is_empty() && state.last_saved.is_none_or(|last| now - last >= gap);
        state.unsaved_since.is_some_and(|since| left || now - since >= interval)
            && !state.given_up
            && state.save_after.is_none_or(|after| now >= after)
    }

    pub fn seal(&self) {
        self.state().sealed = true;
    }

    pub fn snapshot(&self) -> Option<(u64, String)> {
        let state = self.state();
        state.unsaved_since?;
        let mut text = header(&self.id);
        text.reserve(state.bytes);
        let mut ordered: Vec<&Variable> = state.variables.iter().collect();
        ordered.sort_unstable_by_key(|variable| variable.sequence);
        for variable in ordered {
            text.push_str(&variable.line);
            text.push('\n');
        }
        Some((state.sequence, text))
    }

    pub fn saved(&self, sequence: u64) {
        let mut state = self.state();
        state.stored = true;
        state.save_after = None;
        state.last_saved = Some(Instant::now());
        state.unsaved_since = (state.sequence != sequence).then(Instant::now);
    }

    pub fn save_later(&self, wait: Duration) {
        self.state().save_after = Some(Instant::now() + wait);
    }

    pub fn give_up_saving(&self, sequence: u64) {
        let mut state = self.state();
        state.given_up = state.sequence == sequence;
    }

    pub fn can_forget(&self, idle: Duration) -> bool {
        let state = self.state();
        let idle = if state.variables.is_empty() { Duration::ZERO } else { idle };
        (state.unsaved_since.is_none() || state.given_up) && state.left.is_some_and(|left| left.elapsed() >= idle)
    }

    pub fn is_played(&self) -> bool {
        !self.state().clients.is_empty()
    }

    pub fn last_used(&self) -> SystemTime {
        let state = self.state();
        if state.clients.is_empty() { state.last_used } else { SystemTime::now() }
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        for variable in &self.state().variables {
            self.shares.give_back(variable.owner, variable.cost());
        }
        self.shares.give_back(self.owner, ROOM_OVERHEAD);
    }
}

impl State {
    fn insert(&mut self, variable: Variable) {
        self.index.insert(variable.name.clone(), self.variables.len());
        self.variables.push(variable);
    }

    fn part(&self, after: u64, skipped: Option<u64>) -> (Part, u64) {
        let wanted = |variable: &&Variable| variable.sequence > after && Some(variable.writer) != skipped;
        let mut changed: Vec<&Variable> = self.variables.iter().filter(wanted).collect();
        changed.sort_unstable_by_key(|variable| variable.sequence);
        let mut size = 0;
        let fits = |variable: &&&Variable| {
            size += variable.size();
            size == variable.size() || size <= MAX_FRAME_OUT
        };
        let taken = changed.iter().take_while(fits).count();
        let is_last = taken == changed.len();
        let seen = if is_last { self.sequence } else { changed[taken - 1].sequence };
        let lines = changed[..taken].iter().map(|variable| variable.line.clone()).collect();
        (Part { frame: (taken > 0).then(|| Frame::new(lines)), is_last }, seen)
    }

    fn drop_oldest(&mut self, shares: &Shares) {
        let Some(at) = (0..self.variables.len()).min_by_key(|at| self.variables[*at].sequence) else { return };
        let gone = self.variables.swap_remove(at);
        self.bytes -= gone.size();
        shares.give_back(gone.owner, gone.cost());
        self.index.remove(&gone.name);
        if let Some(moved) = self.variables.get(at) {
            self.index.insert(moved.name.clone(), at);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::limits::Addresses;

    const LIMITS: RoomLimits = RoomLimits { clients: 5, variables: 128, bytes: 1 << 20, stored_per_address: 20 << 20 };
    const HOME: IpAddr = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);

    fn room_with(shares: &Arc<Shares>, saved: Values) -> Room {
        Room::new("p1".into(), saved, true, LIMITS, shares.clone(), HOME).unwrap()
    }

    fn room() -> Room {
        room_with(&Arc::new(Shares::new(100 << 20)), vec![("☁ a".into(), "\"1\"".into())])
    }

    fn client(id: u64) -> Arc<Client> {
        let place = Arc::new(Arc::new(Addresses::default()).enter(HOME, 100, 100).unwrap());
        let about = About {
            username: "ab".into(),
            address: None,
            user_agent: String::new(),
            origin: String::new(),
            packs: false,
        };
        Arc::new(Client::new(id, place, about))
    }

    fn catch_up(room: &Room, client: &Client, flush: &Flush) -> String {
        if !Room::has_missed(client, flush) {
            return String::new();
        }
        if room.shared_part(client, flush) {
            return joined(&flush.frames);
        }
        joined(&all_parts(room, client))
    }

    fn all_parts(room: &Room, client: &Client) -> Vec<Arc<Frame>> {
        let mut frames = Vec::new();
        loop {
            let part = room.own_part(client);
            frames.extend(part.frame.map(Arc::new));
            if part.is_last {
                return frames;
            }
        }
    }

    fn write(room: &Room, client: &Client, name: &str, value: &str) -> Written {
        room.write(client, name, value).0
    }

    fn line(name: &str, value: &str) -> String {
        format!("{{\"method\":\"set\",\"name\":\"{name}\",\"value\":{value}}}")
    }

    fn joined(frames: &[Arc<Frame>]) -> String {
        frames.iter().map(|frame| frame.text()).collect::<Vec<_>>().join("|")
    }

    #[test]
    fn a_refused_save_does_not_cancel_a_newer_change() {
        let (room, player) = (room(), client(1));
        write(&room, &player, "☁ a", "2");
        let (refused, _) = room.snapshot().unwrap();
        write(&room, &player, "☁ a", "3");
        room.give_up_saving(refused);
        assert!(room.save_due(Duration::ZERO, Duration::ZERO));
        room.give_up_saving(room.snapshot().unwrap().0);
        assert!(!room.save_due(Duration::ZERO, Duration::ZERO));
    }

    #[test]
    fn a_writer_does_not_hear_its_own_value() {
        let room = room();
        let (first, second, third) = (client(1), client(2), client(3));
        let mut updates = room.join(&first).unwrap();
        assert_eq!(joined(&all_parts(&room, &first)), line("☁ a", "\"1\""));
        for client in [&second, &third] {
            room.join(client).unwrap();
            all_parts(&room, client);
        }
        assert_eq!(write(&room, &first, "☁ a", "2"), Written::StartFlushing);
        assert_eq!(write(&room, &second, "☁ b", "3"), Written::Quiet);
        assert_eq!(room.flush().unwrap().clients, 3);
        let flush = updates.borrow_and_update().clone();
        assert_eq!(catch_up(&room, &first, &flush), line("☁ b", "3"));
        assert_eq!(catch_up(&room, &second, &flush), line("☁ a", "2"));
        assert_eq!(catch_up(&room, &third, &flush), line("☁ a", "2") + "\n" + &line("☁ b", "3"));
        assert_eq!(catch_up(&room, &third, &flush), "");
        assert!(room.flush().is_none());
        assert_eq!(write(&room, &first, "☁ a", "4"), Written::StartFlushing);
    }

    #[test]
    fn a_slow_reader_gets_only_the_newest_value() {
        let room = room();
        let (writer, reader) = (client(1), client(2));
        room.join(&writer).unwrap();
        let mut updates = room.join(&reader).unwrap();
        for value in 0..50 {
            write(&room, &writer, "☁ a", &value.to_string());
            room.flush();
        }
        let flush = updates.borrow_and_update().clone();
        assert_eq!(catch_up(&room, &reader, &flush), line("☁ a", "49"));
    }

    #[test]
    fn a_room_stays_within_its_limits_and_its_file_size_is_exact() {
        let shares = Arc::new(Shares::new(100 << 20));
        let room = room_with(&shares, vec![("☁ a".into(), "1".into())]);
        let writer = client(1);
        for at in 0..133 {
            assert_eq!(room.write(&writer, &format!("☁ v{at}"), "1").1, usize::from(at >= 127));
        }
        assert_eq!(room.state().variables.len(), 128);
        assert!(!room.state().index.contains_key("☁ a"));
        let large = "9".repeat(100_000);
        let ignored = (20..40).filter(|at| write(&room, &writer, &format!("☁ v{at}"), &large) == Written::Ignored);
        assert_eq!(ignored.count(), 10);
        write(&room, &writer, "☁ v20", "1");
        let (_, text) = room.snapshot().unwrap();
        assert_eq!(text.len(), room.state().bytes);
        assert!(shares.used() > text.len());
        drop(room);
        assert_eq!(shares.used(), 0);
    }

    #[test]
    fn values_stop_growing_when_memory_is_full() {
        let shares = Arc::new(Shares::new(12_000));
        let room = room_with(&shares, vec![]);
        let long = |digit: &str| digit.repeat(700);
        assert_eq!(write(&room, &client(1), "☁ a", &long("1")), Written::StartFlushing);
        assert_eq!(write(&room, &client(1), "☁ b", &long("1")), Written::Ignored);
        assert_eq!(write(&room, &client(1), "☁ a", &long("2")), Written::Quiet);
        assert_eq!(write(&room, &client(1), "☁ a", "3"), Written::Quiet);
        assert_eq!(write(&room, &client(1), "☁ b", "3"), Written::Quiet);
    }

    #[test]
    fn values_that_were_refused_do_not_count_as_saved() {
        let shares = Arc::new(Shares::new(12_000));
        let room = room_with(&shares, vec![]);
        let writer = client(1);
        for _ in 0..1000 {
            assert_eq!(write(&room, &writer, "☁ a", &"1".repeat(50_000)), Written::Ignored);
        }
        assert!(writer.place.may_store(20 << 20, 20 << 20));
    }

    #[test]
    fn a_late_flush_never_undoes_a_players_own_newer_value() {
        let room = room();
        let (a, b) = (client(1), client(2));
        let mut updates = room.join(&a).unwrap();
        room.join(&b).unwrap();
        all_parts(&room, &a);
        write(&room, &b, "☁ a", "2");
        room.flush();
        let flush = updates.borrow_and_update().clone();
        write(&room, &a, "☁ a", "3");
        assert_eq!(catch_up(&room, &a, &flush), "");
    }

    #[test]
    fn nothing_is_written_after_the_last_save() {
        let room = room();
        room.seal();
        assert_eq!(write(&room, &client(1), "☁ a", "2"), Written::Ignored);
    }

    #[test]
    fn a_project_without_values_is_forgotten_at_once() {
        let shares = Arc::new(Shares::new(100 << 20));
        assert!(room_with(&shares, vec![]).can_forget(Duration::from_secs(60)));
        assert!(!room().can_forget(Duration::from_secs(60)));
    }

    #[test]
    fn large_changes_are_split_between_variables() {
        let room = room();
        let (writer, reader) = (client(1), client(2));
        for name in ["☁ a", "☁ b", "☁ c"] {
            write(&room, &writer, name, &"9".repeat(90_000));
        }
        room.join(&reader).unwrap();
        let frames = all_parts(&room, &reader);
        assert_eq!(frames.len(), 3);
        assert!(frames.iter().all(|frame| frame.length() <= MAX_FRAME_OUT));
    }

    #[test]
    fn a_change_during_a_save_is_still_unsaved() {
        let room = room();
        let writer = client(1);
        assert!(!room.save_due(Duration::ZERO, Duration::ZERO));
        write(&room, &writer, "☁ a", "2");
        let (sequence, _) = room.snapshot().unwrap();
        write(&room, &writer, "☁ a", "3");
        room.saved(sequence);
        assert!(room.save_due(Duration::ZERO, Duration::ZERO));
        assert!(!room.can_forget(Duration::ZERO));
        let (sequence, text) = room.snapshot().unwrap();
        assert!(text.ends_with(&(line("☁ a", "3") + "\n")));
        room.saved(sequence);
        assert!(room.can_forget(Duration::ZERO) && !room.can_forget(Duration::from_secs(5)));
        write(&room, &writer, "☁ a", "4");
        room.save_later(Duration::from_secs(5));
        assert!(!room.save_due(Duration::ZERO, Duration::ZERO) && !room.can_forget(Duration::ZERO));
    }
}
