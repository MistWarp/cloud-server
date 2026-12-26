use crate::activity::Activity;
use crate::blocklist::{BlockError, Blocklist, Kind};
use crate::config::Config;
use crate::limits::{Addresses, Shares, Uplink, locked, rest};
use crate::log::Log;
use crate::metrics::Metrics;
use crate::protocol::{OVERLOADED, SERVER_ERROR, TRY_AGAIN};
use crate::room::{Client, Flush, Room, RoomLimits};
use crate::store::{Loaded, Store};
use crate::{admin, web};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::{OnceCell, Semaphore, watch};
use tokio::task::{JoinHandle, JoinSet, spawn_blocking};
use tokio::time::{MissedTickBehavior, interval, sleep};

const SEND_BUFFER: u32 = 32 * 1024;
const RECEIVE_BUFFER: u32 = 16 * 1024;
const LONGEST_ROOM_WAIT: Duration = Duration::from_secs(60);
const WORTH_WAITING_FIRST: Duration = Duration::from_secs(1);
const LOADS_AT_ONCE: usize = 4;
const SAVES_AT_ONCE: usize = 8;

type Cell = Arc<OnceCell<Arc<Room>>>;

#[derive(Default)]
pub struct Rooms {
    cells: Mutex<HashMap<String, Cell>>,
}

impl Rooms {
    pub fn len(&self) -> usize {
        locked(&self.cells).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn all(&self) -> Vec<Arc<Room>> {
        locked(&self.cells).values().filter_map(|cell| cell.get().cloned()).collect()
    }

    pub fn played(&self) -> usize {
        self.all().iter().filter(|room| room.is_played()).count()
    }

    pub fn get(&self, id: &str) -> Option<Arc<Room>> {
        locked(&self.cells).get(id).and_then(|cell| cell.get().cloned())
    }

    pub fn contains(&self, id: &str) -> bool {
        locked(&self.cells).contains_key(id)
    }
}

pub struct Shared {
    pub config: Config,
    pub log: Log,
    pub metrics: Metrics,
    pub activity: Activity,
    pub blocklist: Option<Blocklist>,
    pub store: Option<Store>,
    pub rooms: Rooms,
    pub values: Arc<Shares>,
    pub transit: Arc<Shares>,
    pub addresses: Arc<Addresses>,
    pub uplink: Uplink,
    pub players: Arc<Semaphore>,
    loads: Semaphore,
    pub next_client: AtomicU64,
    pub stopping: watch::Sender<bool>,
    pub started: SystemTime,
}

#[derive(Debug, PartialEq)]
pub enum DeleteError {
    NoStore,
    NotStored,
    InMemory,
    Failed(String),
}

pub struct Server {
    shared: Arc<Shared>,
    maintenance: Mutex<Option<JoinHandle<()>>>,
    pub address: SocketAddr,
    pub metrics: Option<SocketAddr>,
    pub admin: Option<SocketAddr>,
}

async fn listen(at: Option<SocketAddr>) -> std::io::Result<Option<(TcpListener, SocketAddr)>> {
    let Some(at) = at else { return Ok(None) };
    let bind = || {
        let socket = TcpSocket::new_v4()?;
        socket.set_reuseaddr(true)?;
        socket.set_send_buffer_size(SEND_BUFFER)?;
        socket.set_recv_buffer_size(RECEIVE_BUFFER)?;
        socket.bind(at)?;
        socket.listen(1024)
    };
    let listener =
        bind().map_err(|error| std::io::Error::new(error.kind(), format!("could not listen on {at}: {error}")))?;
    let address = listener.local_addr()?;
    Ok(Some((listener, address)))
}

impl Server {
    pub async fn start(config: Config) -> std::io::Result<Self> {
        let log = config.log;
        let blocklist = match &config.blocklist {
            Some(path) => Some(Blocklist::open(path.clone()).map_err(std::io::Error::other)?),
            None => {
                log.warn(|| "no BLOCKLIST_FILE: no projects or usernames are blocked".into());
                None
            }
        };
        let store = config.data.as_ref().map(|folder| Store::open(folder, config.store, log)).transpose()?;
        if store.is_none() {
            log.warn(|| "no DATA_DIRECTORY: values are lost when the server restarts".into());
        }
        let (listener, address) = listen(Some(config.listen)).await?.expect("an address was given");
        let metrics = listen(config.metrics).await?;
        let admin = listen(config.admin).await?;
        let shared = Arc::new(Shared {
            log,
            metrics: Metrics::default(),
            activity: Activity::default(),
            blocklist,
            store,
            rooms: Rooms::default(),
            values: Arc::new(Shares::new(config.max_value_bytes)),
            transit: Arc::new(Shares::new(config.max_transit_bytes)),
            addresses: Arc::default(),
            players: Arc::new(Semaphore::new(config.max_connections)),
            loads: Semaphore::new(LOADS_AT_ONCE),
            uplink: Uplink::new(config.total_egress),
            next_client: AtomicU64::new(1),
            stopping: watch::Sender::new(false),
            started: SystemTime::now(),
            config,
        });
        tokio::spawn(web::serve(shared.clone(), listener, web::public(shared.clone()), true));
        let server = Self {
            address,
            metrics: metrics.as_ref().map(|(_, address)| *address),
            admin: admin.as_ref().map(|(_, address)| *address),
            shared: shared.clone(),
            maintenance: Mutex::new(Some(tokio::spawn(maintain(shared.clone())))),
        };
        if let Some((listener, _)) = metrics {
            tokio::spawn(web::serve(shared.clone(), listener, web::metrics(shared.clone()), false));
        }
        if let Some((listener, _)) = admin {
            tokio::spawn(web::serve(shared.clone(), listener, admin::router(shared.clone()), false));
        }
        tokio::spawn(pace(shared.clone()));
        if shared.blocklist.is_some() {
            tokio::spawn(watch_blocklist(shared.clone()));
        }
        Ok(server)
    }

    pub fn shared(&self) -> &Arc<Shared> {
        &self.shared
    }

    pub async fn stop(&self) {
        self.shared.stopping.send_replace(true);
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.shared.metrics.clients.get() > 0 && Instant::now() < deadline {
            sleep(Duration::from_millis(10)).await;
        }
        let maintenance = locked(&self.maintenance).take();
        if let Some(maintenance) = maintenance {
            let _ = maintenance.await;
        }
        let mut saving = JoinSet::new();
        for room in self.shared.rooms.all() {
            room.seal();
            if saving.len() >= SAVES_AT_ONCE {
                saving.join_next().await;
            }
            let shared = self.shared.clone();
            saving.spawn(async move {
                shared.save(&room).await;
                if let Some(store) = &shared.store {
                    store.stamp(&room.id, room.last_used());
                }
            });
        }
        while saving.join_next().await.is_some() {}
    }
}

async fn maintain(shared: Arc<Shared>) {
    let mut tick = interval(shared.config.save_tick);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut swept = Instant::now();
    let mut stopping = shared.stopping.subscribe();
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = stopping.wait_for(|stopping| *stopping) => return,
        }
        let mut saving = JoinSet::new();
        for room in shared.rooms.all() {
            if *shared.stopping.borrow() {
                break;
            }
            if room.save_due(shared.config.save_interval, shared.config.save_gap) {
                if saving.len() >= SAVES_AT_ONCE {
                    saving.join_next().await;
                }
                let shared = shared.clone();
                saving.spawn(async move { shared.save(&room).await });
            }
        }
        while saving.join_next().await.is_some() {}
        shared.forget_idle(shared.config.room_idle);
        shared.addresses.forget_idle();
        if swept.elapsed() >= shared.config.sweep_interval {
            swept = Instant::now();
            let shared = shared.clone();
            let _ = spawn_blocking(move || shared.sweep()).await;
        }
    }
}

async fn pace(shared: Arc<Shared>) {
    let mut stopping = shared.stopping.subscribe();
    let mut last = Instant::now();
    loop {
        tokio::select! {
            () = sleep(Duration::from_secs(1)) => {}
            _ = stopping.wait_for(|stopping| *stopping) => return,
        }
        shared.uplink.adjust(last.elapsed());
        last = Instant::now();
        shared.activity.note(shared.metrics.clients.get(), shared.metrics.updates.get());
    }
}

async fn watch_blocklist(shared: Arc<Shared>) {
    let mut problem = String::new();
    loop {
        sleep(shared.config.blocklist_poll).await;
        let reading = shared.clone();
        let result = spawn_blocking(move || reading.blocklist.as_ref().map(Blocklist::reload)).await;
        match result {
            Ok(Some(Ok(changed))) => {
                problem.clear();
                if changed {
                    shared.log.info(|| "the blocklist changed".into());
                    shared.enforce_blocks();
                }
            }
            Ok(Some(Err(error))) if error != problem => {
                shared.metrics.blocklist_errors.one();
                shared.log.error(|| format!("could not read the blocklist, so it stays as it was: {error}"));
                problem = error;
            }
            _ => {}
        }
    }
}

impl Shared {
    async fn save(self: &Arc<Self>, room: &Arc<Room>) {
        let _alone = room.saving.lock().await;
        let (shared, room) = (self.clone(), room.clone());
        if spawn_blocking(move || shared.save_now(&room)).await.is_err() {
            self.log.error(|| "saving a project failed unexpectedly".into());
        }
    }

    fn save_now(&self, room: &Room) {
        let Some((sequence, text)) = room.snapshot() else { return };
        let Some(store) = &self.store else { return room.saved(sequence) };
        if !store.has_space(&room.id, text.len()) {
            if self.metrics.store_full.get().is_multiple_of(100) {
                self.log.warn(|| "the limit on saved projects is reached, so some projects are not saved".into());
            }
            self.metrics.store_full.one();
            return room.give_up_saving(sequence);
        }
        match store.write(&room.id, text.as_bytes()) {
            Ok(()) => {
                self.metrics.store_writes.one();
                self.metrics.store_written_bytes.add(text.len());
                room.saved(sequence);
            }
            Err(error) => {
                if self.metrics.store_write_errors.get().is_multiple_of(100) {
                    self.log.error(|| format!("could not save a project, and will try again: {error}"));
                }
                self.metrics.store_write_errors.one();
                room.save_later(self.config.save_interval);
            }
        }
    }

    fn load(&self, id: &str, client: &Client) -> Result<Arc<Room>, u16> {
        let mut values = Vec::new();
        let mut stored = false;
        if let Some(store) = &self.store
            && store.get(id).is_some()
        {
            let loaded = store.load(id).map_err(|error| {
                self.metrics.store_read_errors.one();
                self.log.error(|| format!("could not read the saved project {id}: {error}"));
                SERVER_ERROR
            })?;
            stored = loaded != Loaded::Missing;
            match loaded {
                Loaded::Missing => {}
                Loaded::Values(found) => values = found,
                Loaded::Damaged(found) => {
                    self.metrics.store_damaged.one();
                    self.log.error(|| format!("the saved project {id} was damaged; a copy is kept as .bad"));
                    values = found;
                }
            }
            self.metrics.store_loads.one();
        }
        let limits = RoomLimits {
            clients: self.config.max_per_room,
            variables: self.config.max_variables,
            bytes: self.config.store.room_bytes,
            stored_per_address: if self.store.is_some() { self.config.stored_per_address } else { usize::MAX },
        };
        let room = Room::new(id.to_owned(), values, stored, limits, self.values.clone(), client.place.network);
        let room = room.ok_or(TRY_AGAIN).inspect_err(|_| self.metrics.refused_full.one())?;
        self.metrics.rooms_created.one();
        Ok(Arc::new(room))
    }

    pub async fn enter(
        self: &Arc<Self>,
        id: &str,
        client: &Arc<Client>,
    ) -> Result<(Arc<Room>, watch::Receiver<Flush>), u16> {
        loop {
            if !self.rooms.contains(id) {
                let known = self.store.as_ref().is_some_and(|store| store.get(id).is_some());
                if !known && !client.place.may_create_room(self.config.new_rooms_per_address_hour) {
                    self.metrics.refused_address.one();
                    return Err(TRY_AGAIN);
                }
            }
            if self.rooms.len() >= self.config.max_rooms && !self.rooms.contains(id) {
                self.forget_idle(Duration::ZERO);
            }
            let cell = {
                let mut cells = locked(&self.rooms.cells);
                if !cells.contains_key(id) && cells.len() >= self.config.max_rooms {
                    self.metrics.refused_full.one();
                    return Err(OVERLOADED);
                }
                cells.entry(id.to_owned()).or_default().clone()
            };
            let loaded = cell
                .get_or_try_init(|| async {
                    let _turn = self.loads.acquire().await.expect("the semaphore stays open");
                    let (shared, id, client) = (self.clone(), id.to_owned(), client.clone());
                    spawn_blocking(move || shared.load(&id, &client)).await.unwrap_or(Err(SERVER_ERROR))
                })
                .await
                .cloned();
            let mut cells = locked(&self.rooms.cells);
            let current = cells.get(id).is_some_and(|entry| Arc::ptr_eq(entry, &cell));
            match loaded {
                Ok(room) if current => {
                    let updates = room.join(client).ok_or(OVERLOADED)?;
                    return Ok((room, updates));
                }
                Ok(_) => {}
                Err(code) => {
                    if current && cell.get().is_none() && Arc::strong_count(&cell) == 2 {
                        cells.remove(id);
                    }
                    return Err(code);
                }
            }
        }
    }

    fn forget_idle(&self, idle: Duration) {
        let idle = if self.values.is_tight() { Duration::ZERO } else { idle };
        let mut gone = Vec::new();
        locked(&self.rooms.cells).retain(|_, cell| {
            let Some(room) = cell.get().filter(|room| room.can_forget(idle)) else { return true };
            if let Some(store) = &self.store {
                store.mark_active(&room.id, room.last_used());
            }
            gone.push(room.clone());
            false
        });
        if let Some(store) = &self.store {
            for room in gone {
                store.stamp(&room.id, room.last_used());
            }
        }
    }

    fn sweep(&self) {
        let Some(store) = &self.store else { return };
        let cutoff = SystemTime::now() - self.config.retention;
        let mut removed = 0;
        for id in store.unused_since(cutoff) {
            let cells = locked(&self.rooms.cells);
            if cells.contains_key(&id) || !store.is_unused_since(&id, cutoff) {
                continue;
            }
            match store.remove(&id) {
                Ok(()) => removed += 1,
                Err(error) => {
                    self.metrics.store_delete_errors.one();
                    self.log.error(|| format!("could not delete an unused project: {error}"));
                }
            }
        }
        store.remove_old_damaged(self.config.retention);
        if removed > 0 {
            self.metrics.store_expired.add(removed);
            self.log.info(|| format!("deleted {removed} projects nobody has used recently"));
        }
    }

    pub fn delete_stored(&self, id: &str) -> Result<(), DeleteError> {
        let store = self.store.as_ref().ok_or(DeleteError::NoStore)?;
        let cells = locked(&self.rooms.cells);
        if cells.contains_key(id) {
            return Err(DeleteError::InMemory);
        }
        if store.get(id).is_none() {
            return Err(DeleteError::NotStored);
        }
        store.remove(id).map_err(|error| {
            self.metrics.store_delete_errors.one();
            DeleteError::Failed(error.to_string())
        })?;
        self.metrics.store_deleted.one();
        self.log.info(|| format!("an admin deleted the saved project {id}"));
        Ok(())
    }

    pub fn blocked(&self, room: &str, username: &str) -> Option<u16> {
        let kind = self.blocklist.as_ref()?.current().check(room, username)?;
        self.metrics.blocked(kind);
        Some(kind.close_code())
    }

    pub fn enforce_blocks(&self) {
        let Some(blocklist) = &self.blocklist else { return };
        let blocks = blocklist.current();
        let kinds: Vec<Kind> = self.rooms.all().iter().flat_map(|room| room.kick_blocked(&blocks)).collect();
        for kind in &kinds {
            self.metrics.blocked(*kind);
        }
        if !kinds.is_empty() {
            self.log.info(|| format!("removed {} clients that are now blocked", kinds.len()));
        }
    }

    pub fn set_blocked(&self, kind: Kind, value: &str, reason: &str, blocked: bool) -> Result<(), BlockError> {
        let blocklist =
            self.blocklist.as_ref().ok_or_else(|| BlockError::Failed("no blocklist is configured".into()))?;
        let changed = blocklist.set(kind, value, reason, blocked).inspect_err(|error| {
            if let BlockError::Failed(error) = error {
                self.metrics.blocklist_errors.one();
                self.log.error(|| format!("could not change the blocklist: {error}"));
            }
        })?;
        if changed {
            let verb = if blocked { "blocked" } else { "unblocked" };
            self.log.info(|| format!("{verb} {}: {value}", kind.name().replace('_', " ")));
        }
        self.enforce_blocks();
        Ok(())
    }

    pub fn broadcast(self: &Arc<Self>, room: Arc<Room>) {
        let shared = self.clone();
        tokio::spawn(async move {
            let interval = shared.config.flush_interval;
            let mut packed = 1.0;
            let time_to_send = |bytes: f64| {
                let rate = shared.config.room_egress * shared.uplink.speed();
                Duration::from_secs_f64(bytes / rate).min(LONGEST_ROOM_WAIT)
            };
            loop {
                let unsent = room.unsent_bytes() as f64;
                let expected = time_to_send(unsent * packed);
                let paid = if expected > WORTH_WAITING_FIRST { expected } else { Duration::ZERO };
                rest(paid).await;
                let Some(flushed) = room.flush() else { return };
                shared.metrics.sent_after(flushed.delay, flushed.clients);
                sleep(interval).await;
                let sent = room.sent.swap(0, Relaxed) as f64;
                rest(time_to_send(sent).saturating_sub(interval + paid)).await;
                if unsent > 0.0 {
                    packed = (sent / unsent).clamp(0.05, 1.0);
                }
            }
        });
    }
}
