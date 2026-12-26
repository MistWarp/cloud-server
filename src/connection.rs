use crate::frame::Frame;
use crate::limits::{Allowance, Place};
use crate::protocol::{self, GENERIC, Request, TRY_AGAIN};
use crate::room::{About, Client, Flush, Room, Written};
use crate::server::Shared;
use crate::socket::{Broken, Incoming, Socket};
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task::yield_now;
use tokio::time::{Instant, MissedTickBehavior, interval_at, sleep_until, timeout};

const EXPLAIN_LIMIT: Duration = Duration::from_secs(2);
const LINES_IN_A_ROW: usize = 64;
const LONGEST_JOIN_WAIT: Duration = Duration::from_secs(10);
const SMALL_FRAME: usize = 16 * 1024;

const INSECURE: &str = "The cloud data library you are using is putting your Scratch account at risk by sending us your login token for no reason. Change your Scratch password immediately, then contact the maintainers of that library for further information. This connection is being refused to protect your security.";
const NO_USER_AGENT: &str = "Please provide a valid User-Agent header. If you use a cloud variable library, contact the author to find out how to do that.";

pub struct Visitor {
    pub address: IpAddr,
    pub user_agent: String,
    pub origin: String,
    pub sent_scratch_login: bool,
}

struct Joined {
    room: Arc<Room>,
    client: Arc<Client>,
    updates: watch::Receiver<Flush>,
}

impl Drop for Joined {
    fn drop(&mut self) {
        self.room.leave(&self.client);
    }
}

pub struct Permits {
    pub place: Arc<Place>,
    pub _player: OwnedSemaphorePermit,
    pub _connection: Arc<OwnedSemaphorePermit>,
}

struct Connection {
    shared: Arc<Shared>,
    socket: Socket,
    visitor: Visitor,
    place: Arc<Place>,
    joined: Option<Joined>,
    stopping: watch::Receiver<bool>,
}

struct Counted(Arc<Shared>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.metrics.clients.less();
    }
}

enum End {
    Gone,
    Closed(Option<u16>),
    Failed(u16),
}

impl From<u16> for End {
    fn from(code: u16) -> Self {
        Self::Failed(code)
    }
}

pub async fn serve(shared: Arc<Shared>, mut socket: Socket, visitor: Visitor, permits: Permits) {
    shared.metrics.connections.one();
    let refusal = if visitor.sent_scratch_login {
        shared.metrics.refused_insecure.one();
        Some((INSECURE, protocol::SECURITY))
    } else if visitor.user_agent.is_empty() {
        shared.metrics.refused_no_user_agent.one();
        Some((NO_USER_AGENT, protocol::IDENTIFY))
    } else {
        None
    };
    if let Some((text, code)) = refusal {
        let _ = timeout(EXPLAIN_LIMIT, socket.send_text(text)).await;
        return socket.close(Some(code)).await;
    }
    shared.metrics.clients.add(1);
    let _counted = Counted(shared.clone());
    let stopping = shared.stopping.subscribe();
    let mut connection = Connection { shared, socket, visitor, place: permits.place.clone(), joined: None, stopping };
    let Err(end) = connection.run().await;
    connection.joined = None;
    match end {
        End::Gone => {}
        End::Closed(code) => connection.socket.close(code).await,
        End::Failed(code) => connection.socket.close(Some(code)).await,
    }
}

fn ping() -> [u8; 8] {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_nanos() as u64).to_be_bytes()
}

impl Connection {
    async fn run(&mut self) -> Result<std::convert::Infallible, End> {
        let shared = self.shared.clone();
        let config = &shared.config;
        let mut messages = Allowance::new(config.messages_per_second, config.message_burst);
        let mut bytes = Allowance::new(config.bytes_per_second, config.byte_burst);
        let first = Instant::now() + config.ping_interval;
        let mut pinger = interval_at(first, config.ping_interval);
        pinger.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut waiting_for: Option<[u8; 8]> = None;
        let mut paused: Option<Instant> = None;
        loop {
            tokio::select! {
                incoming = self.socket.receive(), if paused.is_none() => {
                    let (lines, size) = match incoming {
                        Err(Broken::Gone) => return Err(End::Gone),
                        Err(Broken::Refused(code)) => {
                            shared.metrics.protocol_errors.one();
                            return Err(End::Failed(code));
                        }
                        Ok(Incoming::Close(code)) => return Err(End::Closed(code)),
                        Ok(Incoming::Text(text)) => {
                            waiting_for = None;
                            (self.receive(&text).await.inspect_err(|end| self.refuse(end))?, text.len())
                        }
                        Ok(Incoming::Binary(size)) => (1, size),
                        Ok(Incoming::Pong(payload)) => {
                            if waiting_for.is_some_and(|sent| payload[..] == sent) {
                                waiting_for = None;
                            }
                            (1, payload.len())
                        }
                        Ok(Incoming::Ping(payload)) => {
                            timeout(config.ping_interval, self.socket.pong(&payload))
                                .await
                                .map_err(|_| End::Gone)?
                                .map_err(|_| End::Gone)?;
                            (1, payload.len())
                        }
                    };
                    let pause = messages.spend(lines).max(bytes.spend(size));
                    if pause > Duration::ZERO {
                        shared.metrics.throttled.one();
                        paused = Some(Instant::now() + pause);
                    }
                }
                () = sleep_until(paused.unwrap_or(first)), if paused.is_some() => paused = None,
                event = next_event(&mut self.joined) => self.deliver(&event?).await?,
                _ = pinger.tick() => {
                    if self.joined.is_none() {
                        shared.metrics.no_handshake.one();
                        return Err(End::Failed(GENERIC));
                    }
                    if waiting_for.is_some() && paused.is_none() {
                        shared.metrics.no_pong.one();
                        return Err(End::Gone);
                    }
                    if waiting_for.is_none() {
                        let payload = ping();
                        waiting_for = Some(payload);
                        let sent = timeout(config.ping_interval, self.socket.ping(&payload)).await;
                        if !matches!(sent, Ok(Ok(_))) {
                            return Err(End::Gone);
                        }
                    }
                }
                () = stopped(&mut self.stopping) => return Err(End::Failed(protocol::RESTARTING)),
            }
        }
    }

    fn refuse(&self, end: &End) {
        let End::Failed(code) = *end else { return };
        self.shared.metrics.closed(code);
        self.shared.log.debug(|| {
            let address = (!self.shared.config.hide_addresses).then(|| format!(" {}", self.visitor.address));
            let room = self.joined.as_ref().map_or("no project", |joined| &joined.room.id);
            format!("closed a connection with code {code} ({room}{})", address.unwrap_or_default())
        });
    }

    async fn receive(&mut self, text: &str) -> Result<usize, End> {
        self.shared.metrics.received_bytes.add(text.len());
        let mut hold = self.shared.transit.hold(self.place.network);
        if text.len() > SMALL_FRAME && !hold.grow(text.len()) {
            return Err(TRY_AGAIN.into());
        }
        let wait = self.place.wait_to_read(lines(text).count(), text.len());
        self.waited(wait).await;
        if let Some(fields) = protocol::parse_fields(text) {
            self.handle(protocol::interpret(&fields)?).await?;
            self.shared.metrics.messages.one();
            return Ok(1);
        }
        let mut handled = 0usize;
        for line in lines(text) {
            let request = protocol::interpret(&protocol::parse_fields(line).ok_or(GENERIC)?)?;
            self.handle(request).await?;
            handled += 1;
            if handled.is_multiple_of(LINES_IN_A_ROW) {
                yield_now().await;
            }
        }
        self.shared.metrics.messages.add(handled);
        if handled == 0 { Err(GENERIC.into()) } else { Ok(handled) }
    }

    async fn waited(&mut self, wait: Duration) -> bool {
        wait.is_zero() || timeout(wait, stopped(&mut self.stopping)).await.is_err()
    }

    async fn handle(&mut self, request: Request) -> Result<(), End> {
        match (request, &self.joined) {
            (Request::Join { room, user }, None) => self.join(room, user).await,
            (Request::Join { .. }, Some(_)) => Err(GENERIC.into()),
            (Request::Nothing, _) => Ok(()),
            (_, None) => Err(GENERIC.into()),
            (Request::IgnoredValue, Some(_)) => {
                self.shared.metrics.ignored_values.one();
                Ok(())
            }
            (Request::Set { name, value }, Some(joined)) => {
                let (written, evicted) = joined.room.write(&joined.client, &name, &value);
                self.shared.metrics.evicted.add(evicted);
                if !matches!(written, Written::Ignored) {
                    self.shared.metrics.updates.one();
                }
                match written {
                    Written::StartFlushing => self.shared.broadcast(joined.room.clone()),
                    Written::Ignored => self.shared.metrics.ignored_values.one(),
                    Written::Quiet => {}
                }
                Ok(())
            }
        }
    }

    async fn join(&mut self, id: String, username: String) -> Result<(), End> {
        let shared = self.shared.clone();
        if let Some(code) = shared.blocked(&id, &username) {
            return Err(code.into());
        }
        let about = About {
            username,
            address: (!shared.config.hide_addresses).then_some(self.visitor.address),
            user_agent: std::mem::take(&mut self.visitor.user_agent),
            origin: std::mem::take(&mut self.visitor.origin),
            packs: self.socket.packs(),
        };
        let client = Arc::new(Client::new(shared.next_client.fetch_add(1, Relaxed), self.place.clone(), about));
        let (room, updates) = shared.enter(&id, &client).await?;
        self.joined = Some(Joined { room, client: client.clone(), updates });
        if let Some(code) = shared.blocked(&id, &client.username) {
            return Err(code.into());
        }
        self.catch_up(true).await
    }

    async fn deliver(&mut self, flush: &Flush) -> Result<(), End> {
        let joined = self.joined.as_ref().expect("only a joined client hears events");
        if !Room::has_missed(&joined.client, flush) {
            return Ok(());
        }
        if !joined.room.shared_part(&joined.client, flush) {
            return self.catch_up(false).await;
        }
        for frame in flush.frames.iter() {
            self.send(frame, true).await?;
        }
        Ok(())
    }

    async fn catch_up(&mut self, is_joining: bool) -> Result<(), End> {
        loop {
            let joined = self.joined.as_ref().expect("only a joined client catches up");
            if let Some(code) = joined.client.kicked() {
                return Err(code.into());
            }
            let part = joined.room.own_part(&joined.client);
            if let Some(frame) = &part.frame {
                if is_joining {
                    let size = frame.length();
                    let own = self.place.wait_to_catch_up(size);
                    let all = if size > SMALL_FRAME { self.shared.uplink.wait_to_join(size) } else { Duration::ZERO };
                    let wait = own.max(all);
                    if wait > LONGEST_JOIN_WAIT {
                        self.place.did_not_catch_up(size);
                        if size > SMALL_FRAME {
                            self.shared.uplink.did_not_join(size);
                        }
                        return Err(TRY_AGAIN.into());
                    }
                    if !self.waited(wait).await {
                        return Err(protocol::RESTARTING.into());
                    }
                }
                self.send(frame, !is_joining).await?;
            }
            if part.is_last {
                return Ok(());
            }
        }
    }

    async fn send(&mut self, frame: &Frame, counts_for_room: bool) -> Result<(), End> {
        let joined = self.joined.as_ref().expect("only a joined client is sent values");
        let mut hold = self.shared.transit.hold(self.place.network);
        if frame.length() > SMALL_FRAME && !hold.grow(frame.length()) {
            return Err(TRY_AGAIN.into());
        }
        joined.client.sending.store(true, Relaxed);
        let sent = timeout(self.shared.config.ping_interval, self.socket.send(frame)).await;
        joined.client.sending.store(false, Relaxed);
        match sent {
            Ok(Ok(bytes)) => {
                self.shared.metrics.sent_frames.one();
                self.shared.metrics.sent_bytes.add(bytes);
                if counts_for_room {
                    self.shared.uplink.sent(bytes);
                    joined.room.sent.fetch_add(bytes, Relaxed);
                }
                Ok(())
            }
            Ok(Err(_)) => Err(End::Gone),
            Err(_) => {
                self.shared.metrics.slow_clients.one();
                Err(End::Gone)
            }
        }
    }
}

fn lines(text: &str) -> impl Iterator<Item = &str> {
    text.split('\n').filter(|line| !line.trim_ascii().is_empty())
}

async fn next_event(joined: &mut Option<Joined>) -> Result<Flush, u16> {
    let Some(joined) = joined else { return std::future::pending().await };
    loop {
        if let Some(code) = joined.client.kicked() {
            return Err(code);
        }
        tokio::select! {
            changed = joined.updates.changed() => {
                return changed.map(|()| joined.updates.borrow_and_update().clone()).map_err(|_| protocol::SERVER_ERROR);
            }
            () = joined.client.kick.notified() => {}
        }
    }
}

async fn stopped(stopping: &mut watch::Receiver<bool>) {
    let _ = stopping.wait_for(|stopping| *stopping).await;
}
