use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);
const DAY: Duration = Duration::from_secs(24 * 3600);
const WIDE: usize = 10;
const FAIR_PART: usize = 4;
const ENTRY_OVERHEAD: usize = 1 << 20;
const JOIN_BYTES_PER_SECOND: f64 = 512.0 * 1024.0;
const JOIN_BYTE_BURST: f64 = 16.0 * 1024.0 * 1024.0;
const LINES_PER_SECOND: f64 = 10_000.0;
const BYTES_PER_SECOND: f64 = 4.0 * 1024.0 * 1024.0;
pub const LONGEST_READ_WAIT: Duration = Duration::from_secs(20);
const SLOWEST: f64 = 1.0 / 16.0;
const ALL_JOINS_BYTES_PER_SECOND: f64 = 1024.0 * 1024.0;

pub fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub async fn rest(wait: Duration) {
    if !wait.is_zero() {
        tokio::time::sleep(wait).await;
    }
}

fn prefix(address: IpAddr, bits: u32) -> IpAddr {
    match address.to_canonical() {
        IpAddr::V6(six) => IpAddr::from((u128::from(six) >> (128 - bits) << (128 - bits)).to_be_bytes()),
        four => four,
    }
}

pub fn network(address: IpAddr) -> IpAddr {
    prefix(address, 48)
}

struct Window {
    since: Instant,
    count: usize,
}

impl Window {
    fn new() -> Self {
        Self { since: Instant::now(), count: 0 }
    }

    fn fits(&mut self, length: Duration, amount: usize, limit: usize) -> bool {
        if self.since.elapsed() >= length {
            *self = Self::new();
        }
        self.count + amount <= limit
    }

    fn take(&mut self, length: Duration, amount: usize, limit: usize) -> bool {
        let fits = self.fits(length, amount, limit);
        if fits {
            self.count += amount;
        }
        fits
    }

    fn matters(&self, length: Duration) -> bool {
        self.count > 0 && self.since.elapsed() < length
    }
}

struct Entry {
    open: usize,
    joins: Window,
    rooms: Window,
    stored: Window,
    caught_up: Allowance,
    lines: Allowance,
    bytes: Allowance,
}

impl Entry {
    fn new() -> Self {
        Self {
            open: 0,
            joins: Window::new(),
            rooms: Window::new(),
            stored: Window::new(),
            caught_up: Allowance::new(JOIN_BYTES_PER_SECOND, JOIN_BYTE_BURST),
            lines: Allowance::new(LINES_PER_SECOND, 4.0 * LINES_PER_SECOND),
            bytes: Allowance::new(BYTES_PER_SECOND, 4.0 * BYTES_PER_SECOND),
        }
    }

    fn is_idle(&self) -> bool {
        self.open == 0
            && !self.joins.matters(MINUTE)
            && !self.rooms.matters(HOUR)
            && !self.stored.matters(if self.stored.count > ENTRY_OVERHEAD { DAY } else { HOUR })
    }
}

#[derive(Default)]
struct Entries {
    homes: HashMap<IpAddr, Entry>,
    networks: HashMap<IpAddr, Entry>,
}

#[derive(Default)]
pub struct Addresses {
    entries: Mutex<Entries>,
}

pub struct Place {
    addresses: Arc<Addresses>,
    home: IpAddr,
    pub network: IpAddr,
}

#[derive(Debug, PartialEq)]
pub enum Refused {
    TooManyOpen,
    TooFast,
}

impl Addresses {
    pub fn enter(self: &Arc<Self>, address: IpAddr, open: usize, joins: usize) -> Result<Place, Refused> {
        let (home, network) = (prefix(address, 64), network(address));
        let mut entries = locked(&self.entries);
        let Entries { homes, networks } = &mut *entries;
        let wide = networks.entry(network).or_insert_with(Entry::new);
        let many = if network.is_ipv6() { WIDE } else { 1 };
        if !wide.joins.fits(MINUTE, 1, joins * many) {
            return Err(Refused::TooFast);
        }
        let entry = homes.entry(home).or_insert_with(Entry::new);
        if !entry.joins.take(MINUTE, 1, joins) {
            return Err(Refused::TooFast);
        }
        if entry.open >= open || wide.open >= open * many {
            return Err(Refused::TooManyOpen);
        }
        wide.joins.count += 1;
        entry.open += 1;
        wide.open += 1;
        Ok(Place { addresses: self.clone(), home, network })
    }

    pub fn forget_idle(&self) {
        let mut entries = locked(&self.entries);
        entries.homes.retain(|_, entry| !entry.is_idle());
        entries.networks.retain(|_, entry| !entry.is_idle());
    }

    pub fn known(&self) -> usize {
        locked(&self.entries).homes.len()
    }
}

impl Place {
    fn wide<T>(&self, act: impl FnOnce(&mut Entry) -> T) -> T {
        act(locked(&self.addresses.entries).networks.entry(self.network).or_insert_with(Entry::new))
    }

    pub fn may_create_room(&self, limit: usize) -> bool {
        let many = if self.network.is_ipv6() { WIDE } else { 1 };
        let mut entries = locked(&self.addresses.entries);
        let Entries { homes, networks } = &mut *entries;
        let (Some(home), Some(network)) = (homes.get_mut(&self.home), networks.get_mut(&self.network)) else {
            return true;
        };
        network.rooms.fits(HOUR, 1, limit * many) && home.rooms.take(HOUR, 1, limit) && {
            network.rooms.count += 1;
            true
        }
    }

    pub fn may_store(&self, bytes: usize, limit: usize) -> bool {
        bytes == 0 || self.wide(|entry| entry.stored.take(DAY, bytes, limit))
    }

    pub fn did_not_store(&self, bytes: usize) {
        self.wide(|entry| entry.stored.count = entry.stored.count.saturating_sub(bytes));
    }

    pub fn wait_to_read(&self, lines: usize, bytes: usize) -> Duration {
        self.wide(|entry| {
            let wait = entry.lines.spend_within(lines, LONGEST_READ_WAIT);
            wait.max(entry.bytes.spend_within(bytes, LONGEST_READ_WAIT))
        })
    }

    pub fn wait_to_catch_up(&self, bytes: usize) -> Duration {
        self.wide(|entry| entry.caught_up.spend(bytes))
    }

    pub fn did_not_catch_up(&self, bytes: usize) {
        self.wide(|entry| entry.caught_up.refund(bytes));
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut entries = locked(&self.addresses.entries);
        let Entries { homes, networks } = &mut *entries;
        for entry in homes.get_mut(&self.home).into_iter().chain(networks.get_mut(&self.network)) {
            entry.open -= 1;
        }
    }
}

#[derive(Default)]
struct Held {
    used: usize,
    by: HashMap<IpAddr, usize>,
}

pub struct Shares {
    limit: usize,
    held: Mutex<Held>,
}

impl Shares {
    pub fn new(limit: usize) -> Self {
        Self { limit, held: Mutex::default() }
    }

    pub fn take(&self, who: IpAddr, bytes: usize) -> bool {
        if bytes == 0 {
            return true;
        }
        let mut held = locked(&self.held);
        let free = self.limit.saturating_sub(held.used);
        let own = held.by.get(&who).copied().unwrap_or(0) + bytes;
        if bytes > free || own > free / FAIR_PART {
            return false;
        }
        held.used += bytes;
        held.by.insert(who, own);
        true
    }

    pub fn give_back(&self, who: IpAddr, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut held = locked(&self.held);
        held.used -= bytes;
        if let Some(own) = held.by.get_mut(&who) {
            *own -= bytes;
            if *own == 0 {
                held.by.remove(&who);
            }
        }
    }

    pub fn used(&self) -> usize {
        locked(&self.held).used
    }

    pub fn is_tight(&self) -> bool {
        self.used() > self.limit / 2
    }

    pub fn hold(self: &Arc<Self>, who: IpAddr) -> Hold {
        Hold { shares: self.clone(), who, bytes: 0 }
    }
}

pub struct Hold {
    shares: Arc<Shares>,
    who: IpAddr,
    bytes: usize,
}

impl Hold {
    pub fn grow(&mut self, bytes: usize) -> bool {
        let taken = self.shares.take(self.who, bytes);
        if taken {
            self.bytes += bytes;
        }
        taken
    }

    pub fn clear(&mut self) {
        self.shares.give_back(self.who, std::mem::take(&mut self.bytes));
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.clear();
    }
}

pub struct Allowance {
    rate: f64,
    burst: f64,
    left: f64,
    at: Instant,
}

impl Allowance {
    pub fn refund(&mut self, amount: usize) {
        self.left = (self.left + amount as f64).min(self.burst);
    }

    pub fn new(rate: f64, burst: f64) -> Self {
        Self { rate, burst, left: burst, at: Instant::now() }
    }

    pub fn spend(&mut self, amount: usize) -> Duration {
        let elapsed = self.at.elapsed().as_secs_f64();
        self.at = Instant::now();
        self.left = (self.left + elapsed * self.rate).min(self.burst) - amount as f64;
        Duration::from_secs_f64((-self.left / self.rate).max(0.0))
    }

    pub fn spend_within(&mut self, amount: usize, longest: Duration) -> Duration {
        let wait = self.spend(amount);
        self.left = self.left.max(-self.rate * longest.as_secs_f64());
        wait.min(longest)
    }
}

pub struct Uplink {
    rate: f64,
    sent: AtomicUsize,
    speed: AtomicU64,
    joins: Mutex<Allowance>,
}

impl Uplink {
    pub fn new(rate: f64) -> Self {
        Self {
            rate,
            sent: AtomicUsize::new(0),
            speed: AtomicU64::new(1f64.to_bits()),
            joins: Mutex::new(Allowance::new(ALL_JOINS_BYTES_PER_SECOND, JOIN_BYTE_BURST)),
        }
    }

    pub fn wait_to_join(&self, bytes: usize) -> Duration {
        locked(&self.joins).spend(bytes)
    }

    pub fn did_not_join(&self, bytes: usize) {
        locked(&self.joins).refund(bytes);
    }

    pub fn sent(&self, bytes: usize) {
        self.sent.fetch_add(bytes, Relaxed);
    }

    pub fn speed(&self) -> f64 {
        f64::from_bits(self.speed.load(Relaxed))
    }

    pub fn adjust(&self, elapsed: Duration) {
        let rate = self.sent.swap(0, Relaxed) as f64 / elapsed.as_secs_f64();
        let wanted = if rate > self.rate { self.speed() * self.rate / rate } else { self.speed() * 1.25 };
        self.speed.store(wanted.clamp(SLOWEST, 1.0).to_bits(), Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn address(text: &str) -> IpAddr {
        text.parse().unwrap()
    }

    #[test]
    fn a_home_network_shares_one_limit() {
        let addresses = Arc::new(Addresses::default());
        let enter = |text: &str| addresses.enter(address(text), 2, 100);
        let first = enter("2001:db8::1").unwrap();
        let _second = enter("2001:db8::2").unwrap();
        assert_eq!(enter("2001:db8::3").err(), Some(Refused::TooManyOpen));
        assert!(enter("2001:db8:0:1::3").is_ok());
        drop(first);
        assert!(enter("2001:db8::3").is_ok());
        let _mapped = (enter("::ffff:192.0.2.1").unwrap(), enter("192.0.2.1").unwrap());
        assert_eq!(enter("192.0.2.1").err(), Some(Refused::TooManyOpen));
    }

    #[test]
    fn many_home_networks_share_a_wider_limit() {
        let addresses = Arc::new(Addresses::default());
        let enter = |at: usize| addresses.enter(address(&format!("2001:db8:0:{at:x}::1")), 2, 100);
        let places: Vec<_> = (0..20).map(|at| enter(at).unwrap()).collect();
        assert_eq!(enter(20).err(), Some(Refused::TooManyOpen));
        drop(places);
        assert!(enter(20).is_ok());
    }

    #[test]
    fn a_refused_home_does_not_use_up_its_neighbours_limit() {
        let addresses = Arc::new(Addresses::default());
        for _ in 0..500 {
            let _ = addresses.enter(address("2001:db8:0:1::1"), 100, 5);
        }
        let place = addresses.enter(address("2001:db8:0:2::1"), 100, 5).unwrap();
        assert!((0..50).filter(|_| place.may_create_room(5)).count() == 5);
        let other = addresses.enter(address("2001:db8:0:3::1"), 100, 5).unwrap();
        assert!(other.may_create_room(5));
    }

    #[test]
    fn joining_new_projects_and_storage_are_counted() {
        let addresses = Arc::new(Addresses::default());
        let place = addresses.enter(address("192.0.2.1"), 10, 2).unwrap();
        drop(addresses.enter(address("192.0.2.1"), 10, 2).unwrap());
        assert_eq!(addresses.enter(address("192.0.2.1"), 10, 2).err(), Some(Refused::TooFast));
        assert!(place.may_create_room(1));
        assert!(!place.may_create_room(1));
        assert!(place.may_store(700, 1000) && !place.may_store(700, 1000) && place.may_store(300, 1000));
        assert_eq!(place.wait_to_catch_up(16 << 20), Duration::ZERO);
        assert!(place.wait_to_catch_up(1 << 20) > Duration::from_millis(1900));
        addresses.forget_idle();
        assert_eq!(addresses.known(), 1);
    }

    #[test]
    fn a_flood_never_slows_its_neighbours_for_longer_than_the_longest_wait() {
        let addresses = Arc::new(Addresses::default());
        let place = addresses.enter(address("192.0.2.1"), 10, 10).unwrap();
        for _ in 0..100 {
            assert!(place.wait_to_read(1_000_000, 1_000_000) <= LONGEST_READ_WAIT);
        }
        let mut entries = locked(&addresses.entries);
        let entry = entries.networks.values_mut().next().unwrap();
        for allowance in [&mut entry.lines, &mut entry.bytes] {
            allowance.at -= LONGEST_READ_WAIT + Duration::from_secs(1);
            assert_eq!(allowance.spend(1), Duration::ZERO);
        }
    }

    #[test]
    fn an_allowance_asks_for_a_pause_only_when_it_runs_out() {
        let mut allowance = Allowance::new(10.0, 5.0);
        assert_eq!(allowance.spend(5), Duration::ZERO);
        let wait = allowance.spend(10);
        assert!(wait > Duration::from_millis(900) && wait <= Duration::from_secs(1), "{wait:?}");
    }

    #[test]
    fn nobody_can_take_what_others_need() {
        let shares = Arc::new(Shares::new(100_000));
        let mut greedy: Vec<Hold> = (0..50).map(|at| shares.hold(address(&format!("192.0.2.{at}")))).collect();
        for _ in 0..200 {
            for hold in &mut greedy {
                hold.grow(500);
            }
        }
        let mut other = shares.hold(address("198.51.100.1"));
        assert!(other.grow(1000), "{} used", shares.used());
        let mut alone = 0;
        greedy.clear();
        let mut one = shares.hold(address("192.0.2.1"));
        while one.grow(500) {
            alone += 500;
        }
        assert!((15_000..=25_000).contains(&alone), "{alone}");
        drop((one, other));
        assert_eq!(shares.used(), 0);
    }

    #[test]
    fn everyone_slows_down_only_while_too_much_is_sent() {
        let uplink = Uplink::new(1000.0);
        uplink.sent(4000);
        uplink.adjust(Duration::from_secs(1));
        assert!((uplink.speed() - 0.25).abs() < 0.001);
        for _ in 0..8 {
            uplink.adjust(Duration::from_secs(1));
        }
        assert!((uplink.speed() - 1.0).abs() < 0.001);
    }
}
