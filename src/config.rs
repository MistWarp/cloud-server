use crate::log::{Level, Log};
use crate::store::StoreLimits;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::time::Duration;

const DAY: u64 = 24 * 60 * 60;

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: SocketAddr,
    pub metrics: Option<SocketAddr>,
    pub admin: Option<SocketAddr>,
    pub trust_proxy: bool,
    pub hide_addresses: bool,
    pub log: Log,
    pub blocklist: Option<PathBuf>,
    pub blocklist_poll: Duration,
    pub data: Option<PathBuf>,
    pub store: StoreLimits,
    pub retention: Duration,
    pub sweep_interval: Duration,
    pub save_interval: Duration,
    pub save_gap: Duration,
    pub save_tick: Duration,
    pub flush_interval: Duration,
    pub ping_interval: Duration,
    pub room_idle: Duration,
    pub max_connections: usize,
    pub max_rooms: usize,
    pub max_per_room: usize,
    pub max_variables: usize,
    pub max_value_bytes: usize,
    pub max_transit_bytes: usize,
    pub stored_per_address: usize,
    pub max_per_address: usize,
    pub joins_per_address_minute: usize,
    pub new_rooms_per_address_hour: usize,
    pub messages_per_second: f64,
    pub message_burst: f64,
    pub bytes_per_second: f64,
    pub byte_burst: f64,
    pub room_egress: f64,
    pub total_egress: f64,
}

pub fn loopback(port: u16) -> SocketAddr {
    (Ipv4Addr::LOCALHOST, port).into()
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen: loopback(9080),
            metrics: None,
            admin: None,
            trust_proxy: false,
            hide_addresses: true,
            log: Log::default(),
            blocklist: None,
            blocklist_poll: Duration::from_secs(2),
            data: None,
            store: StoreLimits::default(),
            retention: Duration::from_secs(30 * DAY),
            sweep_interval: Duration::from_secs(3600),
            save_interval: Duration::from_secs(30),
            save_gap: Duration::from_secs(10),
            save_tick: Duration::from_secs(1),
            flush_interval: Duration::from_millis(100),
            ping_interval: Duration::from_secs(30),
            room_idle: Duration::from_secs(60),
            max_connections: 4000,
            max_rooms: 16384,
            max_per_room: 256,
            max_variables: 128,
            max_value_bytes: 128 << 20,
            max_transit_bytes: 128 << 20,
            stored_per_address: 20 << 20,
            max_per_address: 100,
            joins_per_address_minute: 300,
            new_rooms_per_address_hour: 120,
            messages_per_second: 600.0,
            message_burst: 2400.0,
            bytes_per_second: 512.0 * 1024.0,
            byte_burst: 2048.0 * 1024.0,
            room_egress: 1024.0 * 1024.0,
            total_egress: 3.0 * 1024.0 * 1024.0,
        }
    }
}

fn number(name: &str, fallback: u64, low: u64, high: u64) -> Result<u64, String> {
    let Ok(text) = std::env::var(name) else { return Ok(fallback) };
    if text.is_empty() {
        return Ok(fallback);
    }
    match text.parse() {
        Ok(value) if (low..=high).contains(&value) => Ok(value),
        _ => Err(format!("invalid {name}: {text:?} (use a number from {low} to {high})")),
    }
}

fn flag(name: &str, fallback: bool) -> Result<bool, String> {
    match std::env::var(name).as_deref() {
        Err(_) | Ok("") => Ok(fallback),
        Ok("true") => Ok(true),
        Ok("false") => Ok(false),
        Ok(text) => Err(format!("invalid {name}: {text:?} (use true or false)")),
    }
}

fn port(name: &str) -> Result<Option<SocketAddr>, String> {
    let port = number(name, 0, 1, 65535)?;
    Ok((port != 0).then(|| loopback(port as u16)))
}

fn path(name: &str) -> Option<PathBuf> {
    std::env::var_os(name).filter(|path| !path.is_empty()).map(PathBuf::from)
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let base = Self::default();
        let level = std::env::var("LOG_LEVEL").unwrap_or_default();
        let level = if level.is_empty() {
            Level::Info
        } else {
            Level::parse(&level)
                .ok_or_else(|| format!("invalid LOG_LEVEL: {level:?} (use debug, info, warn, error or off)"))?
        };
        Ok(Self {
            listen: port("PORT")?.unwrap_or(base.listen),
            metrics: port("METRICS_PORT")?,
            admin: port("ADMIN_PORT")?,
            trust_proxy: flag("TRUST_PROXY", false)?,
            hide_addresses: flag("ANONYMIZE_ADDRESSES", true)?,
            log: Log(level),
            blocklist: path("BLOCKLIST_FILE"),
            data: path("DATA_DIRECTORY"),
            store: StoreLimits {
                bytes: number("DATA_MAX_MB", 1024, 1, 1 << 20)? << 20,
                rooms: number("DATA_MAX_ROOMS", 250_000, 1, 1 << 30)? as usize,
                room_bytes: (number("DATA_MAX_ROOM_KB", 1024, 1, 16 << 10)? << 10) as usize,
            },
            retention: Duration::from_secs(number("DATA_RETENTION_DAYS", 30, 1, 36500)? * DAY),
            save_interval: Duration::from_secs(number("SAVE_SECONDS", 30, 1, 3600)?),
            flush_interval: Duration::from_secs_f64(1.0 / number("BUFFER_SENDS", 10, 1, 100)? as f64),
            room_idle: if path("DATA_DIRECTORY").is_some() { base.room_idle } else { Duration::from_secs(3600) },
            max_connections: number("MAX_CONNECTIONS", 4000, 1, 60_000)? as usize,
            max_value_bytes: (number("MAX_VALUES_MB", 128, 1, 1 << 20)? << 20) as usize,
            max_per_address: number("MAX_PER_ADDRESS", 100, 1, 60_000)? as usize,
            joins_per_address_minute: number("JOINS_PER_ADDRESS_MINUTE", 300, 1, 1_000_000)? as usize,
            new_rooms_per_address_hour: number("NEW_PROJECTS_PER_ADDRESS_HOUR", 120, 1, 1_000_000)? as usize,
            stored_per_address: (number("NEW_MB_PER_ADDRESS_DAY", 20, 1, 1 << 20)? << 20) as usize,
            room_egress: (number("PROJECT_KB_PER_SECOND", 1024, 1, 1 << 20)? << 10) as f64,
            total_egress: (number("TOTAL_KB_PER_SECOND", 3072, 1, 1 << 20)? << 10) as f64,
            ..base
        })
    }
}
