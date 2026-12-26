use crate::blocklist::{KINDS, Kind};
use crate::protocol;
use crate::server::Shared;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

#[derive(Default)]
pub struct Counter(AtomicU64);

impl Counter {
    pub fn add(&self, amount: usize) {
        self.0.fetch_add(amount as u64, Relaxed);
    }

    pub fn one(&self) {
        self.add(1);
    }

    pub fn less(&self) {
        self.0.fetch_sub(1, Relaxed);
    }

    pub fn get(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

const CLOCK_TICKS: f64 = 100.0;
const DELAYS: [f64; 10] = [0.025, 0.05, 0.1, 0.15, 0.2, 0.25, 0.5, 1.0, 2.5, 5.0];
const ERROR_CODES: [u16; 4] = [protocol::GENERIC, protocol::USERNAME, protocol::OVERLOADED, protocol::UNAVAILABLE];

#[derive(Default)]
pub struct Metrics {
    pub clients: Counter,
    pub connections: Counter,
    pub refused_insecure: Counter,
    pub refused_no_user_agent: Counter,
    pub refused_address: Counter,
    pub refused_full: Counter,
    errors: [Counter; ERROR_CODES.len()],
    pub protocol_errors: Counter,
    pub no_pong: Counter,
    pub no_handshake: Counter,
    pub slow_clients: Counter,
    pub throttled: Counter,
    pub messages: Counter,
    pub updates: Counter,
    pub ignored_values: Counter,
    pub evicted: Counter,
    pub received_bytes: Counter,
    pub sent_bytes: Counter,
    pub sent_frames: Counter,
    delays: [Counter; DELAYS.len() + 1],
    delay_micros: Counter,
    blocked: [Counter; KINDS.len()],
    pub blocklist_errors: Counter,
    pub rooms_created: Counter,
    pub store_writes: Counter,
    pub store_written_bytes: Counter,
    pub store_loads: Counter,
    pub store_expired: Counter,
    pub store_deleted: Counter,
    pub store_full: Counter,
    pub store_read_errors: Counter,
    pub store_write_errors: Counter,
    pub store_delete_errors: Counter,
    pub store_damaged: Counter,
}

impl Metrics {
    pub fn closed(&self, code: u16) {
        match ERROR_CODES.iter().position(|known| *known == code) {
            Some(at) => self.errors[at].one(),
            None => self.protocol_errors.one(),
        }
    }

    pub fn blocked(&self, kind: Kind) {
        let at = KINDS.iter().position(|known| *known == kind).expect("every kind is listed");
        self.blocked[at].one();
    }

    pub fn sent_after(&self, delay: Duration, sends: usize) {
        let at = DELAYS.iter().position(|limit| delay.as_secs_f64() <= *limit).unwrap_or(DELAYS.len());
        self.delays[at].add(sends);
        self.delay_micros.add(delay.as_micros() as usize * sends);
    }
}

struct Page(String);

impl Page {
    fn head(&mut self, name: &str, kind: &str, help: &str) {
        let _ = write!(self.0, "# HELP {name} {help}\n# TYPE {name} {kind}\n");
    }

    fn gauge(&mut self, name: &str, help: &str, value: f64) {
        self.head(name, "gauge", help);
        let _ = writeln!(self.0, "{name} {value}");
    }

    fn counter(&mut self, name: &str, help: &str, value: u64) {
        self.head(name, "counter", help);
        let _ = writeln!(self.0, "{name} {value}");
    }

    fn labelled(&mut self, name: &str, help: &str, label: &str, values: &[(&str, u64)]) {
        self.head(name, "counter", help);
        for (value, count) in values {
            let _ = writeln!(self.0, "{name}{{{label}=\"{value}\"}} {count}");
        }
    }
}

pub fn render(shared: &Shared) -> String {
    let metrics = &shared.metrics;
    let mut page = Page(String::with_capacity(8192));
    page.gauge("cloud_clients", "Connected clients", metrics.clients.get() as f64);
    page.gauge("cloud_rooms", "Projects in memory", shared.rooms.len() as f64);
    page.gauge("cloud_value_bytes", "Size of the values in memory", shared.values.used() as f64);
    page.gauge("cloud_value_max_bytes", "Limit on values in memory", shared.config.max_value_bytes as f64);
    page.gauge("cloud_transit_bytes", "Unfinished messages and messages being sent", shared.transit.used() as f64);
    page.gauge("cloud_transit_max_bytes", "Limit on those messages", shared.config.max_transit_bytes as f64);
    page.gauge("cloud_send_speed", "Below 1 when all projects together send too much", shared.uplink.speed());
    page.gauge("cloud_addresses", "Addresses being counted", shared.addresses.known() as f64);
    page.counter("cloud_rooms_created_total", "Projects brought into memory", metrics.rooms_created.get());
    page.counter("cloud_connections_total", "Connections", metrics.connections.get());
    page.labelled(
        "cloud_connections_refused_total",
        "Refused connections",
        "reason",
        &[
            ("insecure", metrics.refused_insecure.get()),
            ("no_user_agent", metrics.refused_no_user_agent.get()),
            ("address_limit", metrics.refused_address.get()),
            ("full", metrics.refused_full.get()),
        ],
    );
    let codes = ERROR_CODES.map(|code| code.to_string());
    let mut errors: Vec<(&str, u64)> =
        codes.iter().zip(&metrics.errors).map(|(code, count)| (code.as_str(), count.get())).collect();
    errors.push(("protocol_error", metrics.protocol_errors.get()));
    page.labelled("cloud_errors_total", "Connections closed for a mistake or a limit", "code", &errors);
    page.labelled(
        "cloud_timeouts_total",
        "Timed out connections",
        "reason",
        &[
            ("no pong", metrics.no_pong.get()),
            ("no handshake", metrics.no_handshake.get()),
            ("slow", metrics.slow_clients.get()),
        ],
    );
    page.counter("cloud_messages_total", "Messages received", metrics.messages.get());
    page.counter("cloud_updates_total", "Values changed by players", metrics.updates.get());
    page.counter("cloud_throttled_total", "Times a client was read more slowly", metrics.throttled.get());
    page.counter("cloud_ignored_values_total", "Values ignored", metrics.ignored_values.get());
    page.counter("cloud_evicted_variables_total", "Variables dropped from a full project", metrics.evicted.get());
    page.counter("cloud_received_bytes_total", "Bytes of messages received", metrics.received_bytes.get());
    page.counter("cloud_sent_bytes_total", "Bytes of messages sent", metrics.sent_bytes.get());
    page.counter("cloud_sent_frames_total", "Messages sent", metrics.sent_frames.get());

    let name = "cloud_set_send_delay_seconds";
    page.head(name, "histogram", "Time from the oldest buffered set to the buffer being sent");
    let mut total = 0;
    for (count, limit) in
        metrics.delays.iter().zip(DELAYS.map(|limit| limit.to_string()).iter().chain([&"+Inf".into()]))
    {
        total += count.get();
        let _ = writeln!(page.0, "{name}_bucket{{le=\"{limit}\"}} {total}");
    }
    let seconds = metrics.delay_micros.get() as f64 / 1e6;
    let _ = write!(page.0, "{name}_sum {seconds}\n{name}_count {total}\n");

    if shared.blocklist.is_some() {
        let blocked: Vec<_> =
            KINDS.iter().zip(&metrics.blocked).map(|(kind, count)| (kind.name(), count.get())).collect();
        page.labelled("cloud_blocked_total", "Clients turned away by the blocklist", "kind", &blocked);
        page.counter("cloud_blocklist_errors_total", "Blocklist failures", metrics.blocklist_errors.get());
    }
    if let Some(store) = &shared.store {
        let (rooms, bytes) = store.usage();
        page.gauge("cloud_stored_rooms", "Projects on disk", rooms as f64);
        page.gauge("cloud_stored_bytes", "Size of the projects on disk", bytes as f64);
        page.gauge("cloud_store_max_rooms", "Limit on projects on disk", store.limits.rooms as f64);
        page.gauge("cloud_store_max_bytes", "Limit on the size on disk", store.limits.bytes as f64);
        page.counter("cloud_store_refused_total", "Saves refused by a limit", metrics.store_full.get());
        page.counter("cloud_store_writes_total", "Projects written to disk", metrics.store_writes.get());
        page.counter("cloud_store_written_bytes_total", "Bytes written", metrics.store_written_bytes.get());
        page.counter("cloud_store_loads_total", "Projects read from disk", metrics.store_loads.get());
        page.counter("cloud_store_expired_total", "Unused projects deleted", metrics.store_expired.get());
        page.counter("cloud_store_deleted_total", "Projects deleted by an admin", metrics.store_deleted.get());
        page.counter("cloud_store_damaged_total", "Damaged files found", metrics.store_damaged.get());
        page.labelled(
            "cloud_store_errors_total",
            "Disk operations that failed",
            "op",
            &[
                ("read", metrics.store_read_errors.get()),
                ("write", metrics.store_write_errors.get()),
                ("delete", metrics.store_delete_errors.get()),
            ],
        );
    }
    process(&mut page);
    page.0
}

fn process(page: &mut Page) {
    let read = |path: &str| std::fs::read_to_string(path).unwrap_or_default();
    let status = read("/proc/self/status");
    let resident = status.lines().find_map(|line| line.strip_prefix("VmRSS:")?.trim().strip_suffix(" kB"));
    if let Some(kilobytes) = resident.and_then(|text| text.trim().parse::<f64>().ok()) {
        page.gauge("process_resident_memory_bytes", "Resident memory size in bytes.", kilobytes * 1024.0);
    }
    let stat = read("/proc/self/stat");
    let fields: Vec<&str> = stat.rsplit(')').next().unwrap_or_default().split_whitespace().collect();
    if let Some(ticks) = fields.get(11..13) {
        let ticks: f64 = ticks.iter().filter_map(|text| text.parse::<f64>().ok()).sum();
        page.head("process_cpu_seconds_total", "counter", "Total user and system CPU time spent in seconds.");
        let _ = writeln!(page.0, "process_cpu_seconds_total {}", ticks / CLOCK_TICKS);
    }
    if let Ok(files) = std::fs::read_dir("/proc/self/fd") {
        page.gauge("process_open_fds", "Number of open file descriptors.", files.count() as f64);
    }
}
