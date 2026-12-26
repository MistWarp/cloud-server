use flate2::{Decompress, FlushDecompress};
use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::time::{interval, sleep, sleep_until};

struct Plan {
    address: String,
    pid: Option<u32>,
    rooms: usize,
    players: usize,
    rate: f64,
    variables: usize,
    digits: usize,
    seconds: u64,
    settle: u64,
    deflate: bool,
    data: String,
    joins: usize,
}

const PROSE: &[u8] = b"the quick brown fox jumps over the lazy dog while player one saves a score and builds another wall near the river ";

fn digits(data: &str, count: usize, random: &mut u64) -> String {
    let mut next = || {
        *random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (*random >> 33) as usize
    };
    let mut out = String::with_capacity(count + 8);
    while out.len() < count {
        match data {
            "text" => {
                let start = next() % PROSE.len();
                for letter in PROSE[start..].iter().take(4 + next() % 9) {
                    out.push_str(&format!("{:02}", (*letter as usize) % 97 + 1));
                }
            }
            "repeat" => out.push_str(if next().is_multiple_of(50) { "17" } else { "00" }),
            _ => out.push(char::from(b'0' + (next() % 10) as u8)),
        }
    }
    out.truncate(count);
    out
}

#[derive(Default)]
struct Totals {
    connected: AtomicU64,
    failed: AtomicU64,
    closed: AtomicU64,
    sent: AtomicU64,
    frames: AtomicU64,
    wire: AtomicU64,
    delays: Mutex<Vec<u32>>,
}

struct Frame {
    opcode: u8,
    deflated: bool,
    payload: Vec<u8>,
}

async fn read_frame(reader: &mut BufReader<OwnedReadHalf>) -> std::io::Result<Frame> {
    let first = reader.read_u8().await?;
    let length = match reader.read_u8().await? {
        126 => reader.read_u16().await? as usize,
        127 => reader.read_u64().await? as usize,
        short => short as usize,
    };
    let mut payload = vec![0; length];
    reader.read_exact(&mut payload).await?;
    Ok(Frame { opcode: first & 15, deflated: first & 0x40 != 0, payload })
}

async fn write_frame(writer: &mut OwnedWriteHalf, opcode: u8, payload: &[u8]) -> std::io::Result<()> {
    let mut frame = vec![0x80 | opcode];
    match payload.len() {
        short @ 0..=125 => frame.push(0x80 | short as u8),
        medium @ 126..=65535 => {
            frame.push(0x80 | 126);
            frame.extend((medium as u16).to_be_bytes());
        }
        long => {
            frame.push(0x80 | 127);
            frame.extend((long as u64).to_be_bytes());
        }
    }
    let mask = [1, 2, 3, 4];
    frame.extend(mask);
    frame.extend(payload.iter().zip(mask.iter().cycle()).map(|(byte, mask)| byte ^ mask));
    writer.write_all(&frame).await
}

fn inflate(payload: &[u8]) -> Vec<u8> {
    let mut input = payload.to_vec();
    input.extend([0, 0, 0xff, 0xff]);
    let mut out = Vec::with_capacity(input.len() * 8 + 1024);
    let mut stream = Decompress::new(false);
    while (stream.total_in() as usize) < input.len() {
        out.reserve(input.len() * 4);
        let start = stream.total_in() as usize;
        if stream.decompress_vec(&input[start..], &mut out, FlushDecompress::Sync).is_err() {
            break;
        }
    }
    out
}

async fn connect(plan: &Plan) -> std::io::Result<(BufReader<OwnedReadHalf>, OwnedWriteHalf)> {
    let mut stream = TcpStream::connect(&plan.address).await?;
    stream.set_nodelay(true)?;
    let extension = if plan.deflate { "Sec-WebSocket-Extensions: permessage-deflate\r\n" } else { "" };
    let from = stream.local_addr()?.port().to_be_bytes();
    let request = format!(
        "GET / HTTP/1.1\r\nHost: {}\r\nUser-Agent: cloud-load\r\nX-Forwarded-For: 10.7.{}.{}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n{extension}\r\n",
        plan.address, from[0], from[1]
    );
    stream.write_all(request.as_bytes()).await?;
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await?);
    }
    if !head.starts_with(b"HTTP/1.1 101") {
        return Err(std::io::Error::other("the server refused the upgrade"));
    }
    let (reader, writer) = stream.into_split();
    Ok((BufReader::with_capacity(1024, reader), writer))
}

async fn player(plan: Arc<Plan>, totals: Arc<Totals>, room: usize, seat: usize, began: Instant, measure: Instant) {
    let result = connect(&plan).await;
    let Ok((mut reader, mut writer)) = result else {
        totals.failed.fetch_add(1, Relaxed);
        return;
    };
    totals.connected.fetch_add(1, Relaxed);
    let hello = format!(r#"{{"method":"handshake","user":"load{seat}","project_id":"load-{room}"}}"#);
    let _ = write_frame(&mut writer, 1, hello.as_bytes()).await;
    let end = measure + Duration::from_secs(plan.seconds);
    let period = Duration::from_secs_f64(if plan.rate > 0.0 { 1.0 / plan.rate } else { 3600.0 });
    let phase = (room * 1009 + seat + 1).wrapping_mul(0x9e37_79b9) % 1000;
    sleep(period.min(Duration::from_secs(3)) * phase as u32 / 1000).await;
    let mut tick = interval(period);
    let name = seat % plan.variables;
    let mut random = phase as u64 + 1;
    let (frames, mut incoming) = tokio::sync::mpsc::channel(64);
    tokio::spawn(async move {
        while let Ok(frame) = read_frame(&mut reader).await {
            if frames.send(frame).await.is_err() {
                return;
            }
        }
    });
    let mut newest: HashMap<Vec<u8>, u64> = HashMap::new();
    loop {
        tokio::select! {
            frame = incoming.recv() => {
                let Some(frame) = frame else {
                    totals.closed.fetch_add(1, Relaxed);
                    return;
                };
                match frame.opcode {
                    9 => { let _ = write_frame(&mut writer, 10, &frame.payload).await; }
                    1 if Instant::now() >= measure => {
                        totals.frames.fetch_add(1, Relaxed);
                        totals.wire.fetch_add(frame.payload.len() as u64 + 4, Relaxed);
                        let now = began.elapsed().as_micros() as u64;
                        let text = if frame.deflated { inflate(&frame.payload) } else { frame.payload };
                        let mut delays = Vec::new();
                        for line in text.split(|byte| *byte == b'\n') {
                            let Some(at) = line.windows(10).position(|part| part == b"\"value\":\"1") else { continue };
                            let digits = line.get(at + 10..at + 21).and_then(|part| std::str::from_utf8(part).ok());
                            let Some(sent) = digits.and_then(|digits| digits.parse::<u64>().ok()) else { continue };
                            if newest.insert(line[..at].to_vec(), sent) != Some(sent) {
                                delays.push(now.saturating_sub(sent) as u32);
                            }
                        }
                        if seat < 40 {
                            totals.delays.lock().expect("no panics").extend(delays);
                        }
                    }
                    _ => {}
                }
            }
            _ = tick.tick(), if plan.rate > 0.0 || seat == 0 => {
                let padding = digits(&plan.data, plan.digits.saturating_sub(12), &mut random);
                let now = began.elapsed().as_micros() as u64;
                let text = format!(
                    "{{\"method\":\"set\",\"user\":\"load{seat}\",\"project_id\":\"load-{room}\",\"name\":\"☁ v{name}\",\"value\":\"1{now:011}{padding}\"}}\n"
                );
                if write_frame(&mut writer, 1, text.as_bytes()).await.is_err() {
                    totals.closed.fetch_add(1, Relaxed);
                    return;
                }
                if Instant::now() >= measure {
                    totals.sent.fetch_add(1, Relaxed);
                }
            }
            () = sleep_until(end.into()) => return,
        }
    }
}

async fn time_to_join(plan: &Plan) -> f64 {
    let began = Instant::now();
    let Ok((mut reader, mut writer)) = connect(plan).await else { return f64::NAN };
    let _ = write_frame(&mut writer, 1, br#"{"method":"handshake","user":"late","project_id":"load-0"}"#).await;
    let mut lines = 0;
    while lines < plan.variables {
        let Ok(frame) = read_frame(&mut reader).await else { return f64::NAN };
        let text = if frame.deflated { inflate(&frame.payload) } else { frame.payload };
        lines += if frame.opcode == 1 { text.split(|byte| *byte == b'\n').count() } else { 0 };
    }
    began.elapsed().as_secs_f64() * 1000.0
}

fn usage(pid: u32) -> (f64, u64) {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).unwrap_or_default();
    let fields: Vec<&str> = stat.rsplit(')').next().unwrap_or_default().split_whitespace().collect();
    let ticks = |at: usize| fields.get(at).and_then(|text| text.parse::<f64>().ok()).unwrap_or(0.0);
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let resident = status.lines().find_map(|line| line.strip_prefix("VmRSS:")).unwrap_or("0");
    let kilobytes = resident.trim().trim_end_matches(" kB").parse().unwrap_or(0);
    ((ticks(11) + ticks(12)) / 100.0, kilobytes)
}

fn plan() -> Option<Plan> {
    let options: HashMap<String, String> =
        std::env::args().skip(1).filter_map(|text| text.split_once('=').map(|(a, b)| (a.into(), b.into()))).collect();
    let number = |name: &str, fallback: f64| options.get(name).map_or(Some(fallback), |text| text.parse().ok());
    let address = options.get("address")?.clone();
    if !(address.starts_with("127.0.0.1:") || address.starts_with("localhost:")) {
        eprintln!("this tool only tests servers on this machine");
        return None;
    }
    Some(Plan {
        address,
        pid: options.get("pid").and_then(|pid| pid.parse().ok()),
        rooms: number("rooms", 1.0)? as usize,
        players: number("players", 50.0)? as usize,
        rate: number("rate", 20.0)?,
        variables: (number("variables", 10.0)? as usize).max(1),
        digits: number("digits", 40.0)? as usize,
        seconds: number("seconds", 15.0)? as u64,
        settle: number("settle", 5.0)? as u64,
        deflate: options.get("deflate").is_some_and(|text| text == "true"),
        data: options.get("data").cloned().unwrap_or_default(),
        joins: number("joins", 0.0)? as usize,
    })
}

#[tokio::main(worker_threads = 3)]
async fn main() -> ExitCode {
    let Some(plan) = plan() else {
        eprintln!(
            "usage: cloud-load address=127.0.0.1:9080 [pid= rooms= players= rate= variables= digits= seconds= settle= deflate=true data=random|text|repeat joins=]"
        );
        return ExitCode::FAILURE;
    };
    let plan = Arc::new(plan);
    let totals = Arc::new(Totals::default());
    let began = Instant::now();
    let measure = began + Duration::from_secs(plan.settle);
    let before = plan.pid.map(usage);
    let mut players = Vec::new();
    for at in 0..plan.rooms * plan.players {
        let (room, seat) = (at / plan.players, at % plan.players);
        players.push(tokio::spawn(player(plan.clone(), totals.clone(), room, seat, began, measure)));
        if at % 50 == 49 {
            sleep(Duration::from_millis(10)).await;
        }
    }
    if began.elapsed() > Duration::from_secs(plan.settle) {
        eprintln!("connecting took longer than the settling time");
    }
    sleep_until(measure.into()).await;
    let start = plan.pid.map(usage);
    sleep(Duration::from_secs(plan.seconds).saturating_sub(Duration::from_millis(200))).await;
    let mut joined = Vec::new();
    for _ in 0..plan.joins {
        joined.push(time_to_join(&plan).await);
    }
    let finish = plan.pid.map(usage);
    let (open, closed) = (totals.connected.load(Relaxed), totals.closed.load(Relaxed));
    for player in players {
        let _ = player.await;
    }
    let mut delays = std::mem::take(&mut *totals.delays.lock().expect("no panics"));
    delays.sort_unstable();
    let at = |part: f64| delays.get(((delays.len() as f64 * part) as usize).min(delays.len().max(1) - 1)).copied();
    let milliseconds = |part: f64| at(part).map_or("-".into(), |micros| format!("{:.1}", f64::from(micros) / 1000.0));
    let seconds = plan.seconds as f64;
    print!(
        "connected={open} failed={} closed={closed} in/s={:.0} frames/s={:.0} out_KB/s={:.0} delay_ms p50={} p95={} p99={}",
        totals.failed.load(Relaxed),
        totals.sent.load(Relaxed) as f64 / seconds,
        totals.frames.load(Relaxed) as f64 / seconds,
        totals.wire.load(Relaxed) as f64 / seconds / 1024.0,
        milliseconds(0.5),
        milliseconds(0.95),
        milliseconds(0.99),
    );
    if let (Some(before), Some(start), Some(finish)) = (before, start, finish) {
        let cpu = (finish.0 - start.0) / (seconds - 0.2) * 100.0;
        print!(" cpu%={cpu:.1} rss_MB={:.1} empty_MB={:.1}", finish.1 as f64 / 1024.0, before.1 as f64 / 1024.0);
    }
    if !joined.is_empty() {
        joined.sort_by(f64::total_cmp);
        print!(" join_ms p50={:.1} max={:.1}", joined[joined.len() / 2], joined[joined.len() - 1]);
    }
    println!();
    ExitCode::SUCCESS
}
