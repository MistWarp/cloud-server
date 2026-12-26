mod common;

use cloud_server::config::Config;
use cloud_server::server::Server;
use common::{Client, Folder, config, set_line};
use futures_util::SinkExt;
use futures_util::future::join_all;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

const SETTLE: Duration = Duration::from_millis(260);
const PORT: u16 = 9180;

struct Droplet(Child);

impl Drop for Droplet {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Droplet {
    async fn start(port: u16, data: Option<&Path>) -> (Self, SocketAddr) {
        let program = std::env::var("DROPLET").expect("set DROPLET to a Droplet program");
        let mut command = Command::new(program);
        command.env_clear().env("PORT", port.to_string()).env("LOG_LEVEL", "error").stdout(Stdio::null());
        if let Some(data) = data {
            command.env("DATA_DIRECTORY", data);
        }
        let droplet = Self(command.spawn().unwrap());
        let address = SocketAddr::from(([127, 0, 0, 1], port));
        for _ in 0..200 {
            if TcpStream::connect(address).await.is_ok() {
                return (droplet, address);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("Droplet did not start");
    }

    async fn stop(mut self) {
        Command::new("kill").arg(self.0.id().to_string()).status().unwrap();
        while self.0.try_wait().unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

#[derive(Clone, Debug)]
struct Step {
    seat: usize,
    text: String,
}

type Heard = Vec<BTreeMap<usize, Vec<String>>>;

async fn gather(client: &mut Client, wait: Duration) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    let deadline = tokio::time::Instant::now() + wait;
    while let Ok(message) = timeout(deadline - tokio::time::Instant::now(), client.next(common::SOON)).await {
        match message {
            Some(Message::Text(text)) => {
                for line in text.split('\n') {
                    let subject = line.split(",\"value\":").next();
                    lines.retain(|other| other.split(",\"value\":").next() != subject);
                    lines.push(line.into());
                }
            }
            Some(Message::Close(frame)) => {
                lines.push(format!("closed {:?}", frame.map(|frame| u16::from(frame.code))));
                break;
            }
            Some(other) => lines.push(format!("{other:?}")),
            None => {
                lines.push("ended".into());
                break;
            }
        }
    }
    lines
}

async fn play(address: SocketAddr, seats: usize, steps: &[Step]) -> Heard {
    let mut clients: Vec<Option<Client>> = Vec::new();
    for seat in 0..seats {
        clients.push(Some(Client::open(address, &format!("seat{seat}")).await));
    }
    let mut heard = Vec::new();
    for step in steps {
        if clients[step.seat].is_none() {
            clients[step.seat] = Some(Client::open(address, "again").await);
        }
        let _ = clients[step.seat].as_mut().unwrap().socket.send(Message::text(&step.text)).await;
        let all = join_all(clients.iter_mut().enumerate().map(async |(seat, slot)| {
            let lines = gather(slot.as_mut()?, SETTLE).await;
            if lines.last().is_some_and(|line| line.starts_with("closed") || line == "ended") {
                *slot = None;
            }
            (!lines.is_empty()).then_some((seat, lines))
        }))
        .await;
        heard.push(all.into_iter().flatten().collect());
    }
    heard
}

struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) as usize % limit
    }

    fn pick<'a>(&mut self, options: &[&'a str]) -> &'a str {
        options[self.below(options.len())]
    }
}

const NAMES: &[&str] = &[
    "\"☁ a\"",
    "\"☁ b\"",
    "\"☁ c\"",
    "\"☁ c\"",
    "\":cloud: d\"",
    "\"\\u2601 a\"",
    "\"☁ é\\\"\\\\/\"",
    "\"☁ \\u0001\"",
    "\"☁ \\u2028<>&\"",
    "\"☁ 😀\"",
    "\"☁ \\ud83d\\ude00\"",
    "\"☁  \"",
    "\"☁ \\u007f\"",
    "\"☁ \\b\\f\\n\\r\\t\"",
];
const BAD_NAMES: &[&str] = &["\"a\"", "\"☁\"", "\"☁ \"", "\"\"", "5", "null", "true", "[]", "\"☁a\""];
const VALUES: &[&str] = &[
    "\"1\"",
    "\"0\"",
    "\"-1\"",
    "\"\"",
    "\"007\"",
    "\"1.5\"",
    "\".5\"",
    "\"5.\"",
    "\"-.5\"",
    "\"\\u0031\"",
    "1",
    "0",
    "-0",
    "-0.0",
    "1.0",
    "1.50",
    "1e3",
    "1E+3",
    "1e21",
    "1e22",
    "1e-6",
    "1e-7",
    "123456789012345678901234567890",
    "0.1",
    "0.30000000000000004",
    "5e-324",
    "1.7976931348623157e308",
    "-12.75e-3",
    "\"99999999999999999999999\"",
];
const BAD_VALUES: &[&str] = &[
    "\"a\"",
    "\"1a\"",
    "\"-\"",
    "\".\"",
    "\"-.\"",
    "\"1.2.3\"",
    "\"1e5\"",
    "\" 1\"",
    "\"1 \"",
    "\"+1\"",
    "\"--1\"",
    "true",
    "false",
    "null",
    "[]",
    "{}",
    "[1]",
    "{\"a\":1}",
    "1e999",
    "-1e999",
    "\"Infinity\"",
    "\"١\"",
    "\"\\u0000\"",
];
const BROKEN: &[&str] = &[
    "",
    " ",
    "\n",
    "null",
    "[]",
    "5",
    "{}",
    "{",
    "}",
    "{\"method\"}",
    "{\"method\":\"set\",}",
    "{'method':'set'}",
    "{\"method\":\"SET\"}",
    "{\"method\":5}",
    "\u{feff}{\"method\":\"delete\"}",
    "{\"method\":\"delete\"} x",
    "{\"method\":\"delete\"}{\"method\":\"delete\"}",
    "{\"method\":\"set\",\"name\":\"☁ a\",\"value\":01}",
    "{\"method\":\"set\",\"name\":\"☁ a\",\"value\":+1}",
    "{\"method\":\"set\",\"name\":\"☁ a\",\"value\":.5}",
    "{\"method\":\"set\",\"name\":\"☁ a\",\"value\":NaN}",
    "{\"method\":\"set\",\"name\":\"☁ a\tb\",\"value\":\"1\"}",
    "{\"method\":\"set\",\"name\":\"☁ \\x\",\"value\":\"1\"}",
    "{\"method\":\"set\",\"name\":\"☁ a\",\"value\":1.}",
    "{\"method\":\"set\",\"value\":\"1\"}",
];
const HARMLESS: &[&str] = &[
    "{\"method\":\"delete\",\"name\":\"☁ a\"}",
    "{\"method\":\"rename\",\"name\":\"☁ a\",\"new_name\":\"☁ z\"}",
    "{\"method\":\"rename\"}",
    "{\"method\":\"delete\",\"extra\":{\"a\":[1,2,{\"b\":null}]}}",
    "{ \"method\" : \"delete\" }\n",
    "\n\n{\"method\":\"delete\"}\n",
    "{\"\\u006dethod\":\"delete\"}",
    "{\"method\":\"set\",\"name\":\"☁ a\"}",
    "{\"METHOD\":\"x\",\"method\":\"delete\"}",
];

fn set(random: &mut Random) -> String {
    let method = random.pick(&["set", "set", "set", "create"]);
    let name = random.pick(NAMES);
    let value = if random.below(4) == 0 { random.pick(BAD_VALUES) } else { random.pick(VALUES) };
    match random.below(4) {
        0 => format!(r#"{{"value":{value},"name":{name},"method":"{method}"}}"#),
        1 => {
            format!(r#"{{"method":"{method}","user":"x","project_id":"y","name":"no","name":{name},"value":{value}}}"#)
        }
        _ => format!(r#"{{"method":"{method}","name":{name},"value":{value}}}"#),
    }
}

fn mangled(random: &mut Random) -> String {
    let mut bytes = set(random).into_bytes();
    for _ in 0..=random.below(2) {
        let at = random.below(bytes.len());
        match random.below(3) {
            0 => drop(bytes.remove(at)),
            1 => bytes[at] = b" \"{}[]:,\\0-eut.x"[random.below(16)],
            _ => bytes.insert(at, b" \"{}[]:,\\0-eut.x"[random.below(16)]),
        }
    }
    String::from_utf8_lossy(&bytes).replace('\u{fffd}', "?")
}

fn generated(seed: u64, seats: usize, length: usize) -> Vec<Step> {
    let mut random = Random(seed + 1);
    let hello = |seat: usize| {
        let id = if seed.is_multiple_of(2) { format!("\"p{seed}\"") } else { format!("{}", 1000 + seed) };
        format!(r#"{{"method":"handshake","project_id":{id},"user":"seat{seat}"}}"#)
    };
    let mut steps: Vec<Step> = (0..seats).map(|seat| Step { seat, text: hello(seat) }).collect();
    let mut fresh = vec![false; seats];
    while steps.len() < length {
        let seat = random.below(seats);
        if fresh[seat] {
            fresh[seat] = false;
            steps.push(Step { seat, text: hello(seat) });
            continue;
        }
        let text = match random.below(20) {
            0 | 1 => random.pick(BROKEN).to_owned(),
            2 => format!(r#"{{"method":"set","name":{},"value":"1"}}"#, random.pick(BAD_NAMES)),
            3 => hello(seat),
            4 | 5 => random.pick(HARMLESS).to_owned(),
            6..=8 => mangled(&mut random),
            9..=11 => (0..2 + random.below(5)).map(|_| set(&mut random)).collect::<Vec<_>>().join("\n"),
            _ => set(&mut random),
        };
        fresh[seat] = matches!(text.as_str(), "" | " " | "\n") || text == hello(seat);
        steps.push(Step { seat, text });
    }
    steps
}

fn handshakes() -> Vec<Vec<Step>> {
    let ids = [
        "1",
        "\"2\"",
        "3.0",
        "1.5",
        "1e3",
        "-1",
        "0",
        "\"\"",
        "\" \"",
        "\"a/b\"",
        "\"../x\"",
        "\"é\"",
        "\"\\u0000\"",
        "null",
        "true",
        "[]",
        "{}",
        "1e999",
        "\"P1\"",
        "123456789012345678901234567890",
        "\"1e3\"",
    ];
    let users = [
        "\"ab\"",
        "\"a\"",
        "\"\"",
        "\"player\"",
        "\"Player123\"",
        "\"player1234567890\"",
        "\"has space\"",
        "\"dash-_x\"",
        "\"é\"",
        "\"abcdefghijklmnopqrst\"",
        "\"abcdefghijklmnopqrstu\"",
        "\"abcdefghijklmnopqrstuvwxyz0123\"",
        "5",
        "null",
        "\"a@b\"",
    ];
    let with = |id: &str, user: &str| {
        let hello = format!(r#"{{"method":"handshake","project_id":{id},"user":{user}}}"#);
        vec![
            Step { seat: 0, text: hello.clone() },
            Step { seat: 0, text: set_line("x", "5") },
            Step { seat: 1, text: hello },
        ]
    };
    let mut all: Vec<_> = ids.iter().map(|id| with(id, "\"someone\"")).collect();
    all.extend(users.iter().enumerate().map(|(at, user)| with(&format!("\"user{at}\""), user)));
    let sized = |id: usize, name: usize, value: usize| {
        let hello = format!(r#"{{"method":"handshake","project_id":"{}","user":"ab"}}"#, "7".repeat(id));
        let big = set_line(&"n".repeat(name), &"8".repeat(value));
        vec![Step { seat: 0, text: hello.clone() }, Step { seat: 0, text: big }, Step { seat: 1, text: hello }]
    };
    for (id, name, value) in [
        (998, 1, 1),
        (999, 1, 1),
        (1000, 1, 1),
        (1001, 1, 1),
        (5, 1021, 1),
        (6, 1022, 1),
        (7, 1023, 1),
        (8, 1024, 1),
        (9, 1, 99_999),
        (10, 1, 100_000),
        (11, 1, 100_001),
        (12, 1, 1_048_000),
        (13, 1, 1_100_000),
    ] {
        all.push(sized(id, name, value));
    }
    let hello = Step { seat: 0, text: r#"{"method":"handshake","project_id":"many","user":"ab"}"#.into() };
    let many = |from: usize| {
        (from..from + 65).map(|at| set_line(&format!("v{at}"), &at.to_string())).collect::<Vec<_>>().join("\n")
    };
    let other = Step { seat: 1, ..hello.clone() };
    all.push(vec![hello, Step { seat: 0, text: many(0) }, Step { seat: 0, text: many(65) }, other]);
    all
}

fn recorded() -> Vec<Vec<Step>> {
    let Ok(text) = std::fs::read_to_string("tests/recorded.txt") else { return Vec::new() };
    let steps = text.lines().filter_map(|line| line.split_once(' ')).map(|(seat, text)| {
        let text = text.replace("\\n", "\n");
        Step { seat: seat.parse().unwrap(), text }
    });
    vec![steps.collect()]
}

fn roomy() -> Config {
    Config {
        flush_interval: Duration::from_millis(100),
        max_per_address: 4000,
        joins_per_address_minute: 1 << 30,
        ..config()
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Droplet program in DROPLET"]
async fn both_servers_answer_the_same() {
    let (_droplet, theirs) = Droplet::start(PORT, None).await;
    let server = Server::start(Config { new_rooms_per_address_hour: 1 << 30, ..roomy() }).await.unwrap();
    let length = std::env::var("STEPS").map_or(70, |text| text.parse().unwrap());
    let seeds = std::env::var("SEEDS").map_or(60, |text| text.parse().unwrap());
    let mut scripts = handshakes();
    scripts.extend(recorded());
    scripts.extend((0..seeds).map(|seed| generated(seed, 3, length)));
    let ours = server.address;
    let results = join_all(scripts.into_iter().map(async |steps| {
        let seats = steps.iter().map(|step| step.seat + 1).max().unwrap_or(0);
        let (a, b) = tokio::join!(play(theirs, seats, &steps), play(ours, seats, &steps));
        (steps, a, b)
    }))
    .await;
    let (mut compared, mut different) = (0, 0);
    for (steps, theirs, ours) in results {
        for (at, step) in steps.iter().enumerate() {
            compared += 1;
            if theirs[at] != ours[at] {
                different += 1;
                println!("seat {} sent {:.300}", step.seat, step.text);
                println!(
                    "  Droplet {:.400}\n  ours    {:.400}",
                    format!("{:?}", theirs[at]),
                    format!("{:?}", ours[at])
                );
                break;
            }
        }
    }
    println!("compared {compared} messages, {different} scripts differ");
    assert_eq!(different, 0);
}

async fn raw(address: SocketAddr, request: &[u8], after: &[u8]) -> (String, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request).await.unwrap();
    let mut answer = Vec::new();
    while !answer.ends_with(b"\r\n\r\n") {
        match timeout(Duration::from_secs(2), stream.read_u8()).await {
            Ok(Ok(byte)) => answer.push(byte),
            _ => break,
        }
    }
    let status = String::from_utf8_lossy(&answer).split(' ').nth(1).unwrap_or("none").to_owned();
    let _ = stream.write_all(after).await;
    let mut rest = Vec::new();
    let _ = timeout(Duration::from_millis(1500), stream.read_to_end(&mut rest)).await;
    while rest.first() == Some(&0x89) {
        rest.drain(..2 + usize::from(rest[1]));
    }
    let body = match rest.first() {
        Some(0x88) if rest.len() >= 4 => format!("closed {}", u16::from_be_bytes([rest[2], rest[3]])),
        Some(first) if status == "101" => {
            format!("frame {first:x} {:?}", &rest[1..rest.len().min(2 + usize::from(rest[1]))])
        }
        _ => String::new(),
    };
    (status, body)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Droplet program in DROPLET"]
async fn both_servers_treat_odd_frames_and_requests_the_same() {
    let (_droplet, theirs) = Droplet::start(PORT + 1, None).await;
    let server = Server::start(roomy()).await.unwrap();
    let upgrade = |extra: &str| {
        format!(
            "GET / HTTP/1.1\r\nHost: x\r\nUser-Agent: raw\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n{extra}\r\n"
        )
    };
    let plain = upgrade("");
    let masked = |first: u8, payload: &[u8]| [&[first, 0x80 | payload.len() as u8, 0, 0, 0, 0], payload].concat();
    let frames: Vec<(&str, Vec<u8>)> = vec![
        ("bad json", masked(0x81, b"x")),
        ("empty text", masked(0x81, b"")),
        ("binary before joining", masked(0x82, b"x")),
        ("ping", masked(0x89, b"abc")),
        ("ping with nothing", masked(0x89, b"")),
        ("pong nobody asked for", masked(0x8a, b"abc")),
        ("close 1000", masked(0x88, &1000u16.to_be_bytes())),
        ("close 4321", masked(0x88, &4321u16.to_be_bytes())),
        ("close without a code", masked(0x88, b"")),
        ("close with one byte", masked(0x88, b"x")),
        ("close with a reserved code", masked(0x88, &1005u16.to_be_bytes())),
        ("close with bad text", masked(0x88, b"\x03\xe8\xff")),
        ("unmasked", vec![0x81, 1, b'x']),
        ("reserved bit", masked(0xc1, b"x")),
        ("unknown kind", masked(0x83, b"x")),
        ("continues nothing", masked(0x80, b"x")),
        ("fragmented ping", masked(0x09, b"x")),
        ("text inside a fragment", [masked(0x01, b"x"), masked(0x81, b"y")].concat()),
        ("bad text", masked(0x81, b"\xff\xfe")),
        ("half a character", masked(0x81, b"\xe2\x98")),
        ("ping of 126", [&[0x89, 0xfe, 0, 126, 0, 0, 0, 0][..], &[b'x'; 126]].concat()),
        ("huge length", [&[0x81, 0xff][..], &(1u64 << 40).to_be_bytes(), &[0; 4]].concat()),
        ("negative length", [&[0x81, 0xff][..], &u64::MAX.to_be_bytes(), &[0; 4]].concat()),
    ];
    let mut different = Vec::new();
    for (what, bytes) in &frames {
        let request = plain.as_bytes();
        let (a, b) = tokio::join!(raw(theirs, request, bytes), raw(server.address, request, bytes));
        if a != b {
            different.push(format!("{what}: Droplet {a:?}, ours {b:?}"));
        }
    }
    let requests = [
        ("version 14", plain.replace("Version: 13", "Version: 14")),
        ("no key", plain.replace("Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n", "")),
        ("short key", plain.replace("dGhlIHNhbXBsZSBub25jZQ==", "abc")),
        ("POST", plain.replace("GET /", "POST /")),
        ("another path", plain.replace("GET / ", "GET /anything ")),
        ("another origin", upgrade("Origin: https://example.org\r\n")),
        ("subprotocol", upgrade("Sec-WebSocket-Protocol: chat\r\n")),
        ("big header", upgrade(&format!("X-Big: {}\r\n", "a".repeat(40_000)))),
        ("missing page", "GET /nope HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into()),
        ("home", "GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into()),
        ("stats", "GET /api/stats HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".into()),
        ("noise", "\x16\x03\x01 hello\r\n\r\n".into()),
    ];
    for (what, request) in &requests {
        let bytes = masked(0x81, b"x");
        let (a, b) =
            tokio::join!(raw(theirs, request.as_bytes(), &bytes), raw(server.address, request.as_bytes(), &bytes));
        if a != b {
            different.push(format!("{what}: Droplet {a:?}, ours {b:?}"));
        }
    }
    println!("compared {} odd frames and requests\n{}", frames.len() + requests.len(), different.join("\n"));
    assert!(different.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a Droplet program in DROPLET"]
async fn each_server_reads_what_the_other_saved() {
    let folder = Folder::new();
    let rooms = ["1234567", "p18a5f3cd1e2f3Ab9xZ", "a/b ☁", &"long".repeat(100)];
    let lines = [
        set_line("a", "1"),
        set_line("é\\\"<>&", "-2.5"),
        "{\"method\":\"set\",\"name\":\"☁ n\",\"value\":1e+21}".into(),
    ];
    let fill = async |address: SocketAddr, room: &str, extra: String| {
        let mut client = Client::join(address, "ab", room).await;
        client.say(&[&lines[..], &[extra]].concat().join("\n")).await;
        tokio::time::sleep(SETTLE).await;
        client.leave().await;
    };
    let check = async |address: SocketAddr, room: &str, last: String| {
        let mut client = Client::join(address, "cd", room).await;
        let heard = gather(&mut client, SETTLE).await;
        assert_eq!(heard, [&lines[..], &[last]].concat(), "{room}");
    };
    let (droplet, address) = Droplet::start(PORT + 2, Some(folder.path())).await;
    for room in rooms {
        fill(address, room, set_line("z", "1")).await;
    }
    droplet.stop().await;

    let settings = Config { data: Some(folder.path().into()), ..roomy() };
    let server = Server::start(settings).await.unwrap();
    for room in rooms {
        check(server.address, room, set_line("z", "1")).await;
        fill(server.address, room, set_line("z", "2")).await;
    }
    server.stop().await;
    drop(server);
    tokio::time::sleep(SETTLE).await;

    let (_droplet, address) = Droplet::start(PORT + 2, Some(folder.path())).await;
    for room in rooms {
        check(address, room, set_line("z", "2")).await;
    }
}
