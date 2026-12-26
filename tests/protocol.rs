mod common;

use cloud_server::config::Config;
use cloud_server::server::Server;
use common::{Client, QUIET, SOON, config, eventually, get, http, set_line, value_of};
use futures_util::SinkExt;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

#[tokio::test]
async fn players_in_one_project_see_each_other() {
    let server = Server::start(config()).await.unwrap();
    let mut a = Client::join(server.address, "a", "room1").await;
    let mut b = Client::join(server.address, "b", "room1").await;
    let mut other = Client::join(server.address, "other", "room2").await;
    eventually("both joined", || server.shared().rooms.get("room1").is_some_and(|r| r.state().clients.len() == 2))
        .await;
    b.set("warmup", "0").await;
    a.hear(&[set_line("warmup", "0")]).await;
    a.set("x", "123").await;
    b.hear(&[set_line("x", "123")]).await;
    b.set("x", "456").await;
    a.hear(&[set_line("x", "456")]).await;
    a.hear_nothing(QUIET).await;
    b.hear_nothing(Duration::from_millis(1)).await;
    other.hear_nothing(Duration::from_millis(1)).await;

    let mut c = Client::join(server.address, "c", "room1").await;
    c.hear(&[set_line("warmup", "0"), set_line("x", "456")]).await;
    c.say(r#"{"method":"create","name":"☁ y","value":"7"}"#).await;
    a.hear(&[set_line("y", "7")]).await;
    for ignored in [
        r#"{"method":"delete","name":"☁ y"}"#,
        r#"{"method":"rename","name":"☁ y","new_name":"☁ z"}"#,
        r#"{"method":"delete"}"#,
    ] {
        c.say(ignored).await;
    }
    c.set("y", "8").await;
    a.hear(&[set_line("y", "8")]).await;
    assert_eq!(server.shared().metrics.clients.get(), 4);
}

#[tokio::test]
async fn updates_are_grouped_and_a_quiet_room_is_immediate() {
    let server = Server::start(Config { flush_interval: Duration::from_millis(500), ..config() }).await.unwrap();
    let mut a = Client::join(server.address, "a", "1").await;
    let mut b = Client::join(server.address, "b", "1").await;
    eventually("both joined", || server.shared().rooms.get("1").is_some_and(|r| r.state().clients.len() == 2)).await;
    b.set("first", "0").await;
    a.hear(&[set_line("first", "0")]).await;
    let start = Instant::now();
    for value in 0..50 {
        a.set("x", &value.to_string()).await;
        a.set("y", &value.to_string()).await;
    }
    a.set("x", "final").await;
    a.set("first", "1").await;
    b.hear(&[set_line("x", "49"), set_line("y", "49"), set_line("first", "1")]).await;
    assert!(start.elapsed() > Duration::from_millis(250));
    b.hear_nothing(QUIET).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    let start = Instant::now();
    a.set("x", "1").await;
    b.hear(&[set_line("x", "1")]).await;
    assert!(start.elapsed() < Duration::from_millis(250));
}

#[tokio::test]
async fn writers_do_not_hear_themselves() {
    let server = Server::start(Config { flush_interval: Duration::from_millis(500), ..config() }).await.unwrap();
    let mut a = Client::join(server.address, "a", "1").await;
    let mut b = Client::join(server.address, "b", "1").await;
    let mut c = Client::join(server.address, "c", "1").await;
    eventually("all joined", || server.shared().rooms.get("1").is_some_and(|r| r.state().clients.len() == 3)).await;
    c.set("go", "1").await;
    a.hear(&[set_line("go", "1")]).await;
    b.hear(&[set_line("go", "1")]).await;
    for (writer, name, value) in [(0, "ax", "1"), (1, "bx", "2"), (0, "shared", "3")] {
        if writer == 0 { &mut a } else { &mut b }.set(name, value).await;
        eventually(name, || value_of(&server, "1", name).as_deref() == Some(value)).await;
    }
    b.set("shared", "4").await;
    a.hear(&[set_line("bx", "2"), set_line("shared", "4")]).await;
    b.hear(&[set_line("ax", "1")]).await;
    c.hear(&[set_line("ax", "1"), set_line("bx", "2"), set_line("shared", "4")]).await;
    a.hear_nothing(QUIET).await;
}

#[tokio::test]
async fn mistakes_close_with_turbowarps_codes() {
    let server = Server::start(config()).await.unwrap();
    let hello = r#"{"method":"handshake","project_id":"errors","user":"errclient"}"#;
    let long = "e".repeat(1100);
    let long_name = format!(r#"{{"method":"set","name":"☁ {long}","value":"1"}}"#);
    let long_room = format!(r#"{{"method":"handshake","project_id":"{}","user":"a"}}"#, "1".repeat(1000));
    let set = set_line("x", "1");
    let second_bad = format!("{set}\n{{\"method\":\"bogus\"}}");
    let cases: Vec<(u16, Vec<&str>)> = vec![
        (4000, vec!["not json"]),
        (4000, vec![""]),
        (4000, vec!["\n"]),
        (4000, vec!["[]"]),
        (4000, vec!["null"]),
        (4000, vec!["{}"]),
        (4000, vec![r#"{"method":null}"#]),
        (4000, vec![r#"{"Method":"handshake","project_id":"1","user":"a"}"#]),
        (4000, vec![&set]),
        (4000, vec![hello, hello]),
        (4000, vec![hello, r#"{"method":"set","name":"x","value":"1"}"#]),
        (4000, vec![hello, &long_name]),
        (4000, vec![hello, &second_bad]),
        (4004, vec![r#"{"method":"handshake","project_id":{},"user":"errclient"}"#]),
        (4004, vec![r#"{"method":"handshake","project_id":"","user":""}"#]),
        (4004, vec![&long_room]),
        (4002, vec![r#"{"method":"handshake","project_id":"1","user":5}"#]),
        (4002, vec![r#"{"method":"handshake","project_id":"1","user":"has space"}"#]),
    ];
    for (code, messages) in cases {
        let mut client = Client::open(server.address, "errclient").await;
        for message in &messages {
            client.say(message).await;
        }
        assert_eq!(client.closed_with().await, code, "{messages:.100?}");
    }

    let mut a = Client::join(server.address, "a", "fine").await;
    let mut b = Client::join(server.address, "b", "fine").await;
    a.socket.send(Message::binary(vec![1, 2, 3])).await.unwrap();
    a.say(r#"{"method":"set","name":"☁ x","value":"bad value"}"#).await;
    a.say(&format!("  {set}  \n\n")).await;
    b.hear(std::slice::from_ref(&set)).await;
    let mut number = Client::open(server.address, "n1").await;
    number.say(r#"{"method":"handshake","project_id":123,"user":"n1"}"#).await;
    let mut text = Client::join(server.address, "n2", "123").await;
    text.set("x", "5").await;
    number.hear(&[set_line("x", "5")]).await;
    let mut several = Client::open(server.address, "multi").await;
    let (one, two) = (set_line("m1", "1"), set_line("m2", "2"));
    several
        .say(&format!("{{\"method\":\"handshake\",\"project_id\":\"fine\",\"user\":\"multi\"}}\n{one}\n{two}\n"))
        .await;
    several.hear(&[set]).await;
}

#[tokio::test]
async fn rooms_players_and_variables_are_limited() {
    let limits = Config { max_rooms: 2, max_per_room: 2, max_variables: 4, ..config() };
    let server = Server::start(limits).await.unwrap();
    let mut a = Client::join(server.address, "a", "r1").await;
    let mut b = Client::join(server.address, "b", "r1").await;
    eventually("both joined", || server.shared().rooms.get("r1").is_some_and(|r| r.state().clients.len() == 2)).await;
    assert_eq!(Client::join(server.address, "c", "r1").await.closed_with().await, 4003);
    for (name, value) in [("v0", "0"), ("v1", "1"), ("v2", "1"), ("v3", "1"), ("v0", "2"), ("v4", "1")] {
        a.set(name, value).await;
    }
    eventually("v4 is set", || value_of(&server, "r1", "v4").is_some()).await;
    while b.next(QUIET).await.is_some() {}
    b.leave().await;
    eventually("b left", || server.shared().rooms.get("r1").is_some_and(|r| r.state().clients.len() == 1)).await;
    let mut d = Client::join(server.address, "d", "r1").await;
    d.hear(&[set_line("v2", "1"), set_line("v3", "1"), set_line("v0", "2"), set_line("v4", "1")]).await;
    assert_eq!(server.shared().metrics.evicted.get(), 1);
    let _e = Client::join(server.address, "e", "r2").await;
    eventually("r2 exists", || server.shared().rooms.len() == 2).await;
    assert_eq!(Client::join(server.address, "f", "r3").await.closed_with().await, 4003);
}

async fn raw(server: &Server, after: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(server.address).await.unwrap();
    let head = "GET / HTTP/1.1\r\nHost: x\r\nUser-Agent: raw\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
    stream.write_all(head.as_bytes()).await.unwrap();
    let mut answer = Vec::new();
    while !answer.ends_with(b"\r\n\r\n") {
        answer.push(stream.read_u8().await.unwrap());
    }
    let _ = stream.write_all(after).await;
    let mut rest = Vec::new();
    let _ = timeout(SOON, stream.read_to_end(&mut rest)).await;
    rest
}

fn frame(first: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![first, 0x80 | 127];
    out.extend((payload.len() as u64).to_be_bytes());
    out.extend([0, 0, 0, 0]);
    out.extend(payload);
    out
}

fn small(first: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![first, 0x80 | payload.len() as u8, 0, 0, 0, 0];
    out.extend(payload);
    out
}

#[tokio::test]
async fn broken_frames_are_refused() {
    let server = Server::start(config()).await.unwrap();
    let huge = [&[0x81, 0xff][..], &u64::MAX.to_be_bytes(), &[0; 4]].concat();
    let cases = [
        ("too large", frame(0x81, &vec![b'1'; 1024 * 1024 + 1]), 1009),
        ("claims to be huge", huge, 1009),
        ("not UTF-8", small(0x81, b"{\"method\":\"\xff\"}"), 1007),
        ("compressed without asking", small(0xc1, b"x"), 1002),
        ("not masked", vec![0x81, 2, b'{', b'}'], 1002),
        ("unknown kind", small(0x83, b"x"), 1002),
        ("continues nothing", small(0x80, b"x"), 1002),
        ("fragmented ping", small(0x09, b"x"), 1002),
    ];
    for (what, bytes, code) in cases {
        let answer = raw(&server, &bytes).await;
        assert_eq!(answer.first(), Some(&0x88), "{what}: {answer:?}");
        assert_eq!(u16::from_be_bytes([answer[2], answer[3]]), code, "{what}");
    }
    eventually("all gone", || server.shared().metrics.clients.get() == 0).await;
}

#[tokio::test]
async fn many_fragments_make_one_message() {
    let server = Server::start(config()).await.unwrap();
    let mut b = Client::join(server.address, "b", "1").await;
    let hello = r#"{"method":"handshake","project_id":"1","user":"a"}"#;
    let text = set_line("frag", "12345").into_bytes();
    let mut bytes = small(0x81, hello.as_bytes());
    bytes.extend(small(0x01, &text[..10]));
    bytes.extend(small(0x89, b"mid"));
    bytes.extend(small(0x00, &text[10..20]));
    bytes.extend(small(0x80, &text[20..]));
    bytes.extend(small(0x88, &1000u16.to_be_bytes()));
    let answer = raw(&server, &bytes).await;
    assert!(answer.windows(5).any(|part| part == b"\x8a\x03mid"));
    assert!(answer.ends_with(&[0x88, 2, 3, 0xe8]), "{answer:?}");
    b.hear(&[set_line("frag", "12345")]).await;
}

#[tokio::test]
async fn unsafe_or_anonymous_libraries_are_refused() {
    let server = Server::start(config()).await.unwrap();
    let mut nameless = Client::dial(server.address, "nameless", &[]).await;
    assert!(matches!(nameless.next(SOON).await, Some(Message::Text(text)) if text.contains("User-Agent")));
    assert_eq!(nameless.closed_with().await, 4006);
    let headers = [("user-agent", "x"), ("cookie", "scratchsessionsid=abc")];
    let mut leaking = Client::dial(server.address, "leaking", &headers).await;
    assert!(matches!(leaking.next(SOON).await, Some(Message::Text(text)) if text.contains("Scratch password")));
    assert_eq!(leaking.closed_with().await, 4005);
    assert_eq!(server.shared().metrics.clients.get(), 0);
}

#[tokio::test]
async fn silent_connections_are_dropped() {
    let server = Server::start(Config { ping_interval: Duration::from_millis(200), ..config() }).await.unwrap();
    let mut good = Client::join(server.address, "good", "1").await;
    let mut waiting = Client::open(server.address, "waiting").await;
    let _silent = Client::join(server.address, "silent", "1").await;
    assert_eq!(waiting.closed_with().await, 4000);
    good.hear_nothing(Duration::from_millis(1000)).await;
    drop(waiting);
    let metrics = &server.shared().metrics;
    eventually("only one is left", || metrics.clients.get() == 1).await;
    assert_eq!((metrics.no_handshake.get(), metrics.no_pong.get()), (1, 1));
}

#[tokio::test]
async fn a_stuck_reader_does_not_hold_up_the_others() {
    let settings = Config {
        ping_interval: Duration::from_millis(500),
        flush_interval: Duration::from_millis(5),
        bytes_per_second: 1e9,
        byte_burst: 1e9,
        room_egress: 1e9,
        total_egress: 1e9,
        ..config()
    };
    let server = Server::start(settings).await.unwrap();
    let mut writer = Client::join(server.address, "writer", "1").await;
    let mut fast = Client::join(server.address, "fast", "1").await;
    let _stuck = Client::join(server.address, "stuck", "1").await;
    eventually("all joined", || server.shared().rooms.get("1").is_some_and(|r| r.state().clients.len() == 3)).await;
    let padding = "7".repeat(99_000);
    let reader = tokio::spawn(async move {
        let mut heard = 0;
        while let Some(Message::Text(text)) = fast.next(SOON).await {
            heard += 1;
            if text.contains("\"1139") {
                break;
            }
        }
        heard
    });
    for value in 1000..1140 {
        writer.set("big", &format!("{value}{padding}")).await;
        assert!(!matches!(writer.next(Duration::from_millis(2)).await, Some(Message::Text(_) | Message::Close(_))));
    }
    assert!(reader.await.unwrap() > 10);
    let pings = tokio::spawn(async move { while writer.next(SOON).await.is_some() {} });
    eventually("the stuck reader is dropped", || server.shared().metrics.clients.get() <= 2).await;
    pings.abort();
}

#[tokio::test]
async fn everyone_ends_up_with_the_same_values() {
    const ROOMS: usize = 4;
    const PLAYERS: usize = 12;
    let settings = Config { flush_interval: Duration::from_millis(10), ..config() };
    let server = Server::start(settings).await.unwrap();
    let mut players = Vec::new();
    for room in 0..ROOMS {
        for seat in 0..PLAYERS {
            let mut client = Client::join(server.address, &format!("c{room}x{seat}"), &format!("stress{room}")).await;
            players.push(tokio::spawn(async move {
                let mut seen: HashMap<String, String> = HashMap::new();
                let mut random = (room * PLAYERS + seat + 1) as u64;
                for at in 0..300 {
                    random = random.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                    let name = format!("v{}", (random >> 33) % 6);
                    let mut value = format!("1{seat:02}{at:06}");
                    if (random >> 50).is_multiple_of(10) {
                        value += &"5".repeat((random >> 40) as usize % 3000);
                    }
                    client.set(&name, &value).await;
                    seen.insert(name, value);
                    while let Some(message) = client.next(Duration::from_micros(200)).await {
                        note(message, seat, &mut seen);
                    }
                }
                while let Some(message) = client.next(Duration::from_millis(500)).await {
                    note(message, seat, &mut seen);
                }
                (room, seat, seen)
            }));
        }
    }
    for player in players {
        let (room, seat, seen) = player.await.unwrap();
        for (name, value) in seen {
            let kept = value_of(&server, &format!("stress{room}"), &name).unwrap();
            assert!(kept == value || kept.starts_with(&format!("1{seat:02}")), "{name}: {kept:.20} is not {value:.20}");
        }
    }
}

fn note(message: Message, seat: usize, seen: &mut HashMap<String, String>) {
    let Message::Text(text) = message else { panic!("closed early: {message:?}") };
    for line in text.lines() {
        let rest = line.strip_prefix(r#"{"method":"set","name":"☁ "#).unwrap().strip_suffix("\"}").unwrap();
        let (name, value) = rest.split_once(r#"","value":""#).unwrap();
        assert!(!value.starts_with(&format!("1{seat:02}")), "heard itself");
        seen.insert(name.into(), value.into());
    }
}

#[tokio::test]
async fn the_public_page_shows_only_a_count() {
    let server = Server::start(config()).await.unwrap();
    let _a = Client::join(server.address, "a", "1").await;
    let (status, body) = get(server.address, "/api/stats").await;
    assert_eq!(status, 200);
    assert!(body.contains(r#"{"concurrents":1}"#) && body.contains("max-age=10"));
    let (status, body) = get(server.address, "/").await;
    assert!(status == 200 && body.contains("Thomas Weber") && body.contains("x-frame-options: DENY"));
    assert!(get(server.address, "/robots.txt").await.1.contains("Disallow: /"));
    for path in ["/metrics", "/api/rooms", "/api/clients", "/nope"] {
        assert_eq!(get(server.address, path).await.0, 404, "{path}");
    }
    let half = "GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade, close\r\nUpgrade: websocket\r\n\r\n";
    let (status, _) = http(server.address, half).await;
    assert!((400..500).contains(&status), "{status}");
    let (_, metrics) = get(server.metrics.unwrap(), "/metrics").await;
    for wanted in
        ["cloud_clients 1\n", "cloud_rooms 1\n", "cloud_errors_total{code=\"4000\"} 0\n", "process_cpu_seconds_total "]
    {
        assert!(metrics.contains(wanted), "{wanted}: {metrics}");
    }
}

#[tokio::test]
async fn activity_is_totals_worked_out_once_a_second() {
    let server = Server::start(config()).await.unwrap();
    let mut a = Client::join(server.address, "secret-name", "secret-project").await;
    let mut b = Client::join(server.address, "b", "secret-project").await;
    a.say(&set_line("secret-variable", "31415")).await;
    b.hear(&[set_line("secret-variable", "31415")]).await;
    let (status, first) = get(server.address, "/api/activity").await;
    assert_eq!(status, 200);
    for wanted in [r#""players":2"#, r#""projects":1"#, r#""updates":1"#, r#""saved":null"#, "max-age=2"] {
        assert!(first.contains(wanted), "{wanted}: {first}");
    }
    assert!(!first.contains("secret") && !first.contains("31415"), "{first}");
    a.leave().await;
    assert!(get(server.address, "/api/activity").await.1.contains(r#""players":2"#));
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(get(server.address, "/api/activity").await.1.contains(r#""players":1"#));
}

#[tokio::test]
async fn the_home_page_allows_only_its_own_script() {
    let server = Server::start(config()).await.unwrap();
    let (_, page) = get(server.address, "/").await;
    let policy = page.lines().find(|line| line.starts_with("content-security-policy: ")).unwrap();
    assert!(policy.contains("default-src 'none'; script-src 'sha256-") && !policy.contains("unsafe"), "{policy}");
}

#[tokio::test]
async fn reading_pages_never_takes_a_place_from_players() {
    let settings = Config { max_connections: 1, ..config() };
    let server = Server::start(settings).await.unwrap();
    let mut readers = Vec::new();
    for _ in 0..200 {
        let mut reader = TcpStream::connect(server.address).await.unwrap();
        reader.write_all(b"GET /api/activity HTTP/1.1\r\nHost: x\r\n\r\n").await.unwrap();
        readers.push(reader);
    }
    let mut player = Client::join(server.address, "player", "1").await;
    player.set("a", "1").await;
    for mut reader in readers {
        let mut heard = String::new();
        tokio::time::timeout(SOON, reader.read_to_string(&mut heard)).await.unwrap().unwrap();
        assert!(heard.contains("connection: close"), "{heard}");
    }
}
