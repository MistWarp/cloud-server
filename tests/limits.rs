mod common;

use cloud_server::blocklist::Kind;
use cloud_server::config::Config;
use cloud_server::server::Server;
use common::{Client, Folder, QUIET, SOON, config, eventually, get, http, set_line, value_of};
use futures_util::SinkExt;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio_tungstenite::tungstenite::Message;

async fn refused(address: SocketAddr, visitor: &str) -> u16 {
    Client::refused(address, &[("user-agent", "test"), ("cf-connecting-ip", visitor)]).await
}

async fn from(address: SocketAddr, visitor: &str) -> Client {
    Client::dial(address, "ab", &[("user-agent", "test"), ("cf-connecting-ip", visitor)]).await
}

#[tokio::test]
async fn one_address_cannot_take_every_place() {
    let server = Server::start(Config { max_per_address: 2, trust_proxy: true, ..config() }).await.unwrap();
    let _first = from(server.address, "2001:db8::1").await;
    let _second = from(server.address, "2001:db8::2").await;
    eventually("both are counted", || server.shared().metrics.clients.get() == 2).await;
    assert_eq!(refused(server.address, "2001:db8::3").await, 429);
    from(server.address, "2001:db8:0:1::1").await.hear_nothing(QUIET).await;
    assert_eq!(server.shared().metrics.refused_address.get(), 1);
}

#[tokio::test]
async fn forwarded_addresses_are_ignored_unless_the_proxy_is_trusted() {
    let server = Server::start(Config { max_per_address: 1, ..config() }).await.unwrap();
    let _first = from(server.address, "192.0.2.1").await;
    eventually("counted", || server.shared().metrics.clients.get() == 1).await;
    assert_eq!(refused(server.address, "192.0.2.2").await, 429);
}

#[tokio::test]
async fn reconnecting_and_new_projects_are_rationed() {
    let limits = Config { joins_per_address_minute: 4, new_rooms_per_address_hour: 2, trust_proxy: true, ..config() };
    let server = Server::start(limits).await.unwrap();
    let join = async |visitor: &str, room: &str| {
        let mut client = from(server.address, visitor).await;
        client.say(&format!(r#"{{"method":"handshake","project_id":"{room}","user":"ab"}}"#)).await;
        client
    };
    let _one = join("192.0.2.1", "p1").await;
    let _two = join("192.0.2.1", "p2").await;
    eventually("two projects", || server.shared().rooms.len() == 2).await;
    assert_eq!(join("192.0.2.1", "p3").await.closed_with().await, 1013);
    join("192.0.2.1", "p1").await.hear_nothing(QUIET).await;
    assert_eq!(refused(server.address, "192.0.2.1").await, 429);
    join("192.0.2.2", "p3").await.hear_nothing(QUIET).await;
}

#[tokio::test]
async fn a_full_server_asks_players_to_try_again() {
    let server = Server::start(Config { max_connections: 1, ..config() }).await.unwrap();
    let _first = Client::join(server.address, "a", "1").await;
    eventually("counted", || server.shared().metrics.clients.get() == 1).await;
    assert_eq!(Client::refused(server.address, &[("user-agent", "test")]).await, 503);
}

#[tokio::test]
async fn a_flood_is_slowed_and_its_last_value_still_arrives() {
    let limits = Config { messages_per_second: 200.0, message_burst: 50.0, ..config() };
    let server = Server::start(limits).await.unwrap();
    let mut watcher = Client::join(server.address, "watcher", "1").await;
    let mut flood = Client::join(server.address, "flood", "1").await;
    for value in 1..=250 {
        flood.set("x", &value.to_string()).await;
    }
    let started = std::time::Instant::now();
    let mut heard = 0;
    loop {
        let message = watcher.next(SOON).await.expect("values keep arriving").into_text().unwrap();
        heard += 1;
        if message.as_str() == set_line("x", "250") {
            break;
        }
    }
    assert!(started.elapsed() > Duration::from_millis(700), "{:?}", started.elapsed());
    assert!(heard < 60, "{heard}");
    assert!(server.shared().metrics.throttled.get() > 0);
}

#[tokio::test]
async fn blocked_players_and_projects_are_removed() {
    let folder = Folder::new();
    let path = folder.path().join("blocklist.json");
    let settings = Config { blocklist: Some(path.clone()), blocklist_poll: Duration::from_millis(10), ..config() };
    let server = Server::start(settings).await.unwrap();
    let mut a = Client::join(server.address, "alice", "1").await;
    let mut b = Client::join(server.address, "bob", "1").await;
    let mut d = Client::join(server.address, "carol", "2").await;
    a.set("x", "1").await;
    b.hear(&[set_line("x", "1")]).await;
    server.shared().set_blocked(Kind::Username, "bob", "", true).unwrap();
    b.set("x", "9").await;
    assert_eq!(b.closed_with().await, 4002);
    assert_eq!(value_of(&server, "1", "x").as_deref(), Some("1"));
    assert_eq!(Client::join(server.address, "BOB", "1").await.closed_with().await, 4002);

    let mut text: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    text["rooms"]["2"] = serde_json::json!({"added": "2026-01-02T03:04:05Z"});
    std::fs::write(&path, text.to_string()).unwrap();
    assert_eq!(d.closed_with().await, 4004);
    assert_eq!(Client::join(server.address, "carol", "2").await.closed_with().await, 4004);
    let mut e = Client::join(server.address, "erin", "1").await;
    e.hear(&[set_line("x", "1")]).await;
}

async fn post(address: SocketAddr, path: &str, headers: &str, body: &str) -> (u16, String) {
    let length = body.len();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {length}\r\n{headers}\r\n{body}"
    );
    http(address, &request).await
}

#[tokio::test]
async fn the_admin_page_is_private_and_works() {
    let folder = Folder::new();
    let settings = Config {
        blocklist: Some(folder.path().join("blocklist.json")),
        data: Some(folder.path().join("data")),
        room_idle: Duration::from_millis(50),
        trust_proxy: true,
        ..config()
    };
    let server = Server::start(settings).await.unwrap();
    let admin = server.admin.unwrap();
    assert!(admin.ip().is_loopback() && server.metrics.unwrap().ip().is_loopback());
    let mut a = from(server.address, "192.0.2.77").await;
    a.say(r#"{"method":"handshake","project_id":"p1","user":"alice"}"#).await;
    a.set("x", "12").await;
    eventually("x is set", || value_of(&server, "p1", "x").is_some()).await;

    let (status, page) = get(admin, "/").await;
    assert!(status == 200 && page.contains("content-security-policy: default-src 'none'"));
    let (_, rooms) = get(admin, "/api/rooms").await;
    assert!(rooms.contains(r#""id":"p1""#) && rooms.contains(r#""clients":1"#));
    let (_, clients) = get(admin, "/api/clients").await;
    assert!(clients.contains(r#""username":"alice""#) && !clients.contains("192.0.2.77"), "{clients}");
    assert!(get(admin, "/api/room?id=p1").await.1.contains(r#""value":"\"12\"""#));
    assert!(get(admin, "/api/value?room=p1&name=%E2%98%81%20x").await.1.ends_with("\r\n\r\n12"));
    assert_eq!(get(admin, "/api/room?id=nope").await.0, 404);

    for headers in ["Host: cloud.example.org", "Host: localhost\r\nCf-Connecting-Ip: 192.0.2.1"] {
        let request = format!("GET /api/clients HTTP/1.1\r\n{headers}\r\nConnection: close\r\n\r\n");
        assert_eq!(http(admin, &request).await.0, 403, "{headers}");
    }
    let block = r#"{"kind":"username","value":"alice","blocked":true}"#;
    assert_eq!(post(admin, "/api/block", "", block).await.0, 403);
    let foreign = "X-Droplet-Admin: 1\r\nSec-Fetch-Site: cross-site\r\n";
    assert_eq!(post(admin, "/api/block", foreign, block).await.0, 403);
    let own = "X-Droplet-Admin: 1\r\nSec-Fetch-Site: same-origin\r\n";
    assert_eq!(post(admin, "/api/block", own, r#"{"kind":"room_pattern","value":"(","blocked":true}"#).await.0, 400);
    assert_eq!(post(admin, "/api/delete", own, r#"{"id":"p1"}"#).await.0, 409);
    assert_eq!(post(admin, "/api/block", own, block).await.0, 204);
    assert_eq!(a.closed_with().await, 4002);
    assert!(get(admin, "/api/blocks").await.1.contains(r#""value":"alice""#));
    drop(a);

    eventually("p1 leaves memory", || server.shared().rooms.is_empty()).await;
    assert!(get(admin, "/api/room?id=p1").await.1.contains(r#""cold":true"#));
    assert!(get(admin, "/api/stored?sort=bytes&dir=desc").await.1.contains(r#""matched":1"#));
    assert_eq!(post(admin, "/api/delete", own, r#"{"id":"p1"}"#).await.0, 204);
    assert_eq!(post(admin, "/api/delete", own, r#"{"id":"p1"}"#).await.0, 404);
    assert_eq!(get(admin, "/api/room?id=p1").await.0, 404);
}

#[tokio::test]
async fn unfinished_messages_cannot_fill_memory() {
    let server = Server::start(Config { max_transit_bytes: 8 << 20, ..config() }).await.unwrap();
    let mut good = Client::join(server.address, "good", "1").await;
    let mut watcher = Client::join(server.address, "watcher", "1").await;
    let mut started = Vec::new();
    for _ in 0..6 {
        let mut client = Client::open(server.address, "slow").await;
        let mut bytes = vec![0x01, 0x80 | 127];
        bytes.extend(400_000u64.to_be_bytes());
        bytes.resize(bytes.len() + 4 + 399_000, 0);
        let _ = client.socket.get_mut().write_all(&bytes).await;
        started.push(client);
    }
    eventually("some are dropped", || server.shared().metrics.clients.get() <= 4).await;
    assert!(server.shared().transit.used() <= 2 << 20);
    good.set("x", "1").await;
    watcher.hear(&[set_line("x", "1")]).await;
}

#[tokio::test]
async fn an_attacker_cannot_stop_other_players() {
    let folder = Folder::new();
    let settings = Config {
        data: Some(folder.path().into()),
        trust_proxy: true,
        max_value_bytes: 4 << 20,
        max_transit_bytes: 8 << 20,
        total_egress: 2e6,
        room_egress: 1e6,
        max_rooms: 400,
        ..config()
    };
    let server = Server::start(settings).await.unwrap();
    let mut writer = from(server.address, "198.51.100.1").await;
    writer.say(r#"{"method":"handshake","project_id":"mine","user":"ab"}"#).await;
    let mut reader = from(server.address, "198.51.100.2").await;
    reader.say(r#"{"method":"handshake","project_id":"mine","user":"cd"}"#).await;
    let mut greedy = Vec::new();
    for at in 0..12 {
        let mut client = from(server.address, "192.0.2.1").await;
        client.say(&format!(r#"{{"method":"handshake","project_id":"big{at}","user":"ab"}}"#)).await;
        for name in 0..9 {
            client.set(&format!("v{name}"), &"9".repeat(100_000)).await;
        }
        greedy.push(client);
    }
    for _ in 0..80 {
        let mut client = from(server.address, "192.0.2.1").await;
        client.say(r#"{"method":"handshake","project_id":"big0","user":"ab"}"#).await;
        drop(client);
    }
    for at in 0..60 {
        let mut client = from(server.address, "192.0.2.3").await;
        client.say(&format!(r#"{{"method":"handshake","project_id":"empty{at}","user":"ab"}}"#)).await;
        client.leave().await;
    }
    assert!(server.shared().values.used() < 2 << 20, "{}", server.shared().values.used());
    let started = std::time::Instant::now();
    for value in 1..=5 {
        writer.set("x", &format!("{value}{}", "1".repeat(5000))).await;
        reader.hear(&[set_line("x", &format!("{value}{}", "1".repeat(5000)))]).await;
    }
    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    eventually("empty projects are gone", || server.shared().rooms.len() < 20).await;
    let mut newcomer = from(server.address, "198.51.100.3").await;
    newcomer.say(r#"{"method":"handshake","project_id":"new","user":"ab"}"#).await;
    newcomer.set("x", "1").await;
    eventually("the newcomer is kept", || value_of(&server, "new", "x").is_some()).await;
}

#[tokio::test]
async fn cheap_lines_from_one_address_do_not_slow_others() {
    let server = Server::start(Config { trust_proxy: true, ..config() }).await.unwrap();
    let mut writer = from(server.address, "198.51.100.1").await;
    writer.say(r#"{"method":"handshake","project_id":"mine","user":"ab"}"#).await;
    let mut reader = from(server.address, "198.51.100.2").await;
    reader.say(r#"{"method":"handshake","project_id":"mine","user":"cd"}"#).await;
    let lines = "{\"method\":\"delete\"}\n".repeat(50_000);
    let mut greedy = Vec::new();
    for _ in 0..30 {
        let mut client = from(server.address, "192.0.2.1").await;
        client.say(r#"{"method":"handshake","project_id":"other","user":"ab"}"#).await;
        let lines = lines.clone();
        greedy.push(tokio::spawn(async move {
            for _ in 0..3 {
                let _ = client.socket.send(Message::text(lines.as_str())).await;
            }
            client
        }));
    }
    tokio::time::sleep(QUIET).await;
    let started = std::time::Instant::now();
    for value in 1..=10 {
        writer.set("x", &value.to_string()).await;
        reader.hear(&[set_line("x", &value.to_string())]).await;
    }
    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    assert!(server.shared().metrics.messages.get() < 400_000, "{}", server.shared().metrics.messages.get());
    greedy.iter().for_each(tokio::task::JoinHandle::abort);
}

fn many_lines(line: &str) -> String {
    format!("{line}\n").repeat(990_000 / (line.len() + 1))
}

#[tokio::test]
async fn blank_lines_do_not_slow_an_address() {
    let server = Server::start(config()).await.unwrap();
    let mut flood = Client::join(server.address, "ab", "p1").await;
    for _ in 0..2 {
        flood.say(&format!("{{\"method\":\"delete\"}}{}", "\n".repeat(990_000))).await;
    }
    let shared = server.shared();
    eventually("both are read", || shared.metrics.messages.get() == 3).await;
    let mut neighbour = Client::join(server.address, "cd", "p2").await;
    neighbour.set("score", "1").await;
    tokio::time::timeout(SOON, async {
        while value_of(&server, "p2", "score").is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("a neighbour is not slowed");
}

#[tokio::test]
async fn a_restart_keeps_a_change_that_was_waiting_its_turn() {
    let folder = Folder::new();
    let server = Server::start(Config { data: Some(folder.path().into()), ..config() }).await.unwrap();
    let mut player = Client::join(server.address, "ab", "p1").await;
    player.set("score", "1").await;
    eventually("joined", || value_of(&server, "p1", "score").is_some()).await;
    let mut floods = Vec::new();
    for _ in 0..4 {
        let mut flood = Client::join(server.address, "cd", "p2").await;
        flood.say(&many_lines(r#"{"method":"delete"}"#)).await;
        floods.push(flood);
    }
    let received = || server.shared().metrics.received_bytes.get();
    eventually("the floods are read", || received() > 3_900_000).await;
    let before = received();
    player.set("score", "2").await;
    eventually("the change is read", || received() > before).await;
    assert_eq!(value_of(&server, "p1", "score").as_deref(), Some("1"), "the change is waiting");
    let started = std::time::Instant::now();
    server.stop().await;
    assert!(started.elapsed() < Duration::from_secs(4), "{:?}", started.elapsed());
    assert_eq!(player.closed_with().await, 1012);
    let saved = std::fs::read_to_string(folder.path().join("p1.room")).unwrap();
    assert!(saved.contains(r#""value":"2""#), "{saved}");
}
