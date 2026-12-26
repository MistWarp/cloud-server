mod common;

use common::{Client, Folder, set_line};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::net::TcpStream;

fn port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

async fn start(data: &Path) -> (Child, SocketAddr) {
    let port = port();
    let child = Command::new(env!("CARGO_BIN_EXE_cloud-server"))
        .env_clear()
        .env("PORT", port.to_string())
        .env("DATA_DIRECTORY", data)
        .env("SAVE_SECONDS", "1")
        .env("LOG_LEVEL", "warn")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    while TcpStream::connect(address).await.is_err() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    (child, address)
}

fn generation(file: &Path) -> u64 {
    let text = std::fs::read_to_string(file).unwrap();
    assert!(text.ends_with("}\n"), "{} is cut short", file.display());
    let mut newest = 0;
    for line in text.lines().skip(1) {
        let fields: serde_json::Value = serde_json::from_str(line).expect("every line is whole");
        let value = fields["value"].as_str().unwrap();
        assert_eq!(value.len(), 40_000);
        newest = newest.max(value[..10].parse().unwrap());
    }
    newest - 1_000_000_000
}

async fn crash_again_and_again(lane: u64) {
    const ROOMS: usize = 6;
    let folder = Folder::new();
    let mut count = 0u64;
    let mut kept = 0;
    for round in 0..4u64 {
        let (mut child, address) = start(folder.path()).await;
        let mut clients = Vec::new();
        for room in 0..ROOMS {
            clients.push(Client::join(address, "ab", &format!("room{room}")).await);
        }
        let run = Duration::from_millis(2500 + 97 * lane + 211 * round);
        let started = std::time::Instant::now();
        while started.elapsed() < run {
            count += 1;
            for client in &mut clients {
                let value = format!("{}{}", 1_000_000_000 + count, "7".repeat(39_990));
                let _ = client.socket.get_mut().writable().await;
                client.set(&format!("v{}", count % 12), &value).await;
                while let Some(message) = client.next(Duration::from_micros(50)).await {
                    assert!(message.is_text());
                }
            }
            tokio::time::sleep(Duration::from_millis(70)).await;
        }
        child.kill().unwrap();
        child.wait().unwrap();
        for room in 0..ROOMS {
            let saved = generation(&folder.path().join(format!("room{room}.room")));
            assert!(saved > kept, "a save from this run was kept");
            assert!(count - saved < 40, "at most about two seconds were lost: {count} {saved}");
        }
        kept = (0..ROOMS).map(|room| generation(&folder.path().join(format!("room{room}.room")))).max().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crash_while_saving_never_damages_a_file() {
    let lanes: Vec<_> = (0..4).map(|lane| tokio::spawn(crash_again_and_again(lane))).collect();
    for lane in lanes {
        lane.await.unwrap();
    }
}

#[tokio::test]
async fn a_second_server_cannot_use_the_same_folder() {
    let folder = Folder::new();
    let (mut child, address) = start(folder.path()).await;
    let second = Command::new(env!("CARGO_BIN_EXE_cloud-server"))
        .env("PORT", port().to_string())
        .env("DATA_DIRECTORY", folder.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert!(!second.success());
    let mut client = Client::join(address, "ab", "1").await;
    client.say(&set_line("x", "1")).await;
    child.kill().unwrap();
    child.wait().unwrap();
}
