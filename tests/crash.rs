mod common;

use common::{Client, Folder, set_line};
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU16, Ordering::Relaxed};
use std::time::Duration;

struct Running(Child);

impl Running {
    fn crash(&mut self) {
        self.0.kill().unwrap();
        self.0.wait().unwrap();
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn server(data: &Path) -> Command {
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let port = 10_000 + (std::process::id() % 1000) as u16 * 20 + NEXT.fetch_add(1, Relaxed);
    let mut command = Command::new(env!("CARGO_BIN_EXE_cloud-server"));
    command
        .env_clear()
        .env("PORT", port.to_string())
        .env("DATA_DIRECTORY", data)
        .env("SAVE_SECONDS", "1")
        .env("LOG_LEVEL", "info");
    command.stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    command
}

fn start(data: &Path) -> (Running, SocketAddr) {
    loop {
        let mut child = server(data).stdout(Stdio::piped()).spawn().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines().map(Result::unwrap);
        let address = lines.find_map(|line| line.split_once("listening on ").map(|(_, at)| at.parse().unwrap()));
        let child = Running(child);
        if let Some(address) = address {
            std::thread::spawn(move || lines.for_each(drop));
            return (child, address);
        }
    }
}

fn generation(file: &Path) -> u64 {
    let Ok(text) = std::fs::read_to_string(file) else { return 0 };
    assert!(text.ends_with("}\n"), "{} is cut short", file.display());
    let mut newest = 1_000_000_000;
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
        let (mut server, address) = start(folder.path());
        let mut clients = Vec::new();
        for room in 0..ROOMS {
            clients.push(Client::join(address, "ab", &format!("room{room}")).await);
        }
        let saved = |room: usize| generation(&folder.path().join(format!("room{room}.room")));
        let all_saved = || (0..ROOMS).all(|room| saved(room) > kept);
        let run = Duration::from_millis(2500 + 97 * lane + 211 * round);
        let started = std::time::Instant::now();
        while started.elapsed() < run || !all_saved() {
            assert!(started.elapsed() < Duration::from_secs(60), "every project is saved");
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
        server.crash();
        assert!(all_saved(), "a save from this run was kept");
        kept = (0..ROOMS).map(saved).max().unwrap();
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
    let (_first, address) = start(folder.path());
    let second = server(folder.path()).status().unwrap();
    assert!(!second.success());
    let mut client = Client::join(address, "ab", "1").await;
    client.say(&set_line("x", "1")).await;
}
