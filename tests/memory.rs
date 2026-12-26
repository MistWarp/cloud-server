mod common;

use cloud_server::server::Server;
use common::{Client, QUIET, config, eventually};
use tokio::io::AsyncWriteExt;

#[tokio::test]
async fn idle_players_hold_almost_nothing_after_a_large_message() {
    let server = Server::start(config()).await.unwrap();
    let resident = || {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find_map(|line| line.strip_prefix("VmRSS:")).unwrap();
        line.trim().trim_end_matches(" kB").parse::<usize>().unwrap() / 1024
    };
    let before = resident();
    let mut clients = Vec::new();
    for _ in 0..60 {
        let mut client = Client::open(server.address, "big").await;
        client
            .socket
            .get_mut()
            .write_all(&[&[0x82, 0xff][..], &1_000_000u64.to_be_bytes(), &[0; 4]].concat())
            .await
            .unwrap();
        client.socket.get_mut().write_all(&vec![0; 1_000_000]).await.unwrap();
        clients.push(client);
    }
    eventually("everything is read", || server.shared().transit.used() == 0).await;
    tokio::time::sleep(QUIET).await;
    assert!(resident() < before + 30, "{before} MB became {} MB", resident());
}
