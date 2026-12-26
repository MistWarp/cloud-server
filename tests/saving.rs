mod common;

use cloud_server::config::Config;
use cloud_server::log::{Level, Log};
use cloud_server::server::Server;
use cloud_server::store::{Store, StoreLimits, file_name, header};
use common::{Client, Folder, QUIET, config, eventually, set_line, value_of};
use std::fs;
use std::time::{Duration, SystemTime};

fn saving(folder: &Folder) -> Config {
    Config { data: Some(folder.path().into()), save_interval: Duration::from_millis(100), ..config() }
}

fn saved(folder: &Folder, room: &str) -> String {
    fs::read_to_string(folder.path().join(file_name(room))).unwrap_or_default()
}

async fn restarted(server: Server, settings: &Config) -> Server {
    server.stop().await;
    drop(server);
    for _ in 0..200 {
        match Server::start(settings.clone()).await {
            Ok(server) => return server,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    panic!("the server did not start again")
}

#[tokio::test]
async fn values_survive_a_restart_in_droplets_format() {
    let folder = Folder::new();
    let settings = Config { save_interval: Duration::from_secs(60), ..saving(&folder) };
    let server = Server::start(settings.clone()).await.unwrap();
    let mut a = Client::join(server.address, "a", "P 1").await;
    a.set("x", "1").await;
    a.set("y", "2").await;
    a.set("x", "3").await;
    eventually("x is 3", || value_of(&server, "P 1", "x").as_deref() == Some("3")).await;
    assert_eq!(saved(&folder, "P 1"), "");
    let closing = tokio::spawn(async move { a.closed_with().await });
    let server = restarted(server, &settings).await;
    assert_eq!(closing.await.unwrap(), 1012);
    let expected = format!("{}{}\n{}\n", header("P 1"), set_line("y", "2"), set_line("x", "3"));
    assert_eq!(saved(&folder, "P 1"), expected);
    let mut b = Client::join(server.address, "b", "P 1").await;
    b.hear(&[set_line("y", "2"), set_line("x", "3")]).await;
}

#[tokio::test]
async fn saves_wait_for_the_interval_or_an_empty_room() {
    let folder = Folder::new();
    let settings = Config { save_interval: Duration::from_millis(1500), ..saving(&folder) };
    let server = Server::start(settings).await.unwrap();
    let mut a = Client::join(server.address, "a", "busy").await;
    a.set("x", "1").await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(saved(&folder, "busy"), "");
    eventually("the interval passes", || saved(&folder, "busy").contains("\"1\"")).await;
    let started = std::time::Instant::now();
    a.set("x", "2").await;
    a.leave().await;
    eventually("an empty room is saved", || saved(&folder, "busy").contains("\"2\"")).await;
    assert!(started.elapsed() < Duration::from_millis(1200));
    eventually("both saves are counted", || server.shared().metrics.store_writes.get() == 2).await;
}

#[tokio::test]
async fn a_project_leaves_memory_and_comes_back() {
    let folder = Folder::new();
    let server = Server::start(Config { room_idle: Duration::from_millis(50), ..saving(&folder) }).await.unwrap();
    for value in ["1", "2", "3"] {
        let mut a = Client::join(server.address, "a", "1").await;
        a.set("x", value).await;
        a.leave().await;
        eventually("the project leaves memory", || server.shared().rooms.is_empty()).await;
        let mut b = Client::join(server.address, "b", "1").await;
        b.hear(&[set_line("x", value)]).await;
        b.leave().await;
    }
    eventually("its memory is given back", || server.shared().values.used() == 0).await;
}

#[tokio::test]
async fn unused_projects_expire_but_used_ones_stay() {
    let folder = Folder::new();
    let old = SystemTime::now() - Duration::from_secs(7200);
    {
        let store = Store::open(folder.path(), StoreLimits::default(), Log(Level::Off)).unwrap();
        for room in ["old", "used", "fresh"] {
            let text = format!("{}{}\n", header(room), set_line("x", "1"));
            store.write(room, text.as_bytes()).unwrap();
        }
        store.stamp("old", old);
        store.stamp("used", old);
    }
    let settings = Config {
        retention: Duration::from_secs(3600),
        sweep_interval: Duration::from_millis(300),
        room_idle: Duration::from_millis(20),
        ..saving(&folder)
    };
    let server = Server::start(settings).await.unwrap();
    let mut a = Client::join(server.address, "a", "used").await;
    a.hear(&[set_line("x", "1")]).await;
    a.leave().await;
    eventually("the old project is deleted", || saved(&folder, "old").is_empty()).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(!saved(&folder, "used").is_empty() && !saved(&folder, "fresh").is_empty());
}

#[tokio::test]
async fn damaged_files_do_not_stop_a_project_and_are_kept() {
    let folder = Folder::new();
    fs::write(folder.path().join("torn.room"), format!("{}{}\n{{\"meth", header("torn"), set_line("x", "1"))).unwrap();
    fs::write(folder.path().join("noise.room"), [0xff, 0, 1, 2]).unwrap();
    let server = Server::start(saving(&folder)).await.unwrap();
    let mut a = Client::join(server.address, "a", "torn").await;
    a.hear(&[set_line("x", "1")]).await;
    a.set("x", "2").await;
    eventually("it is saved again", || saved(&folder, "torn").contains("\"2\"")).await;
    assert!(fs::read_to_string(folder.path().join("torn.room.bad")).unwrap().ends_with("{\"meth"));
    let mut b = Client::join(server.address, "b", "noise").await;
    b.hear_nothing(QUIET).await;
    assert_eq!(fs::read(folder.path().join("noise.room.bad")).unwrap(), [0xff, 0, 1, 2]);
    assert_eq!(server.shared().metrics.store_damaged.get(), 2);
}

#[tokio::test]
async fn failed_saves_keep_the_old_copy_and_are_retried() {
    let folder = Folder::new();
    let settings = Config { room_idle: Duration::ZERO, ..saving(&folder) };
    let server = Server::start(settings).await.unwrap();
    let mut a = Client::join(server.address, "a", "1").await;
    a.set("x", "1").await;
    eventually("the first save", || saved(&folder, "1").contains("\"1\"")).await;
    fs::create_dir(folder.path().join("1.room.tmp")).unwrap();
    a.set("x", "2").await;
    a.leave().await;
    eventually("a save fails", || server.shared().metrics.store_write_errors.get() > 0).await;
    assert!(saved(&folder, "1").contains("\"1\""));
    let mut b = Client::join(server.address, "b", "1").await;
    b.hear(&[set_line("x", "2")]).await;
    fs::remove_dir(folder.path().join("1.room.tmp")).unwrap();
    eventually("the retry works", || saved(&folder, "1").contains("\"2\"")).await;
}

#[tokio::test]
async fn full_storage_turns_away_new_projects_only() {
    let folder = Folder::new();
    let store = StoreLimits { rooms: 1, ..StoreLimits::default() };
    let server = Server::start(Config { store, ..saving(&folder) }).await.unwrap();
    let mut a = Client::join(server.address, "a", "first").await;
    a.set("x", "1").await;
    eventually("the first is saved", || saved(&folder, "first").contains("\"1\"")).await;
    let mut b = Client::join(server.address, "b", "second").await;
    b.set("x", "1").await;
    eventually("the second is refused", || server.shared().metrics.store_full.get() == 1).await;
    a.set("x", "2").await;
    eventually("the first still saves", || saved(&folder, "first").contains("\"2\"")).await;
    assert_eq!(saved(&folder, "second"), "");
}
