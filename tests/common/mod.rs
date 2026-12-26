#![allow(dead_code)]

use cloud_server::config::{Config, loopback};
use cloud_server::log::{Level, Log};
use cloud_server::server::Server;
use futures_util::{SinkExt, StreamExt};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{WebSocketStream, client_async};

pub const QUIET: Duration = Duration::from_millis(150);
pub const SOON: Duration = Duration::from_secs(5);

pub struct Folder(PathBuf);

impl Folder {
    pub fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let name = format!("cloud-server-test-{}-{}", std::process::id(), NEXT.fetch_add(1, Relaxed));
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub fn config() -> Config {
    Config {
        listen: loopback(0),
        metrics: Some(loopback(0)),
        admin: Some(loopback(0)),
        log: Log(Level::Off),
        flush_interval: Duration::from_millis(30),
        save_gap: Duration::ZERO,
        save_tick: Duration::from_millis(10),
        ..Config::default()
    }
}

pub fn set_line(name: &str, value: &str) -> String {
    format!(r#"{{"method":"set","name":"☁ {name}","value":"{value}"}}"#)
}

pub struct Client {
    pub name: String,
    pub socket: WebSocketStream<TcpStream>,
}

impl Client {
    pub async fn dial(address: SocketAddr, name: &str, headers: &[(&'static str, &str)]) -> Self {
        let mut request = format!("ws://{address}/").into_client_request().unwrap();
        for (name, value) in headers {
            request.headers_mut().insert(*name, value.parse().unwrap());
        }
        let stream = TcpStream::connect(address).await.unwrap();
        let (socket, _) = client_async(request, stream).await.unwrap();
        Self { name: name.into(), socket }
    }

    pub async fn refused(address: SocketAddr, headers: &[(&'static str, &str)]) -> u16 {
        let mut request = format!("ws://{address}/").into_client_request().unwrap();
        for (name, value) in headers {
            request.headers_mut().insert(*name, value.parse().unwrap());
        }
        match client_async(request, TcpStream::connect(address).await.unwrap()).await {
            Err(Error::Http(response)) => response.status().as_u16(),
            other => panic!("not refused: {:?}", other.map(|_| ())),
        }
    }

    pub async fn open(address: SocketAddr, name: &str) -> Self {
        Self::dial(address, name, &[("user-agent", "test")]).await
    }

    pub async fn join(address: SocketAddr, name: &str, room: &str) -> Self {
        let mut client = Self::open(address, name).await;
        client.say(&format!(r#"{{"method":"handshake","project_id":"{room}","user":"{name}"}}"#)).await;
        client
    }

    pub async fn say(&mut self, text: &str) {
        self.socket.send(Message::text(text)).await.unwrap();
    }

    pub async fn set(&mut self, name: &str, value: &str) {
        let user = self.name.clone();
        self.say(&format!(
            "{{\"method\":\"set\",\"user\":\"{user}\",\"project_id\":\"1\",\"name\":\"☁ {name}\",\"value\":\"{value}\"}}\n"
        ))
        .await;
    }

    pub async fn next(&mut self, wait: Duration) -> Option<Message> {
        timeout(wait, async {
            loop {
                match self.socket.next().await {
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => {}
                    Some(Ok(message)) => return Some(message),
                    _ => return None,
                }
            }
        })
        .await
        .ok()
        .flatten()
    }

    pub async fn hear(&mut self, lines: &[String]) {
        let expected = lines.join("\n");
        match self.next(SOON).await {
            Some(Message::Text(text)) => assert_eq!(text.as_str(), expected, "{}", self.name),
            other => panic!("{}: expected {expected:.200}, got {other:?}", self.name),
        }
    }

    pub async fn hear_nothing(&mut self, wait: Duration) {
        let heard = timeout(wait, self.next(SOON)).await;
        assert!(heard.is_err(), "{}: {heard:?}", self.name);
    }

    pub async fn closed_with(&mut self) -> u16 {
        loop {
            match self.next(SOON).await {
                Some(Message::Close(Some(frame))) => return frame.code.into(),
                Some(_) => {}
                None => panic!("{}: the connection ended without a close code", self.name),
            }
        }
    }

    pub async fn leave(mut self) {
        let _ = self.socket.close(None).await;
        while self.next(SOON).await.is_some() {}
    }
}

pub async fn eventually(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + SOON;
    while !check() {
        assert!(Instant::now() < deadline, "never happened: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

pub async fn http(address: SocketAddr, request: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = String::new();
    timeout(SOON, stream.read_to_string(&mut answer)).await.unwrap().unwrap();
    let status = answer.split(' ').nth(1).unwrap().parse().unwrap();
    (status, answer)
}

pub async fn get(address: SocketAddr, path: &str) -> (u16, String) {
    http(address, &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")).await
}

pub fn value_of(server: &Server, room: &str, name: &str) -> Option<String> {
    let room = server.shared().rooms.get(room)?;
    let state = room.state();
    let name = format!("☁ {name}");
    state.variables.iter().find(|item| *item.name == *name).map(|item| item.value().trim_matches('"').to_owned())
}
