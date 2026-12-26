use crate::frame::{Frame, UnpackError, unpack};
use crate::limits::Hold;
use crate::protocol::{INVALID_TEXT, MAX_MESSAGE, PROTOCOL_ERROR, TOO_BIG, TRY_AGAIN};
use axum::http::{HeaderMap, HeaderName, Method, StatusCode, header};
use base64::prelude::{BASE64_STANDARD, Engine};
use sha1::{Digest, Sha1};
use std::io::{ErrorKind, IoSlice, Result as Io};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::time::timeout;

const CONTINUATION: u8 = 0;
const TEXT: u8 = 1;
const BINARY: u8 = 2;
const CLOSE: u8 = 8;
const PING: u8 = 9;
const PONG: u8 = 10;

const MAX_FRAGMENTS: usize = 10_000;
const READ_STEP: usize = 16 * 1024;
const COPIED: usize = 4 * 1024;
const LINGER: Duration = Duration::from_secs(2);
const PACKED: &str = "permessage-deflate; server_no_context_takeover; client_no_context_takeover";

#[derive(Debug)]
pub enum Incoming {
    Text(String),
    Binary(usize),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Option<u16>),
}

#[derive(Debug, PartialEq)]
pub enum Broken {
    Gone,
    Refused(u16),
}

struct Payload {
    last: bool,
    left: usize,
    mask: [u8; 4],
    at: usize,
}

pub struct Socket {
    stream: TcpStream,
    packs: bool,
    input: Vec<u8>,
    payload: Option<Payload>,
    kind: Option<(u8, bool)>,
    message: Vec<u8>,
    fragments: usize,
    hold: Hold,
}

fn has_token(headers: &HeaderMap, name: HeaderName, token: &str) -> bool {
    let values = headers.get_all(name);
    values.iter().filter_map(|value| value.to_str().ok()).flat_map(|value| value.split(',')).any(|part| {
        let part = part.trim();
        part.eq_ignore_ascii_case(token)
    })
}

pub fn wants_upgrade(headers: &HeaderMap) -> bool {
    has_token(headers, header::UPGRADE, "websocket")
}

pub fn accept_key(method: &Method, headers: &HeaderMap) -> Result<String, StatusCode> {
    if method != Method::GET {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    let key = headers.get(header::SEC_WEBSOCKET_KEY).map_or(&b""[..], |key| key.as_bytes());
    let is_key = BASE64_STANDARD.decode(key).is_ok_and(|bytes| bytes.len() == 16);
    if !has_token(headers, header::CONNECTION, "upgrade") || !is_key {
        return Err(StatusCode::BAD_REQUEST);
    }
    if headers.get(header::SEC_WEBSOCKET_VERSION).is_none_or(|version| version != "13") {
        return Err(StatusCode::UPGRADE_REQUIRED);
    }
    let digest = Sha1::new().chain_update(key).chain_update("258EAFA5-E914-47DA-95CA-C5AB0DC85B11").finalize();
    Ok(BASE64_STANDARD.encode(digest))
}

pub fn agreed_packing(headers: &HeaderMap) -> Option<String> {
    let values = headers.get_all(header::SEC_WEBSOCKET_EXTENSIONS);
    values.iter().filter_map(|value| value.to_str().ok()).flat_map(|value| value.split(',')).find_map(|offer| {
        let mut parts = offer.split(';').map(str::trim);
        if !parts.next()?.eq_ignore_ascii_case("permessage-deflate") {
            return None;
        }
        let mut answer = PACKED.to_owned();
        for part in parts {
            let (name, value) = match part.split_once('=') {
                Some((name, value)) => (name.trim(), Some(value.trim().trim_matches('"'))),
                None => (part, None),
            };
            let bits = value.and_then(|value| value.parse::<u8>().ok());
            match name.to_ascii_lowercase().as_str() {
                "server_no_context_takeover" | "client_no_context_takeover" if value.is_none() => {}
                "client_max_window_bits" if value.is_none() || bits.is_some_and(|bits| (8..=15).contains(&bits)) => {}
                "server_max_window_bits" if bits == Some(15) => answer.push_str("; server_max_window_bits=15"),
                _ => return None,
            }
        }
        Some(answer)
    })
}

fn frame_start(kind: u8, packed: bool, length: usize) -> Vec<u8> {
    let first = 0x80 | kind | if packed { 0x40 } else { 0 };
    match length {
        0..=125 => vec![first, length as u8],
        126..=65535 => [&[first, 126][..], &(length as u16).to_be_bytes()].concat(),
        _ => [&[first, 127][..], &(length as u64).to_be_bytes()].concat(),
    }
}

fn unmask(bytes: &mut [u8], mask: [u8; 4], at: usize) {
    let mask: [u8; 16] = std::array::from_fn(|index| mask[(at + index) % 4]);
    let (blocks, rest) = bytes.as_chunks_mut::<16>();
    for block in blocks {
        *block = (u128::from_ne_bytes(*block) ^ u128::from_ne_bytes(mask)).to_ne_bytes();
    }
    rest.iter_mut().zip(mask).for_each(|(byte, mask)| *byte ^= mask);
}

fn can_be_received(code: u16) -> bool {
    matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999)
}

impl Socket {
    pub fn new(stream: TcpStream, already_read: &[u8], packs: bool, hold: Hold) -> Self {
        Self {
            stream,
            packs,
            input: already_read.to_vec(),
            payload: None,
            kind: None,
            message: Vec::new(),
            fragments: 0,
            hold,
        }
    }

    pub fn packs(&self) -> bool {
        self.packs
    }

    pub async fn receive(&mut self) -> Result<Incoming, Broken> {
        loop {
            tokio::task::coop::consume_budget().await;
            if let Some(incoming) = self.parse().map_err(Broken::Refused)? {
                if self.input.is_empty() {
                    self.input = Vec::new();
                }
                return Ok(incoming);
            }
            self.read().await?;
        }
    }

    async fn read(&mut self) -> Result<(), Broken> {
        loop {
            self.stream.readable().await.map_err(|_| Broken::Gone)?;
            let mut chunk = [0; READ_STEP];
            match self.stream.try_read(&mut chunk) {
                Ok(0) => return Err(Broken::Gone),
                Ok(count) => {
                    self.input.extend_from_slice(&chunk[..count]);
                    return Ok(());
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {}
                Err(_) => return Err(Broken::Gone),
            }
        }
    }

    fn parse(&mut self) -> Result<Option<Incoming>, u16> {
        loop {
            if self.payload.is_none() {
                match self.parse_start()? {
                    None => return Ok(None),
                    Some(Some(control)) => return Ok(Some(control)),
                    Some(None) => {}
                }
            }
            let payload = self.payload.as_mut().expect("a frame has started");
            let count = payload.left.min(self.input.len());
            if !self.hold.grow(count * 2) {
                return Err(TRY_AGAIN);
            }
            let start = self.message.len();
            self.message.extend_from_slice(&self.input[..count]);
            unmask(&mut self.message[start..], payload.mask, payload.at);
            self.input.drain(..count);
            payload.at += count;
            payload.left -= count;
            if payload.left > 0 {
                return Ok(None);
            }
            let last = payload.last;
            self.payload = None;
            if last {
                return self.finish().map(Some);
            }
        }
    }

    fn parse_start(&mut self) -> Result<Option<Option<Incoming>>, u16> {
        let [first, second, ..] = self.input[..] else { return Ok(None) };
        let (kind, last, packed) = (first & 15, first & 0x80 != 0, first & 0x40 != 0);
        if first & 0x30 != 0 || second & 0x80 == 0 {
            return Err(PROTOCOL_ERROR);
        }
        let (extra, short) = match second & 0x7f {
            126 => (2, None),
            127 => (8, None),
            short => (0, Some(short as usize)),
        };
        let start = 2 + extra + 4;
        let Some(head) = self.input.get(..start) else { return Ok(None) };
        let length = short.map_or_else(
            || head[2..2 + extra].iter().fold(0u64, |length, byte| length << 8 | u64::from(*byte)),
            |short| short as u64,
        );
        let mask = [head[start - 4], head[start - 3], head[start - 2], head[start - 1]];
        if kind & 8 != 0 {
            if !last || packed || short.is_none() || !matches!(kind, CLOSE | PING | PONG) {
                return Err(PROTOCOL_ERROR);
            }
            let end = start + length as usize;
            let Some(body) = self.input.get(start..end) else { return Ok(None) };
            let mut body = body.to_vec();
            unmask(&mut body, mask, 0);
            self.input.drain(..end);
            return control(kind, body).map(|control| Some(Some(control)));
        }
        match (kind, self.kind) {
            (TEXT | BINARY, None) if !packed || self.packs => self.kind = Some((kind, packed)),
            (CONTINUATION, Some(_)) if !packed => {}
            _ => return Err(PROTOCOL_ERROR),
        }
        self.fragments += 1;
        if self.fragments > MAX_FRAGMENTS || length > (MAX_MESSAGE - self.message.len()) as u64 {
            return Err(TOO_BIG);
        }
        self.input.drain(..start);
        self.payload = Some(Payload { last, left: length as usize, mask, at: 0 });
        Ok(Some(None))
    }

    fn finish(&mut self) -> Result<Incoming, u16> {
        let (kind, packed) = self.kind.take().expect("a message has a kind");
        let mut message = std::mem::take(&mut self.message);
        self.fragments = 0;
        self.hold.clear();
        if kind == BINARY {
            return Ok(Incoming::Binary(message.len()));
        }
        if packed {
            message = unpack(&message, MAX_MESSAGE).map_err(|error| match error {
                UnpackError::TooBig => TOO_BIG,
                UnpackError::Damaged => INVALID_TEXT,
            })?;
        }
        String::from_utf8(message).map(Incoming::Text).map_err(|_| INVALID_TEXT)
    }

    pub async fn send(&mut self, frame: &Frame) -> Io<usize> {
        if let Some(packed) = self.packs.then(|| frame.packed()).flatten() {
            return self.write(TEXT, true, packed.length(), packed.pieces()).await;
        }
        self.write(TEXT, false, frame.length(), frame.pieces()).await
    }

    pub async fn send_text(&mut self, text: &str) -> Io<usize> {
        self.write(TEXT, false, text.len(), [text.as_bytes()].into_iter()).await
    }

    pub async fn ping(&mut self, payload: &[u8]) -> Io<usize> {
        self.write(PING, false, payload.len(), [payload].into_iter()).await
    }

    pub async fn pong(&mut self, payload: &[u8]) -> Io<usize> {
        self.write(PONG, false, payload.len(), [payload].into_iter()).await
    }

    async fn write<'a>(
        &mut self,
        kind: u8,
        packed: bool,
        length: usize,
        pieces: impl Iterator<Item = &'a [u8]>,
    ) -> Io<usize> {
        let mut start = frame_start(kind, packed, length);
        let size = start.len() + length;
        if length <= COPIED {
            start.reserve_exact(length);
            pieces.for_each(|piece| start.extend_from_slice(piece));
            self.stream.write_all(&start).await?;
            return Ok(size);
        }
        let mut slices = vec![IoSlice::new(&start)];
        for piece in pieces {
            slices.push(IoSlice::new(piece));
        }
        let mut left = &mut slices[..];
        while !left.is_empty() {
            match self.stream.write_vectored(left).await? {
                0 => return Err(ErrorKind::WriteZero.into()),
                count => IoSlice::advance_slices(&mut left, count),
            }
        }
        Ok(size)
    }

    pub async fn close(mut self, code: Option<u16>) {
        (self.input, self.message) = (Vec::new(), Vec::new());
        self.hold.clear();
        let payload = code.map_or_else(Vec::new, |code| code.to_be_bytes().to_vec());
        let _ = timeout(LINGER, async {
            self.write(CLOSE, false, payload.len(), [&payload[..]].into_iter()).await?;
            self.stream.shutdown().await?;
            loop {
                self.stream.readable().await?;
                match self.stream.try_read(&mut [0; READ_STEP]) {
                    Ok(0) => return Io::Ok(()),
                    Ok(_) => {}
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {}
                    Err(error) => return Err(error),
                }
            }
        })
        .await;
    }
}

fn control(kind: u8, body: Vec<u8>) -> Result<Incoming, u16> {
    match (kind, &body[..]) {
        (PING, _) => Ok(Incoming::Ping(body)),
        (PONG, _) => Ok(Incoming::Pong(body)),
        (_, []) => Ok(Incoming::Close(None)),
        (_, [first, second, reason @ ..]) => {
            let code = u16::from_be_bytes([*first, *second]);
            if !can_be_received(code) {
                return Err(PROTOCOL_ERROR);
            }
            std::str::from_utf8(reason).map(|_| Incoming::Close(Some(code))).map_err(|_| INVALID_TEXT)
        }
        _ => Err(PROTOCOL_ERROR),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::limits::Shares;
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    async fn pair(limit: usize) -> (Socket, TcpStream, Arc<Shares>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (stream, address) = listener.accept().await.unwrap();
        let shares = Arc::new(Shares::new(limit));
        (Socket::new(stream, &[], true, shares.hold(address.ip())), peer, shares)
    }

    fn masked(first: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = frame_start(first & 15, false, payload.len());
        out[0] = first;
        out[1] |= 0x80;
        out.extend([1, 2, 3, 4]);
        out.extend(payload.iter().zip([1, 2, 3, 4].iter().cycle()).map(|(byte, mask)| byte ^ mask));
        out
    }

    #[tokio::test]
    async fn a_message_can_arrive_one_byte_at_a_time() {
        let (mut socket, mut peer, shares) = pair(1 << 20).await;
        let parts = [
            masked(0x01, "☁ a".as_bytes()),
            masked(0x89, b"mid"),
            masked(0x00, &[b'b'; 300]),
            masked(0x80, b"end"),
            masked(0x88, &1000u16.to_be_bytes()),
        ];
        let sender = tokio::spawn(async move {
            peer.set_nodelay(true).unwrap();
            for byte in parts.concat() {
                peer.write_all(&[byte]).await.unwrap();
                tokio::task::yield_now().await;
            }
            peer
        });
        assert!(matches!(socket.receive().await, Ok(Incoming::Ping(body)) if body == b"mid"));
        assert!(shares.used() > 0);
        let expected = format!("☁ a{}end", "b".repeat(300));
        assert!(matches!(socket.receive().await, Ok(Incoming::Text(text)) if text == expected));
        assert_eq!((shares.used(), socket.message.capacity()), (0, 0));
        assert!(matches!(socket.receive().await, Ok(Incoming::Close(Some(1000)))));
        assert_eq!(socket.input.capacity(), 0);
        drop(sender.await.unwrap());
        assert_eq!(socket.receive().await.unwrap_err(), Broken::Gone);
    }

    #[tokio::test]
    async fn unfinished_messages_are_counted_until_they_are_dropped() {
        let (mut socket, mut peer, shares) = pair(100_000).await;
        for _ in 0..8 {
            let _ = peer.write_all(&[masked(0x01, b"")[..].to_vec(), masked(0x89, b"")].concat()).await;
            let _ = peer.write_all(&masked(0x00, &[b'x'; 4000])).await;
        }
        let refused = loop {
            match socket.receive().await {
                Ok(_) => {}
                Err(refused) => break refused,
            }
        };
        assert_eq!(refused, Broken::Refused(PROTOCOL_ERROR));
        let (mut socket, mut peer, shares_of_other) = pair(20_000).await;
        peer.write_all(&masked(0x01, &[b'x'; 9000])).await.unwrap();
        assert_eq!(socket.receive().await.unwrap_err(), Broken::Refused(TRY_AGAIN));
        drop(socket);
        assert_eq!(shares_of_other.used(), 0);
        let _ = shares;
    }

    #[tokio::test]
    async fn a_large_message_arrives_whole_at_a_slow_reader() {
        let (mut socket, mut peer, _) = pair(1 << 20).await;
        let pieces: Vec<Vec<u8>> = (0..3000usize).map(|at| vec![at as u8; at * 7 % 6001]).collect();
        let expected = pieces.concat();
        let length = expected.len();
        let sender = tokio::spawn(async move {
            socket.write(BINARY, false, length, pieces.iter().map(|piece| &piece[..])).await.unwrap()
        });
        let mut received = Vec::new();
        while received.len() < length + 10 {
            peer.read_buf(&mut received).await.unwrap();
            tokio::task::yield_now().await;
        }
        assert_eq!(sender.await.unwrap(), received.len());
        assert_eq!(received[..10], frame_start(BINARY, false, length));
        assert!(received[10..] == expected);
    }

    #[test]
    fn packing_is_agreed_as_droplet_does() {
        let answer = |offer: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::SEC_WEBSOCKET_EXTENSIONS, offer.parse().unwrap());
            agreed_packing(&headers)
        };
        assert_eq!(answer("permessage-deflate; client_max_window_bits").as_deref(), Some(PACKED));
        assert_eq!(answer("x, permessage-deflate;client_max_window_bits=9").as_deref(), Some(PACKED));
        assert!(answer("permessage-deflate; server_max_window_bits=15").unwrap().ends_with("window_bits=15"));
        assert!(answer("permessage-deflate; server_max_window_bits=10, permessage-deflate").is_some());
        for offer in
            ["", "x-webkit-deflate-frame", "permessage-deflate; server_max_window_bits=10", "permessage-deflate; a"]
        {
            assert_eq!(answer(offer), None, "{offer}");
        }
    }
}
