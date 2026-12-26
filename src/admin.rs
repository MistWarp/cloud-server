use crate::blocklist::{BlockError, KINDS, Kind};
use crate::room::{Client, Room, Variable};
use crate::server::{DeleteError, Shared};
use crate::store::Stored;
use crate::web::guarded;
use axum::extract::{DefaultBodyLimit, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{Next, from_fn};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

const PAGE: &str = include_str!("../assets/admin.html");
const WRITE_HEADER: &str = "x-droplet-admin";
const MAX_LISTED: usize = 500;
const PREVIEW: usize = 200;
const POLICY: &str = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'";

type App = State<Arc<Shared>>;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RoomInfo {
    id: String,
    clients: usize,
    variables: usize,
    bytes: usize,
    sets: u64,
    busy: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    empty_for: Option<f64>,
    stored: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ClientInfo {
    id: u64,
    room: String,
    username: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    address: Option<String>,
    user_agent: String,
    origin: String,
    age: f64,
    compressed: bool,
    busy: bool,
    behind: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct VariableInfo {
    name: String,
    bytes: usize,
    value: String,
    set_at: u64,
    writer: u64,
}

pub fn router(shared: Arc<Shared>) -> Router {
    Router::new()
        .route("/", get(async || Html(PAGE)))
        .route("/api/rooms", get(rooms))
        .route("/api/clients", get(clients))
        .route("/api/room", get(room))
        .route("/api/value", get(value))
        .route("/api/stored", get(stored))
        .route("/api/delete", post(delete))
        .route("/api/blocks", get(blocks))
        .route("/api/block", post(block))
        .layer(DefaultBodyLimit::max(16 * 1024))
        .layer(from_fn(protect))
        .with_state(shared)
}

fn is_local(host: &str) -> bool {
    let name = host.rsplit_once(':').map_or(host, |(name, _)| name);
    matches!(name, "localhost" | "127.0.0.1" | "[::1]")
}

fn came_through_a_proxy(headers: &HeaderMap) -> bool {
    ["cf-connecting-ip", "x-forwarded-for", "forwarded"].iter().any(|name| headers.contains_key(*name))
}

async fn protect(request: Request, next: Next) -> Response {
    let headers = request.headers();
    let host = headers.get(header::HOST).and_then(|host| host.to_str().ok()).unwrap_or_default();
    let allowed = is_local(host)
        && !came_through_a_proxy(headers)
        && (request.method().is_safe() || {
            let site = headers.get("sec-fetch-site");
            headers.get(WRITE_HEADER).is_some_and(|value| !value.is_empty())
                && site.is_none_or(|site| site == "same-origin")
        });
    let response =
        if allowed { next.run(request).await } else { refuse(StatusCode::FORBIDDEN, "not from the admin page") };
    let mut response = guarded(response);
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static(POLICY));
    response
}

fn refuse(status: StatusCode, text: &str) -> Response {
    (status, text.to_owned()).into_response()
}

fn milliseconds(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH).map_or(0, |since| since.as_millis() as u64)
}

fn send(shared: &Shared, data: impl Serialize) -> Response {
    Json(json!({
        "now": milliseconds(SystemTime::now()),
        "started": milliseconds(shared.started),
        "clients": shared.metrics.clients.get(),
        "blocklist": shared.blocklist.is_some(),
        "stored": shared.store.is_some(),
        "data": data,
    }))
    .into_response()
}

fn describe(room: &Room) -> RoomInfo {
    let state = room.state();
    RoomInfo {
        id: room.id.clone(),
        clients: state.clients.len(),
        variables: state.variables.len(),
        bytes: state.variables.iter().map(|variable| variable.value().len()).sum(),
        sets: state.sequence,
        busy: state.clients.iter().filter(|client| client.sending.load(Relaxed)).count(),
        empty_for: state.left.map(|left| left.elapsed().as_secs_f64()),
        stored: state.stored,
    }
}

fn members(room: &Room) -> Vec<ClientInfo> {
    let state = room.state();
    let now = Instant::now();
    let describe = |client: &Arc<Client>| ClientInfo {
        id: client.id,
        room: room.id.clone(),
        username: client.username.clone(),
        address: client.address.map(|address| address.to_string()),
        user_agent: client.user_agent.clone(),
        origin: client.origin.clone(),
        age: (now - client.since).as_secs_f64(),
        compressed: client.packs,
        busy: client.sending.load(Relaxed),
        behind: state.sequence.saturating_sub(client.seen.load(Relaxed)),
    };
    state.clients.iter().map(describe).collect()
}

fn variable(name: &str, value: &str, set_at: u64, writer: u64) -> VariableInfo {
    VariableInfo {
        name: name.to_owned(),
        bytes: value.len(),
        value: value.chars().take(PREVIEW).collect(),
        set_at,
        writer,
    }
}

async fn rooms(State(shared): App) -> Response {
    let rooms: Vec<RoomInfo> = shared.rooms.all().iter().map(|room| describe(room)).collect();
    send(&shared, rooms)
}

async fn clients(State(shared): App) -> Response {
    let clients: Vec<ClientInfo> = shared.rooms.all().iter().flat_map(|room| members(room)).collect();
    send(&shared, clients)
}

#[derive(Deserialize)]
struct RoomQuery {
    #[serde(default)]
    id: String,
}

async fn room(State(shared): App, Query(query): Query<RoomQuery>) -> Response {
    let blocks = shared.blocklist.as_ref().map(|list| list.current());
    let blocked_by: Vec<_> = blocks
        .iter()
        .flat_map(|blocks| blocks.room_matches(&query.id))
        .map(|(kind, value, entry)| json!({"kind": kind.name(), "value": value, "reason": entry.reason}))
        .collect();
    let mut detail = if let Some(room) = shared.rooms.get(&query.id) {
        let mut detail = json!(describe(&room));
        detail["members"] = json!(members(&room));
        let state = room.state();
        let show = |item: &Variable| variable(&item.name, item.value(), item.sequence, item.writer);
        detail["vars"] = state.variables.iter().map(|item| json!(show(item))).collect();
        detail
    } else if let Some((stored, values)) = shared.store.as_ref().and_then(|store| store.peek(&query.id)) {
        json!({
            "id": query.id,
            "clients": 0,
            "variables": values.len(),
            "bytes": values.iter().map(|(_, value)| value.len()).sum::<usize>(),
            "sets": 0,
            "busy": 0,
            "stored": true,
            "cold": true,
            "lastActive": stored.active * 1000,
            "members": [],
            "vars": values.iter().map(|(name, value)| variable(name, value, 0, 0)).collect::<Vec<_>>(),
        })
    } else {
        return refuse(StatusCode::NOT_FOUND, "no such room");
    };
    if !blocked_by.is_empty() {
        detail["blockedBy"] = json!(blocked_by);
    }
    send(&shared, detail)
}

#[derive(Deserialize)]
struct ValueQuery {
    #[serde(default)]
    room: String,
    #[serde(default)]
    name: String,
}

async fn value(State(shared): App, Query(query): Query<ValueQuery>) -> Response {
    let found = match shared.rooms.get(&query.room) {
        Some(room) => {
            let state = room.state();
            state.variables.iter().find(|item| *item.name == *query.name).map(|item| item.value().to_owned())
        }
        None => shared
            .store
            .as_ref()
            .and_then(|store| store.peek(&query.room))
            .and_then(|(_, values)| values.into_iter().find(|(name, _)| *name == query.name))
            .map(|(_, value)| value),
    };
    match found {
        Some(value) => value.trim_matches('"').to_owned().into_response(),
        None => refuse(StatusCode::NOT_FOUND, "no such variable"),
    }
}

#[derive(Deserialize)]
struct StoredQuery {
    #[serde(default)]
    q: String,
    #[serde(default)]
    sort: String,
    #[serde(default)]
    dir: String,
    #[serde(default)]
    limit: String,
}

async fn stored(State(shared): App, Query(query): Query<StoredQuery>) -> Response {
    let Some(store) = &shared.store else {
        return refuse(StatusCode::NOT_FOUND, "no data directory is configured");
    };
    let mut list = store.list(&query.q);
    let matched = list.len();
    let compare = |(a_id, a): &(String, Stored), (b_id, b): &(String, Stored)| {
        let first = match query.sort.as_str() {
            "bytes" => a.size.cmp(&b.size),
            "lastActive" => a.active.cmp(&b.active),
            _ => Ordering::Equal,
        };
        first.then_with(|| a_id.cmp(b_id))
    };
    list.sort_unstable_by(|a, b| if query.dir == "desc" { compare(b, a) } else { compare(a, b) });
    list.truncate(query.limit.parse().unwrap_or(MAX_LISTED).min(MAX_LISTED));
    let (rooms, bytes) = store.usage();
    let list: Vec<_> = list
        .iter()
        .map(|(id, stored)| {
            json!({
                "id": id,
                "bytes": stored.size,
                "lastActive": stored.active * 1000,
                "inMemory": shared.rooms.contains(id),
            })
        })
        .collect();
    let data = json!({
        "rooms": rooms,
        "bytes": bytes,
        "maxRooms": store.limits.rooms,
        "maxBytes": store.limits.bytes,
        "maxRoomBytes": store.limits.room_bytes,
        "retention": shared.config.retention.as_secs(),
        "matched": matched,
        "list": list,
    });
    send(&shared, data)
}

#[derive(Deserialize)]
struct DeleteRequest {
    id: String,
}

async fn delete(State(shared): App, Json(request): Json<DeleteRequest>) -> Response {
    match shared.delete_stored(&request.id) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(DeleteError::InMemory) => refuse(StatusCode::CONFLICT, "the room is in memory"),
        Err(DeleteError::NotStored) => refuse(StatusCode::NOT_FOUND, "the room is not stored"),
        Err(DeleteError::NoStore) => refuse(StatusCode::NOT_FOUND, "no data directory is configured"),
        Err(DeleteError::Failed(error)) => refuse(StatusCode::INTERNAL_SERVER_ERROR, &error),
    }
}

async fn blocks(State(shared): App) -> Response {
    let Some(list) = &shared.blocklist else {
        return refuse(StatusCode::NOT_FOUND, "no blocklist is configured");
    };
    let blocks = list.current();
    let entries: Vec<_> = KINDS
        .into_iter()
        .flat_map(|kind| {
            blocks.table(kind).iter().map(move |(value, entry)| {
                json!({
                    "kind": kind.name(),
                    "value": value,
                    "reason": entry.reason,
                    "added": entry.added.unix_timestamp() * 1000,
                })
            })
        })
        .collect();
    send(&shared, entries)
}

#[derive(Deserialize)]
struct BlockRequest {
    kind: String,
    value: String,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    blocked: bool,
}

async fn block(State(shared): App, Json(request): Json<BlockRequest>) -> Response {
    if shared.blocklist.is_none() {
        return refuse(StatusCode::NOT_FOUND, "no blocklist is configured");
    }
    let Some(kind) = Kind::parse(&request.kind) else {
        return refuse(StatusCode::BAD_REQUEST, "invalid block: no such kind");
    };
    match shared.set_blocked(kind, &request.value, &request.reason, request.blocked) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(BlockError::Invalid(error)) => refuse(StatusCode::BAD_REQUEST, &format!("invalid block: {error}")),
        Err(BlockError::Failed(error)) => refuse(StatusCode::INTERNAL_SERVER_ERROR, &error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_this_machine_counts_as_local() {
        for host in ["localhost", "localhost:9082", "127.0.0.1:9082", "[::1]:9082"] {
            assert!(is_local(host), "{host}");
        }
        for host in ["", "cloud.example.org", "localhost.example.org:9082", "127.0.0.1.example.org"] {
            assert!(!is_local(host), "{host}");
        }
    }
}
