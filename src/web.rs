use crate::connection::{self, Permits, Visitor};
use crate::metrics::render;
use crate::server::Shared;
use crate::socket::{Socket, accept_key, agreed_packing, wants_upgrade};
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tower_service::Service;

const HEADER_LIMIT: Duration = Duration::from_secs(10);
const SPARE_CONNECTIONS: usize = 256;
const MAX_HEADER_TEXT: usize = 256;
const HOME: &str = include_str!("../assets/home.html");

#[derive(Clone)]
struct Peer {
    address: IpAddr,
    place: Arc<OwnedSemaphorePermit>,
}

pub async fn serve(shared: Arc<Shared>, listener: TcpListener, router: Router, public: bool) {
    let places = if public { shared.config.max_connections + SPARE_CONNECTIONS } else { 16 };
    let places = Arc::new(Semaphore::new(places));
    let mut stopping = shared.stopping.subscribe();
    loop {
        let permit = places.clone().acquire_owned().await.expect("the semaphore stays open");
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = stopping.wait_for(|stopping| *stopping) => return,
        };
        let (stream, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                shared.log.error(|| format!("could not accept a connection: {error}"));
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let peer = Peer { address: peer.ip(), place: Arc::new(permit) };
        let router = router.clone();
        tokio::spawn(async move {
            let service = service_fn(move |mut request: hyper::Request<hyper::body::Incoming>| {
                request.extensions_mut().insert(peer.clone());
                router.clone().call(request.map(Body::new))
            });
            let _ = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_LIMIT)
                .max_buf_size(16 * 1024)
                .serve_connection(TokioIo::new(stream), service)
                .with_upgrades()
                .await;
        });
    }
}

pub fn public(shared: Arc<Shared>) -> Router {
    Router::new()
        .route("/api/stats", get(stats))
        .route("/robots.txt", get("User-agent: *\nDisallow: /\n"))
        .fallback(home)
        .with_state(shared)
}

pub fn metrics(shared: Arc<Shared>) -> Router {
    let page = |State(shared): State<Arc<Shared>>| async move {
        ([(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], render(&shared))
    };
    Router::new().route("/", get(page)).route("/metrics", get(page)).with_state(shared)
}

pub fn guarded(response: impl IntoResponse) -> Response {
    let mut response = response.into_response();
    for (name, value) in [
        (header::X_FRAME_OPTIONS, "DENY"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
    ] {
        response.headers_mut().insert(name, HeaderValue::from_static(value));
    }
    response
}

async fn stats(State(shared): State<Arc<Shared>>) -> Response {
    let body = Json(serde_json::json!({"concurrents": shared.metrics.clients.get()}));
    guarded(([(header::CACHE_CONTROL, "public, max-age=10")], body))
}

async fn home(State(shared): State<Arc<Shared>>, Extension(peer): Extension<Peer>, request: Request) -> Response {
    if wants_upgrade(request.headers()) {
        return upgrade(shared, peer, request)
            .unwrap_or_else(|status| guarded((status, [(header::SEC_WEBSOCKET_VERSION, "13")])));
    }
    guarded(if !request.method().is_safe() {
        StatusCode::METHOD_NOT_ALLOWED.into_response()
    } else if request.uri().path() == "/" {
        Html(HOME).into_response()
    } else {
        StatusCode::NOT_FOUND.into_response()
    })
}

fn upgrade(shared: Arc<Shared>, peer: Peer, mut request: Request) -> Result<Response, StatusCode> {
    let accept = accept_key(request.method(), request.headers())?;
    let headers = request.headers();
    let visitor = visitor(headers, peer.address, shared.config.trust_proxy);
    let packing = agreed_packing(headers);
    let config = &shared.config;
    let entered = shared.addresses.enter(visitor.address, config.max_per_address, config.joins_per_address_minute);
    let place = entered.map(Arc::new).map_err(|_| {
        shared.metrics.refused_address.one();
        StatusCode::TOO_MANY_REQUESTS
    })?;
    let player = shared.players.clone().try_acquire_owned().map_err(|_| {
        shared.metrics.refused_full.one();
        StatusCode::SERVICE_UNAVAILABLE
    })?;
    let upgrading = request.extensions_mut().remove::<OnUpgrade>().ok_or(StatusCode::BAD_REQUEST)?;
    let permits = Permits { place, _player: player, _connection: peer.place };
    let packs = packing.is_some();
    tokio::spawn(async move {
        let Ok(Some((stream, already_read))) = upgrading.await.map(tcp_stream) else { return };
        let hold = shared.transit.hold(permits.place.network);
        connection::serve(shared, Socket::new(stream, &already_read, packs, hold), visitor, permits).await;
    });
    let mut response = StatusCode::SWITCHING_PROTOCOLS.into_response();
    let headers = response.headers_mut();
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    for (name, value) in [(header::SEC_WEBSOCKET_ACCEPT, Some(accept)), (header::SEC_WEBSOCKET_EXTENSIONS, packing)] {
        if let Some(value) = value.and_then(|value| value.parse().ok()) {
            headers.insert(name, value);
        }
    }
    Ok(response)
}

fn tcp_stream(upgraded: Upgraded) -> Option<(TcpStream, Bytes)> {
    let parts = upgraded.downcast::<TokioIo<TcpStream>>().ok()?;
    Some((parts.io.into_inner(), parts.read_buf))
}

fn visitor(headers: &HeaderMap, peer: IpAddr, trust_proxy: bool) -> Visitor {
    let text = |name: HeaderName| {
        let value = headers.get(name).map(|value| String::from_utf8_lossy(value.as_bytes()));
        value.map_or_else(String::new, |value| value.chars().take(MAX_HEADER_TEXT).collect())
    };
    let forwarded = || {
        let direct = headers.get("cf-connecting-ip").and_then(|value| value.to_str().ok());
        let last = || headers.get_all("x-forwarded-for").iter().next_back()?.to_str().ok()?.rsplit(',').next();
        direct.or_else(last)?.trim().parse().ok()
    };
    let trusted = trust_proxy && peer.to_canonical().is_loopback();
    Visitor {
        address: trusted.then(forwarded).flatten().unwrap_or(peer),
        user_agent: text(header::USER_AGENT),
        origin: text(header::ORIGIN),
        sent_scratch_login: text(header::COOKIE).starts_with("scratchsessionsid="),
    }
}
