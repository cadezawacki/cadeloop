//! M2: native HTTP/1.1 + ASGI 3.0 engine (R-080..R-086).
//!
//! Parsing happens in-cell over the recv slot via `cadeloop_core::http`
//! (pure C/Rust — no Python in the critical section); ASGI dispatch runs
//! in phase 2. The response head/body are serialized into the transport's
//! corked write queue as plain Rust bytes — the hot path materializes NO
//! Python objects for the wire format (R-084).
//!
//! Task fast path (R-056): the app coroutine is stepped EAGERLY with
//! `PyIter_Send`. A request that completes without suspending allocates
//! zero asyncio Tasks and zero Futures; `send()` returns a shared
//! singleton completed-awaitable, so steady-state keep-alive requests are
//! allocation-free outside the scope dict itself. Only a coroutine that
//! actually suspends gets a continuation driver (`AppTask`) registered on
//! the awaited future. `Config(eager_tasks=False)` switches to stdlib
//! `asyncio.Task` wrapping instead (§16 escape hatch).
//!
//! Request lifecycle: a request's turn on its connection ends when its
//! response completes, as at uvicorn's on_response_complete -- not when its
//! app coroutine returns. A coroutine that runs on past its response
//! (Starlette runs a BackgroundTask inside the app call) continues as a
//! detached request (`net::Detached`), which a graceful shutdown waits for
//! and then cancels; the next request on the connection starts at once,
//! and a close-delimited response is closed at once (ADR-18 addendum). The
//! pump loop stays iterative (no recursion on pipelined bursts).

use std::collections::VecDeque;

use cadeloop_core::http::{has_token, HttpParser, Limits, ParseError, Request};
use pyo3::exceptions::{
    PyBrokenPipeError, PyConnectionResetError, PyKeyboardInterrupt, PyRuntimeError, PySystemExit,
};
use pyo3::ffi;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyList, PyString};
use pyo3::{PyTraverseError, PyVisit};

use crate::coreloop::CoreLoop;
use crate::net::{self, NetState};

// --------------------------------------------------------------------- //
// connection state                                                      //
// --------------------------------------------------------------------- //

#[derive(PartialEq, Eq, Clone, Copy, Debug)]
pub(crate) enum RespPhase {
    /// Awaiting `http.response.start`.
    Idle,
    /// Start received; head buffered until the first body chunk decides
    /// content-length vs chunked framing (R-084).
    Started,
    /// Streaming body (chunked, caller-framed, or close-delimited).
    Streaming,
    /// Body complete, terminating chunk withheld: the application said it
    /// would send trailers, so the last chunk and the trailer fields have
    /// to go out together (ASGI `http.response.trailers`).
    AwaitingTrailers,
    /// Response fully written.
    Done,
}

pub(crate) struct HttpConn {
    pub(crate) app: Py<PyAny>,
    /// Facade loop: create_future for receive() waiters, create_task for
    /// the non-eager path.
    pub(crate) pyloop: Py<PyAny>,
    /// Lifespan state dict (R-081): shallow-copied into every scope.
    pub(crate) state: Py<PyAny>,
    pub(crate) parser: HttpParser,
    /// Parsed-but-undispatched requests (pipelined; drained sequentially,
    /// R-085).
    pub(crate) pending: VecDeque<Request>,
    /// Bytes retained by `pending`, against MAX_PIPELINE_BYTES.
    pub(crate) pending_bytes: usize,
    /// Reading was stopped because the pipeline budget was spent.
    pub(crate) pipeline_paused: bool,
    /// A request is being processed (its app coroutine has not returned).
    pub(crate) active: bool,
    pub(crate) keep_alive: bool,
    pub(crate) resp: RespPhase,
    pub(crate) resp_head: Vec<u8>,
    /// A pipelined head expects `100 Continue` while earlier requests are
    /// still unanswered: owed once every response ahead of it is complete
    /// (`continue_now_or_later`).
    pub(crate) continue_deferred: bool,
    /// http.response.start carried a content-length header.
    pub(crate) resp_started_with_length: bool,
    /// ... and a `connection` header of the application's own.
    pub(crate) resp_app_connection: bool,
    /// Its parsed value, enforced across every body message.
    pub(crate) resp_declared_length: Option<u64>,
    /// Body bytes handed to the wire so far for the active response.
    pub(crate) resp_body_sent: u64,
    /// Streaming without chunked framing (caller CL or close-delimited).
    pub(crate) raw_stream: bool,
    /// Active request is HEAD: body bytes are suppressed on the wire.
    pub(crate) active_head: bool,
    /// Response status forbids a body (RFC 7230 3.3.2: 1xx, 204, 304).
    /// Like `active_head` this suppresses body bytes, and additionally
    /// suppresses the framing headers themselves.
    pub(crate) resp_bodyless: bool,
    /// 205 Reset Content: body bytes suppressed like `resp_bodyless`, but
    /// the empty payload still has to be framed (RFC 7231 6.3.6).
    pub(crate) resp_empty: bool,
    /// The zero-length chunk that introduces the trailer section has
    /// been written, so further trailer messages append fields only.
    pub(crate) trailers_started: bool,
    /// `http.response.start` set `trailers: True`. Only honored when the
    /// response is genuinely chunked -- HTTP/1.1 carries trailers in the
    /// chunked terminator and nowhere else, so a caller-framed or
    /// close-delimited response has no place to put them.
    pub(crate) resp_trailers: bool,
    /// Active request's HTTP minor version (0 => chunked is unavailable).
    pub(crate) active_minor: u8,
    /// Body of the ACTIVE request, taken by the first `receive()`.
    pub(crate) req_body: Option<Vec<u8>>,
    /// A parse error's serialized response, parked while earlier
    /// pipelined requests are still owed theirs: the 400 has a position
    /// in the response order like any other response, and writing it the
    /// moment the parse failed handed it to the client as (or spliced
    /// into) the answer to a different request. `finish_request` releases
    /// it once everything ahead of it has been answered.
    pub(crate) deferred_error: Option<Vec<u8>>,
    pub(crate) disconnected: bool,
    /// Pending receive() waiters, in call order. A queue, not a slot:
    /// concurrent receive() calls each park here, and parking the second
    /// by displacing the first left the displaced awaiter pending
    /// forever. On disconnect every waiter resolves; a WS wake delivers
    /// one inbox message per waiter (the surplus re-park).
    pub(crate) recv_waiters: VecDeque<Py<PyAny>>,
    /// R-084: ASGI producers parked because the write queue crossed its
    /// high-water mark, in call order; every one is resolved when the
    /// queue drains below the low-water mark (or when the connection
    /// dies). A queue, not a slot, for the reason `recv_waiters` is one:
    /// concurrent websocket.send calls on one socket are ordinary (a
    /// broadcast task and a heartbeat task, say), and parking each send
    /// by displacing the previous one wrote every frame but resumed only
    /// the last sender -- the displaced ones stayed pending until the
    /// app's own timeout, or until the collector destroyed their tasks,
    /// which nothing else kept alive.
    pub(crate) drain_waiters: VecDeque<Py<PyAny>>,
    /// Monotonic per-request counter, bumped each time a request is
    /// dispatched on this connection. The `receive`/`send` callables handed
    /// to the app capture the value current at dispatch; a call whose epoch
    /// no longer matches belongs to a request that has already finished
    /// (the app retained the callable into a later task), and is refused
    /// rather than allowed to steal the current request's body or splice
    /// bytes into its response. R-083 previously cached ONE receive/send
    /// per connection and reused it for every request, so a retained
    /// callable silently operated on whatever request was current.
    pub(crate) req_epoch: u64,
    /// Suspended continuation (eager path) — kept alive here.
    pub(crate) driver: Option<Py<AppTask>>,
    /// The asyncio Task running the active request (non-eager path), so a
    /// graceful shutdown can cancel it before lifespan.shutdown, as it
    /// cancels `driver` (`http_request_drivers`).
    pub(crate) task: Option<Py<PyAny>>,
    pub(crate) eager: bool,
    // --- R-080 idle/head timeouts (0 = disabled), driven by http_sweep --
    pub(crate) head_timeout_ns: u64,
    pub(crate) idle_timeout_ns: u64,
    /// WebSocket keepalive: a Ping after this long without an inbound
    /// frame, and the connection failed (1011) when nothing at all arrives
    /// within the timeout after it. 0 disables either.
    pub(crate) ws_ping_interval_ns: u64,
    pub(crate) ws_ping_timeout_ns: u64,
    /// Bumped when a request COMPLETES (finish_request); the sweep
    /// re-anchors an Idle connection whose activity moved between sweeps,
    /// so a fast request served wholly between two sweeps does not look
    /// idle. Deliberately NOT bumped per recv: counting raw bytes as
    /// activity let a slowloris reset the idle deadline forever (a `\r\n`
    /// or one body byte every sweep), so neither the pre-request CRLF
    /// trickle nor a dripped request body ever timed out. "Idle" means "no
    /// request finished", not "no byte arrived".
    pub(crate) activity: u32,
    /// Sweep bookkeeping: last observed phase (0 idle / 1 head / 2 busy),
    /// activity snapshot, and the anchor timestamp for the current phase.
    pub(crate) sweep_phase: u8,
    pub(crate) sweep_seen: u32,
    pub(crate) sweep_anchor_ns: u64,
    /// The parser's `body_received` when the upload phase was last
    /// anchored: how much of the body arrived since is the progress the
    /// sweep holds against `BODY_MIN_RATE`.
    pub(crate) sweep_body_mark: u64,
    /// Any byte at all has arrived on this connection.
    ///
    /// Before the first one the parser reports `in_head() == false`
    /// simply because no message has started, and treating that as
    /// keep-alive IDLE let a client connect and send nothing: with
    /// `keepalive_idle=0` the connection never expired, and with the
    /// defaults it sat for 75s rather than the 5s the slow-request limit
    /// exists to enforce.
    ///
    /// BYTES, not a completed request. The first version of this flag was
    /// set when a whole request had been parsed -- which for a request
    /// with a BODY means after the upload finishes -- so the connection
    /// stayed in the head phase for the whole upload, and since body
    /// activity deliberately does not re-anchor that phase (the slowloris
    /// rule), every upload longer than `request_line_timeout` was 408ed
    /// while it was actively sending.
    pub(crate) saw_bytes: bool,
    // --- R-140 access log (populated only while a sink is installed) ---
    pub(crate) log_method: &'static str,
    pub(crate) log_target: Vec<u8>,
    pub(crate) log_status: u16,
    pub(crate) log_start_ns: u64,
    /// The peer as the native access log prints it (`ip:port`), worked out
    /// at the connection's first logged request; empty until then.
    pub(crate) log_client: Box<str>,
    // --- R-087 WebSocket mode -----------------------------------------
    /// Socket bytes received after an upgrade head, before (or while) the
    /// WS session runs — fed to the frame parser on accept.
    pub(crate) ws_trailing: Vec<u8>,
    /// Some(_) once the connection is a WebSocket session.
    pub(crate) ws: Option<Box<WsConn>>,
    /// R-059: Some(_) on TLS-terminated connections.
    pub(crate) tls: Option<Box<TlsState>>,
}

/// R-059 native TLS termination: OpenSSL via the interpreter's own _ssl
/// (SSLContext.wrap_bio over a MemoryBIO pair) driven from Rust in
/// phase 2 — full SSLContext fidelity, zero new dependencies, and none
/// of asyncio.sslproto's Python-side state machine. Outbound plaintext
/// stages here; a TlsFlush event encrypts it at the wire boundary.
/// One connection's TLS session: OpenSSL through Python's `ssl` module
/// (an `SSLContext` was given), or rustls (cadeloop loaded the
/// certificate itself; ADR-51).
pub(crate) enum TlsSession {
    OpenSsl {
        sslobj: Py<PyAny>,
        inbio: Py<PyAny>,
        outbio: Py<PyAny>,
    },
    #[cfg(feature = "rustls")]
    Rustls(Box<rustls::ServerConnection>),
}

pub(crate) struct TlsState {
    pub(crate) session: TlsSession,
    pub(crate) handshaking: bool,
    pub(crate) staged: Vec<u8>,
    pub(crate) close_after: bool,
    /// A `close_notify` alert has been produced for this session (R-059).
    /// Until it has, `http_close_after_write` defers the socket shutdown
    /// so the alert can be queued ahead of it.
    pub(crate) shutdown_sent: bool,
}

/// R-087 per-connection WebSocket session state.
pub(crate) struct WsConn {
    pub(crate) rx: cadeloop_core::ws::WsRx,
    /// Assembled inbound ASGI events awaiting receive().
    pub(crate) inbox: std::collections::VecDeque<WsMsg>,
    /// Bytes held by `inbox`, against WS_MAX_INBOX.
    pub(crate) inbox_bytes: usize,
    /// Frames parsed off the wire and not yet admitted to `inbox`,
    /// because it was full when they arrived (see `ws_admit`). A
    /// compressed message waits here still compressed, so what one read
    /// can leave behind is bounded by the size of the read.
    pub(crate) held: std::collections::VecDeque<cadeloop_core::ws::WsEvent>,
    /// Reading was stopped because the inbox budget was spent.
    pub(crate) inbox_paused: bool,
    /// App accepted the connection (101 sent).
    pub(crate) accepted: bool,
    /// Server sent (or queued) a close frame.
    pub(crate) closing: bool,
    /// The application itself sent websocket.close. A send after that is
    /// its own protocol error; `closing` for any other reason (the peer's
    /// close frame, a protocol failure, the 1012 drain) is the connection
    /// going away under it.
    pub(crate) app_closed: bool,
    /// websocket.connect delivered to the app.
    pub(crate) connect_sent: bool,
    /// Client's Sec-WebSocket-Key (accept-key derivation at accept time).
    pub(crate) key: Vec<u8>,
    /// Subprotocols the client offered, in offer order. RFC 6455 4.1
    /// allows the server to select one of *these* or none at all;
    /// browsers fail the connection outright on anything else, which
    /// looks like a clean handshake on the server and an instant
    /// disconnect on the client.
    pub(crate) offered: Vec<String>,
    /// Close code the peer sent (or we failed with). Survives teardown in
    /// `NetState.ws_orphans` so a receive() that arrives after the
    /// connection is gone still reports what actually happened.
    pub(crate) close_code: Option<u16>,
    /// The `Sec-WebSocket-Extensions` value to answer with, when the
    /// client offered permessage-deflate in a form this server takes and
    /// compression is enabled. Sent, and acted on, at accept.
    pub(crate) deflate_response: Option<String>,
    /// permessage-deflate is in effect: outbound messages may be sent
    /// compressed, inbound ones may arrive so.
    pub(crate) deflate: bool,
    /// Bumped by every read on the accepted session: what the keepalive
    /// sweep takes as a sign of life from the peer (frames, a Pong among
    /// them, arrive in reads).
    pub(crate) rx_reads: u32,
    /// Keepalive bookkeeping (`http_sweep`): `rx_reads` as last seen, when
    /// that last changed, and when the outstanding Ping went out (0: none
    /// is outstanding).
    pub(crate) ping_seen: u32,
    pub(crate) ping_anchor_ns: u64,
    pub(crate) ping_sent_ns: u64,
}

/// Outbound WebSocket messages shorter than this are not compressed: the
/// saving is a few hundred bytes at most, for the same call overhead.
const WS_DEFLATE_MIN: usize = 1024;
/// ...nor are ones longer than this. Compression runs on the loop's
/// thread, at something like 100-200 MB/s; a megabyte is already several
/// milliseconds during which nothing else is served, and payloads of that
/// size are usually binary data that is compressed already.
const WS_DEFLATE_MAX: usize = 1024 * 1024;
/// From this size the GIL is released while compressing.
const WS_DEFLATE_DETACH: usize = 32 * 1024;

/// `payload` as a WebSocket message frame, compressed if that is in
/// effect for the connection, the size is in range, and it actually
/// comes out smaller (random or already-compressed data does not, and is
/// sent as it is: the extension lets each message choose).
fn ws_frame_maybe_deflated(
    py: Python<'_>,
    core: &CoreLoop,
    deflate: bool,
    opcode: u8,
    payload: &[u8],
) -> Option<Vec<u8>> {
    use cadeloop_core::ws;
    if !deflate || payload.len() < WS_DEFLATE_MIN || payload.len() > WS_DEFLATE_MAX {
        return None;
    }
    // Busy only if a message is being compressed on another thread of
    // this same loop, which does not happen; if it somehow is, send plain.
    let mut slot = core.ws_deflater.try_lock().ok()?;
    let deflater = slot.get_or_insert_with(ws::Deflater::new);
    if payload.len() >= WS_DEFLATE_DETACH {
        py.detach(|| deflater.frame_message(opcode, payload))
    } else {
        deflater.frame_message(opcode, payload)
    }
}

/// R-087: default cap on an assembled inbound message (1009 beyond it).
const WS_MAX_MESSAGE: usize = 1 << 20;

/// Aggregate cap on assembled-but-undelivered WebSocket messages
/// (R-087). WS_MAX_MESSAGE bounds ONE message; this bounds the queue of
/// them, which individually valid sub-limit messages could otherwise
/// grow without end.
const WS_MAX_INBOX: usize = 4 << 20;

pub(crate) enum WsMsg {
    Text(String),
    Binary(Vec<u8>),
    Disconnect(u16),
}

impl WsMsg {
    /// Payload bytes this message holds, for the inbox budget.
    /// What this message costs against `WS_MAX_INBOX`.
    ///
    /// Payload PLUS a fixed per-message charge, so the budget bounds the
    /// queue by depth as well as by bytes. Charging payload alone left a
    /// hole the size of the whole queue: zero-length text and binary
    /// frames are perfectly valid, cost nothing under a byte-only budget,
    /// and an endpoint whose app is slow to call receive() would accept
    /// an unlimited stream of them until the worker died. The charge also
    /// covers what a message really occupies -- a String/Vec header, a
    /// VecDeque slot, and the Python dict receive() builds from it --
    /// none of which is zero for an empty frame.
    ///
    /// Push and pop both go through here; when they did not, the two
    /// sides could drift.
    pub(crate) fn charge(&self) -> usize {
        const PER_MESSAGE: usize = 256;
        let payload = match self {
            WsMsg::Text(s) => s.len(),
            WsMsg::Binary(b) => b.len(),
            WsMsg::Disconnect(_) => 0,
        };
        payload + PER_MESSAGE
    }
}

impl HttpConn {
    pub(crate) fn new(
        app: Py<PyAny>,
        pyloop: Py<PyAny>,
        state: Py<PyAny>,
        limits: Limits,
        eager: bool,
        tuning: net::HttpTuning,
    ) -> Self {
        HttpConn {
            app,
            pyloop,
            state,
            parser: HttpParser::new(limits),
            pending: VecDeque::new(),
            pending_bytes: 0,
            pipeline_paused: false,
            active: false,
            keep_alive: true,
            resp: RespPhase::Idle,
            resp_head: Vec::new(),
            continue_deferred: false,
            resp_started_with_length: false,
            resp_app_connection: false,
            resp_declared_length: None,
            resp_body_sent: 0,
            raw_stream: false,
            active_head: false,
            resp_bodyless: false,
            resp_empty: false,
            resp_trailers: false,
            trailers_started: false,
            active_minor: 1,
            req_body: None,
            deferred_error: None,
            disconnected: false,
            recv_waiters: VecDeque::new(),
            drain_waiters: VecDeque::new(),
            req_epoch: 0,
            driver: None,
            task: None,
            eager,
            head_timeout_ns: tuning.head_timeout_ns,
            idle_timeout_ns: tuning.idle_timeout_ns,
            ws_ping_interval_ns: tuning.ws_ping_interval_ns,
            ws_ping_timeout_ns: tuning.ws_ping_timeout_ns,
            activity: 0,
            sweep_phase: 0,
            sweep_seen: 0,
            sweep_anchor_ns: 0,
            sweep_body_mark: 0,
            saw_bytes: false,
            log_method: "",
            log_target: Vec::new(),
            log_status: 0,
            log_start_ns: 0,
            log_client: "".into(),
            ws_trailing: Vec::new(),
            ws: None,
            tls: None,
        }
    }

    pub(crate) fn take_recv_waiters(&mut self) -> VecDeque<Py<PyAny>> {
        std::mem::take(&mut self.recv_waiters)
    }

    pub(crate) fn take_drain_waiters(&mut self) -> VecDeque<Py<PyAny>> {
        std::mem::take(&mut self.drain_waiters)
    }

    /// The pipeline queue is at its depth or byte budget.
    pub(crate) fn pipeline_full(&self) -> bool {
        self.pending.len() >= MAX_PIPELINE_DEPTH || self.pending_bytes >= MAX_PIPELINE_BYTES
    }

    /// Drained far enough below the budget to start reading again. The
    /// gap is deliberate: resuming exactly at the limit would toggle the
    /// recv on and off for every single request.
    pub(crate) fn pipeline_drained(&self) -> bool {
        self.pending.len() * 2 < MAX_PIPELINE_DEPTH && self.pending_bytes * 2 < MAX_PIPELINE_BYTES
    }
}

/// R-085 pipeline budget: how many parsed-but-undispatched requests a
/// single connection may hold, and how many bytes they may retain.
///
/// Without these a client can pipeline an unbounded burst behind one slow
/// request -- the receive path keeps reposting reads and every parsed
/// request is retained in full (URL, headers, body) -- and grow
/// `conn.pending` until the worker dies. Reading is paused at the limit
/// and resumed as the queue drains, so the backlog ends up in the peer's
/// send buffer and the kernel's receive window instead of our heap.
pub(crate) const MAX_PIPELINE_DEPTH: usize = 64;
pub(crate) const MAX_PIPELINE_BYTES: usize = 1 << 20;

/// In-cell: feed received bytes into the parser. Parse errors are
/// answered entirely in-cell by the caller (R-086).
pub(crate) struct FeedOutcome {
    /// Phase 2 must run the request pump.
    pub pump: bool,
    /// The pipeline budget is spent: stop reading until it drains.
    pub pause_reading: bool,
    /// A head carried `Expect: 100-continue` and the interim response is
    /// owed to the client (RFC 7231 5.1.1).
    pub owes_continue: bool,
    /// Bytes buffered after an upgrade head (before the WS session is
    /// dispatched) exceeded WS_MAX_MESSAGE: the caller tears the
    /// connection down (see `conn_feed`).
    pub oversize_ws_trailing: bool,
}

pub(crate) fn conn_feed(conn: &mut HttpConn, data: &[u8]) -> Result<FeedOutcome, ParseError> {
    // NB: receiving bytes is NOT "activity" for the idle sweep (see the
    // `activity` field). Bumping it here reset the keep-alive idle deadline
    // on every recv, so a drip of `\r\n`s before a request line, or a
    // byte-at-a-time request body, held the connection open indefinitely --
    // the slowloris the R-080 timeouts exist to stop. Only a completed
    // request re-anchors idle.
    conn.saw_bytes = true;
    let fed = conn.parser.feed(data);
    // Drained BEFORE the error check: the parser keeps requests that
    // completed ahead of the malformed bytes, and each is still owed a
    // response in its position -- before the 400. Propagating the error
    // first dropped them, and the client read the 400 as the answer to
    // the first request it was still waiting on.
    while let Some(req) = conn.parser.next_request() {
        conn.pending_bytes += req.queued_size();
        conn.pending.push_back(req);
    }
    if conn.continue_deferred && !conn.parser.expecting_body() {
        // Its body came without the interim response: none is owed now.
        conn.continue_deferred = false;
    }
    let mut oversize_ws_trailing = false;
    if let Some(offset) = fed? {
        // Upgrade head complete (R-087): bytes past it are NOT HTTP —
        // they belong to the upgraded protocol (early client WS frames).
        //
        // The upgrade's own request sits in `pending` until it is
        // dispatched, and until then `conn.ws` is None, so these bytes
        // land here rather than in `ws_ingest` -- outside every read
        // budget the pipeline queue enforces. Left uncapped, a client that
        // pipelined the upgrade behind a slow request could stream
        // unbounded bytes into `ws_trailing` (measured: 400 MiB sent grew
        // RSS ~795 MiB). Cap it exactly like `ws_ingest`'s pre-accept
        // buffer: more than a whole message buffered before the handshake
        // is even served is abusive, and the caller tears the connection
        // down rather than grow the heap without bound.
        let trailing = &data[offset..];
        if conn.ws_trailing.len() + trailing.len() > WS_MAX_MESSAGE {
            conn.ws_trailing = Vec::new();
            oversize_ws_trailing = true;
        } else {
            conn.ws_trailing.extend_from_slice(trailing);
        }
    }
    Ok(FeedOutcome {
        pump: !conn.pending.is_empty() && !conn.active,
        pause_reading: conn.pipeline_full(),
        owes_continue: conn.parser.take_owes_continue(),
        oversize_ws_trailing,
    })
}

/// RFC 7231 5.1.1 interim response. Sent as soon as a head asking for it
/// is parsed, before the body: that is the whole point of the
/// expectation, and a client that does not get it waits out its own
/// continue timeout before sending -- a fixed stall on every upload for
/// the clients that use it, and an indefinite one for the strict ones.
pub(crate) const CONTINUE_RESPONSE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";

/// Whether a head that expects `100 Continue` may have it now. The
/// interim response shares the connection's one ordered byte stream, so
/// written while an earlier request was still being answered it landed
/// inside that response -- in the middle of a streamed body, corrupting
/// its chunked framing or shifting a content-length one -- or ahead of
/// it, where the client takes it for the earlier request's interim
/// response. Such a head's 100 is deferred until everything ahead of it
/// is answered (`finish_request`), not skipped: a strict client never
/// sends the body without it.
pub(crate) fn continue_now_or_later(conn: &mut HttpConn) -> bool {
    if !conn.active && conn.pending.is_empty() {
        return true;
    }
    conn.continue_deferred = true;
    false
}

/// R-086, shared by the plaintext and TLS ingest paths: answer a parse
/// error in its pipeline position. An idle connection is answered (and
/// close-marked) immediately; while earlier requests are active or
/// queued, the response parks on the connection instead and
/// `finish_request` releases it once the last of them has been answered.
/// Returns whether the caller should pump -- valid requests drained from
/// the same buffer still get served ahead of the parked 400. The parser
/// is dead either way, so later bytes change nothing, and a second error
/// from them must not displace the parked response: both callers keep
/// reading while the 400 is parked (so a peer that leaves is still seen)
/// but no longer parse what arrives.
pub(crate) fn conn_parse_failed(
    py: Python<'_>,
    net: &mut NetState,
    backend: net::Backend<'_>,
    tid: u64,
    err: ParseError,
) -> bool {
    let Some(conn) = net.http_conn_mut(tid) else { return false };
    if conn.deferred_error.is_some() {
        return false;
    }
    let minor = conn.parser.http_version().map(|(_, m)| m).unwrap_or(1);
    let resp = error_response(err, minor);
    if conn.active || !conn.pending.is_empty() {
        let pump = !conn.active;
        conn.deferred_error = Some(resp);
        pump
    } else {
        net::http_enqueue(py, net, backend, tid, resp);
        net::http_close_after_write(py, net, backend, tid);
        false
    }
}

/// In-cell: serialized minimal error response (400/413/414/431/500).
/// `minor` is the failing request's parsed HTTP minor version -- a strict
/// HTTP/1.0 client can reject an HTTP/1.1 status line. Callers that
/// cannot know it (no version ever parsed) pass 1.
/// The common case: an error on a connection whose active request's
/// version is already recorded.
pub(crate) fn error_response_for(conn: &HttpConn, err: ParseError) -> Vec<u8> {
    error_response(err, conn.active_minor)
}

pub(crate) fn error_response(err: ParseError, minor: u8) -> Vec<u8> {
    let reason = err.reason;
    // The status line always has major version 1 and a minor of 0 or 1.
    // `minor` is read from llhttp's partially-parsed state, which on a
    // malformed version line ("HTTP/1.9", "HTTP/0.9", "HTTP/2.0") is the
    // bogus digit it saw -- emitting e.g. "HTTP/1.9 400" is itself an
    // invalid status line. Anything >= 1 answers as HTTP/1.1.
    let minor = if minor >= 1 { 1 } else { 0 };
    format!(
        "HTTP/1.{} {} {}\r\nserver: cadeloop\r\ncontent-type: text/plain\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        minor,
        err.status,
        status_text(err.status),
        reason.len(),
        reason
    )
    .into_bytes()
}

fn status_text(code: u16) -> &'static str {
    match code {
        100 => "Continue",
        101 => "Switching Protocols",
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        206 => "Partial Content",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        304 => "Not Modified",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        412 => "Precondition Failed",
        413 => "Payload Too Large",
        414 => "URI Too Long",
        415 => "Unsupported Media Type",
        422 => "Unprocessable Entity",
        426 => "Upgrade Required",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        505 => "HTTP Version Not Supported",
        _ => "",
    }
}

// --------------------------------------------------------------------- //
// Date header cache (R-084: regenerated once per second)                //
// --------------------------------------------------------------------- //

fn build_date_line(unix_secs: u64) -> Vec<u8> {
    // civil-from-days (Howard Hinnant's algorithm), no chrono dependency.
    let days = (unix_secs / 86400) as i64;
    let secs = unix_secs % 86400;
    let (h, m, s) = (secs / 3600, (secs / 60) % 60, secs % 60);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    let weekday = (days + 4).rem_euclid(7); // 1970-01-01 = Thursday
    const DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] =
        ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    format!(
        "date: {}, {:02} {} {} {:02}:{:02}:{:02} GMT\r\n",
        DAYS[weekday as usize],
        d,
        MONTHS[(month - 1) as usize],
        year,
        h,
        m,
        s
    )
    .into_bytes()
}

/// In-cell date lookup: cached per whole second in NetState (R-084).
pub(crate) fn date_line(net: &mut NetState, unix_secs: u64) -> &[u8] {
    if net.http_date_secs != unix_secs || net.http_date_line.is_empty() {
        net.http_date_secs = unix_secs;
        net.http_date_line = build_date_line(unix_secs);
    }
    &net.http_date_line
}

// --------------------------------------------------------------------- //
// scope construction (R-081, R-082)                                     //
// --------------------------------------------------------------------- //

static EMPTY_BYTES: PyOnceLock<Py<PyBytes>> = PyOnceLock::new();
static SLASH_BYTES: PyOnceLock<Py<PyBytes>> = PyOnceLock::new();
static COMPLETED: PyOnceLock<Py<CompletedAwaitable>> = PyOnceLock::new();

/// Cached immutable `Py<PyBytes>` for the most frequent lowercased HTTP/WS
/// header names so `build_scope` reuses existing `bytes` objects (one INCREF)
/// instead of allocating 4-15 `PyBytes` objects per request.
struct HeaderBytesCache {
    host: Py<PyBytes>,
    user_agent: Py<PyBytes>,
    accept: Py<PyBytes>,
    connection: Py<PyBytes>,
    content_type: Py<PyBytes>,
    content_length: Py<PyBytes>,
    accept_encoding: Py<PyBytes>,
    accept_language: Py<PyBytes>,
    cache_control: Py<PyBytes>,
    cookie: Py<PyBytes>,
    authorization: Py<PyBytes>,
    origin: Py<PyBytes>,
    referer: Py<PyBytes>,
    x_forwarded_for: Py<PyBytes>,
    x_forwarded_proto: Py<PyBytes>,
    x_real_ip: Py<PyBytes>,
    x_request_id: Py<PyBytes>,
    upgrade: Py<PyBytes>,
    sec_websocket_key: Py<PyBytes>,
    sec_websocket_version: Py<PyBytes>,
    sec_websocket_extensions: Py<PyBytes>,
    sec_websocket_protocol: Py<PyBytes>,
    if_none_match: Py<PyBytes>,
    if_modified_since: Py<PyBytes>,
    pragma: Py<PyBytes>,
    te: Py<PyBytes>,
    range: Py<PyBytes>,
    expect: Py<PyBytes>,
}

static HEADER_BYTES: PyOnceLock<HeaderBytesCache> = PyOnceLock::new();

impl HeaderBytesCache {
    fn get(py: Python<'_>) -> &Self {
        HEADER_BYTES.get_or_init(py, || HeaderBytesCache {
            host: PyBytes::new(py, b"host").unbind(),
            user_agent: PyBytes::new(py, b"user-agent").unbind(),
            accept: PyBytes::new(py, b"accept").unbind(),
            connection: PyBytes::new(py, b"connection").unbind(),
            content_type: PyBytes::new(py, b"content-type").unbind(),
            content_length: PyBytes::new(py, b"content-length").unbind(),
            accept_encoding: PyBytes::new(py, b"accept-encoding").unbind(),
            accept_language: PyBytes::new(py, b"accept-language").unbind(),
            cache_control: PyBytes::new(py, b"cache-control").unbind(),
            cookie: PyBytes::new(py, b"cookie").unbind(),
            authorization: PyBytes::new(py, b"authorization").unbind(),
            origin: PyBytes::new(py, b"origin").unbind(),
            referer: PyBytes::new(py, b"referer").unbind(),
            x_forwarded_for: PyBytes::new(py, b"x-forwarded-for").unbind(),
            x_forwarded_proto: PyBytes::new(py, b"x-forwarded-proto").unbind(),
            x_real_ip: PyBytes::new(py, b"x-real-ip").unbind(),
            x_request_id: PyBytes::new(py, b"x-request-id").unbind(),
            upgrade: PyBytes::new(py, b"upgrade").unbind(),
            sec_websocket_key: PyBytes::new(py, b"sec-websocket-key").unbind(),
            sec_websocket_version: PyBytes::new(py, b"sec-websocket-version").unbind(),
            sec_websocket_extensions: PyBytes::new(py, b"sec-websocket-extensions").unbind(),
            sec_websocket_protocol: PyBytes::new(py, b"sec-websocket-protocol").unbind(),
            if_none_match: PyBytes::new(py, b"if-none-match").unbind(),
            if_modified_since: PyBytes::new(py, b"if-modified-since").unbind(),
            pragma: PyBytes::new(py, b"pragma").unbind(),
            te: PyBytes::new(py, b"te").unbind(),
            range: PyBytes::new(py, b"range").unbind(),
            expect: PyBytes::new(py, b"expect").unbind(),
        })
    }

    /// Return a new owned `*mut PyObject` (`bytes`) for a lowercased header name.
    #[inline]
    fn name_ptr(&self, py: Python<'_>, name: &[u8]) -> *mut ffi::PyObject {
        let cached: Option<&Py<PyBytes>> = match name.len() {
            2 => (name == b"te").then_some(&self.te),
            4 => (name == b"host").then_some(&self.host),
            5 => (name == b"range").then_some(&self.range),
            6 => match name {
                b"accept" => Some(&self.accept),
                b"cookie" => Some(&self.cookie),
                b"origin" => Some(&self.origin),
                b"pragma" => Some(&self.pragma),
                b"expect" => Some(&self.expect),
                _ => None,
            },
            7 => match name {
                b"referer" => Some(&self.referer),
                b"upgrade" => Some(&self.upgrade),
                _ => None,
            },
            9 => (name == b"x-real-ip").then_some(&self.x_real_ip),
            10 => match name {
                b"user-agent" => Some(&self.user_agent),
                b"connection" => Some(&self.connection),
                _ => None,
            },
            12 => match name {
                b"content-type" => Some(&self.content_type),
                b"x-request-id" => Some(&self.x_request_id),
                _ => None,
            },
            13 => match name {
                b"cache-control" => Some(&self.cache_control),
                b"authorization" => Some(&self.authorization),
                b"if-none-match" => Some(&self.if_none_match),
                _ => None,
            },
            14 => (name == b"content-length").then_some(&self.content_length),
            15 => match name {
                b"accept-encoding" => Some(&self.accept_encoding),
                b"accept-language" => Some(&self.accept_language),
                b"x-forwarded-for" => Some(&self.x_forwarded_for),
                _ => None,
            },
            17 => match name {
                b"x-forwarded-proto" => Some(&self.x_forwarded_proto),
                b"sec-websocket-key" => Some(&self.sec_websocket_key),
                b"if-modified-since" => Some(&self.if_modified_since),
                _ => None,
            },
            21 => (name == b"sec-websocket-version").then_some(&self.sec_websocket_version),
            22 => (name == b"sec-websocket-protocol").then_some(&self.sec_websocket_protocol),
            24 => (name == b"sec-websocket-extensions").then_some(&self.sec_websocket_extensions),
            _ => None,
        };
        if let Some(obj) = cached {
            return obj.clone_ref(py).into_ptr();
        }
        unsafe { ffi::PyBytes_FromStringAndSize(name.as_ptr().cast(), name.len() as ffi::Py_ssize_t) }
    }
}

#[cfg(windows)]
fn win_dict_new_presized() -> Option<unsafe extern "C" fn(ffi::Py_ssize_t) -> *mut ffi::PyObject> {
    static FN: std::sync::OnceLock<Option<unsafe extern "C" fn(ffi::Py_ssize_t) -> *mut ffi::PyObject>> =
        std::sync::OnceLock::new();
    *FN.get_or_init(|| {
        unsafe extern "system" {
            fn GetModuleHandleA(lp_module_name: *const std::ffi::c_char) -> *mut std::ffi::c_void;
            fn GetProcAddress(
                h_module: *mut std::ffi::c_void,
                lp_proc_name: *const std::ffi::c_char,
            ) -> *const std::ffi::c_void;
        }
        #[cfg(Py_3_13)]
        const DLL: &std::ffi::CStr = c"python313.dll";
        #[cfg(all(Py_3_12, not(Py_3_13)))]
        const DLL: &std::ffi::CStr = c"python312.dll";
        #[cfg(not(Py_3_12))]
        const DLL: &std::ffi::CStr = c"python311.dll";
        // SAFETY: `GetModuleHandleA` borrows an already-loaded interpreter DLL
        // without changing its refcount; `_PyDict_NewPresized` is a CPython
        // `PyAPI_FUNC(PyObject *)(Py_ssize_t)` with C ABI in 3.11-3.13.
        unsafe {
            let hmod = GetModuleHandleA(DLL.as_ptr());
            if hmod.is_null() {
                return None;
            }
            let sym = GetProcAddress(hmod, c"_PyDict_NewPresized".as_ptr());
            if sym.is_null() {
                return None;
            }
            Some(std::mem::transmute::<
                *const std::ffi::c_void,
                unsafe extern "C" fn(ffi::Py_ssize_t) -> *mut ffi::PyObject,
            >(sym))
        }
    })
}

/// Allocate a dict sized up front for `minused` entries so inserting the
/// known ASGI keys never triggers a table resize/rehash.
#[inline]
fn presized_dict<'py>(py: Python<'py>, minused: ffi::Py_ssize_t) -> PyResult<Bound<'py, PyDict>> {
    #[cfg(not(windows))]
    let ptr = {
        unsafe extern "C" {
            fn _PyDict_NewPresized(minused: ffi::Py_ssize_t) -> *mut ffi::PyObject;
        }
        // SAFETY: GIL held; `_PyDict_NewPresized` is a CPython `PyAPI_FUNC`
        // exported in 3.11-3.13 returning a new dict or NULL on OOM.
        unsafe { _PyDict_NewPresized(minused) }
    };
    #[cfg(windows)]
    let ptr = unsafe {
        match win_dict_new_presized() {
            Some(f) => f(minused),
            None => ffi::PyDict_New(),
        }
    };
    if ptr.is_null() {
        return Err(PyErr::fetch(py));
    }
    Ok(unsafe { Bound::from_owned_ptr(py, ptr).cast_into_unchecked::<PyDict>() })
}

#[inline]
fn empty_bytes_ptr(py: Python<'_>) -> *mut ffi::PyObject {
    EMPTY_BYTES.get_or_init(py, || PyBytes::new(py, b"").unbind()).clone_ref(py).into_ptr()
}

#[inline]
fn slash_bytes_obj<'py>(py: Python<'py>) -> Bound<'py, PyBytes> {
    SLASH_BYTES.get_or_init(py, || PyBytes::new(py, b"/").unbind()).bind(py).clone()
}

fn method_obj<'py>(py: Python<'py>, m: &'static str) -> Bound<'py, PyString> {
    // R-082: common method strings are interned once.
    match m {
        "GET" => intern!(py, "GET").clone(),
        "POST" => intern!(py, "POST").clone(),
        "PUT" => intern!(py, "PUT").clone(),
        "DELETE" => intern!(py, "DELETE").clone(),
        "HEAD" => intern!(py, "HEAD").clone(),
        "OPTIONS" => intern!(py, "OPTIONS").clone(),
        "PATCH" => intern!(py, "PATCH").clone(),
        _ => PyString::new(py, m),
    }
}

/// The path with its `%XX` escapes decoded; borrowed as it is when it has
/// none, which is almost every request -- copying it anyway cost an
/// allocation per request for nothing.
fn percent_decode(path: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    if !path.contains(&b'%') {
        return std::borrow::Cow::Borrowed(path);
    }
    let mut out = Vec::with_capacity(path.len());
    let mut i = 0;
    while i < path.len() {
        if path[i] == b'%' && i + 2 < path.len() {
            let hi = (path[i + 1] as char).to_digit(16);
            let lo = (path[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push((hi * 16 + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(path[i]);
        i += 1;
    }
    std::borrow::Cow::Owned(out)
}

/// The ASGI two-item form of a transport address (see `build_scope`).
/// `wire_http` already pre-trims IPv6 tuples to `(host, port)`, so the fast
/// path is a single refcount increment without Python `len()` / indexing.
#[inline]
fn asgi_addr(py: Python<'_>, addr: Option<&Py<PyAny>>) -> PyResult<Py<PyAny>> {
    let Some(addr) = addr else { return Ok(py.None()) };
    let ptr = addr.as_ptr();
    if unsafe { ffi::PyTuple_CheckExact(ptr) != 0 && ffi::PyTuple_GET_SIZE(ptr) > 2 } {
        let a = unsafe { ffi::PyTuple_GET_ITEM(ptr, 0) };
        let b = unsafe { ffi::PyTuple_GET_ITEM(ptr, 1) };
        let tup = unsafe { ffi::PyTuple_New(2) };
        if tup.is_null() {
            return Err(PyErr::fetch(py));
        }
        unsafe {
            ffi::Py_INCREF(a);
            ffi::Py_INCREF(b);
            ffi::PyTuple_SET_ITEM(tup, 0, a);
            ffi::PyTuple_SET_ITEM(tup, 1, b);
            return Ok(Bound::from_owned_ptr(py, tup).unbind());
        }
    }
    Ok(addr.clone_ref(py))
}

fn build_scope<'py>(
    py: Python<'py>,
    req: &Request,
    peer: Option<&Py<PyAny>>,
    local: Option<&Py<PyAny>>,
    state: &Py<PyAny>,
    ws: bool,
    tls: bool,
) -> PyResult<Bound<'py, PyDict>> {
    let scope = presized_dict(py, 14)?;
    if ws {
        // R-087: ASGI websocket scope — no method; ws scheme; the
        // client's offered subprotocols.
        scope.set_item(intern!(py, "type"), intern!(py, "websocket"))?;
        let subs = PyList::empty(py);
        for name in offered_subprotocols(req) {
            subs.append(name)?;
        }
        scope.set_item(intern!(py, "subprotocols"), subs)?;
    } else {
        scope.set_item(intern!(py, "type"), intern!(py, "http"))?;
    }
    // Fresh per scope, not a shared singleton. These are nested inside
    // the scope, so the shallow copy an application customarily makes
    // does NOT protect them: one middleware writing to scope["asgi"] or
    // scope["extensions"] changed what every later request -- and every
    // other loop in the process -- was told about the spec version or
    // which extensions exist. Keys and values stay interned, so only the
    // dict object itself is new.
    let asgi = presized_dict(py, 2)?;
    asgi.set_item(intern!(py, "version"), intern!(py, "3.0"))?;
    asgi.set_item(intern!(py, "spec_version"), intern!(py, "2.3"))?;
    scope.set_item(intern!(py, "asgi"), asgi)?;
    if !ws {
        // ASGI extension discovery: an application checks this before
        // setting `trailers: True`, so the engine has to declare it or
        // nothing will ever use the feature.
        // Fresh, and so is the nested per-extension dict: sharing that
        // one would have leaked just as far.
        let exts = presized_dict(py, 2)?;
        exts.set_item(intern!(py, "http.response.trailers"), PyDict::new(py))?;
        // Path Send: the application names a file and the server sends it
        // (`pathsend`, below). Starlette's FileResponse and StaticFiles
        // use it whenever it is declared; without it they read the file
        // 64 KiB at a time through worker threads.
        exts.set_item(intern!(py, "http.response.pathsend"), PyDict::new(py))?;
        scope.set_item(intern!(py, "extensions"), exts)?;
    }
    scope.set_item(
        intern!(py, "http_version"),
        if req.http_minor == 1 { intern!(py, "1.1") } else { intern!(py, "1.0") },
    )?;
    if !ws {
        scope.set_item(intern!(py, "method"), method_obj(py, req.method))?;
    }
    scope.set_item(
        intern!(py, "scheme"),
        match (ws, tls) {
            (true, true) => intern!(py, "wss"),
            (true, false) => intern!(py, "ws"),
            (false, true) => intern!(py, "https"),
            (false, false) => intern!(py, "http"),
        },
    )?;

    // Split path / query, decode path (R-081: percent-decoded, UTF-8 with
    // latin-1 fallback). RFC 7230 5.3.2: a server MUST accept absolute-form
    // request targets (proxies always send them, and any client may), so
    // strip scheme://authority first — otherwise `path` becomes
    // "http://host/x" and every route misses.
    let (authority, target) = absolute_form_parts(&req.url);
    // A fragment is no part of a request target (RFC 9112 3.2) and is the
    // client's alone, but llhttp passes one through: it ended up in
    // `path` (or in `query_string`), so "/a#x" missed the route "/a".
    // uvicorn's httptools protocol drops it, as here.
    let target = match target.iter().position(|&b| b == b'#') {
        Some(i) => &target[..i],
        None => target,
    };
    let q = target.iter().position(|&b| b == b'?');
    let (raw_path, query) = match q {
        Some(i) => (&target[..i], &target[i + 1..]),
        None => (target, &b""[..]),
    };
    // absolute-form with an empty path ("http://host?q") means "/".
    let raw_path = if raw_path.is_empty() { &b"/"[..] } else { raw_path };
    if raw_path == b"/" {
        scope.set_item(intern!(py, "path"), intern!(py, "/"))?;
        scope.set_item(intern!(py, "raw_path"), slash_bytes_obj(py))?;
    } else {
        let decoded = percent_decode(raw_path);
        // UTF-8 as it is; anything else read as Latin-1, byte for byte.
        match std::str::from_utf8(&decoded) {
            Ok(s) => scope.set_item(intern!(py, "path"), s)?,
            Err(_) => {
                scope.set_item(intern!(py, "path"), decoded.iter().map(|&b| b as char).collect::<String>())?
            }
        }
        scope.set_item(intern!(py, "raw_path"), PyBytes::new(py, raw_path))?;
    }
    if query.is_empty() {
        let eb = EMPTY_BYTES.get_or_init(py, || PyBytes::new(py, b"").unbind()).bind(py);
        scope.set_item(intern!(py, "query_string"), eb)?;
    } else {
        scope.set_item(intern!(py, "query_string"), PyBytes::new(py, query))?;
    }
    scope.set_item(intern!(py, "root_path"), intern!(py, ""))?;

    let hcache = HeaderBytesCache::get(py);
    let mut saw_host = false;
    let extra_host = if authority.is_some() {
        saw_host = req.headers_iter().any(|(n, _)| n == b"host");
        usize::from(!saw_host)
    } else {
        0
    };
    let n_headers = req.headers_len() + extra_host;
    let headers_ptr = unsafe { ffi::PyList_New(n_headers as ffi::Py_ssize_t) };
    if headers_ptr.is_null() {
        return Err(PyErr::fetch(py));
    }
    let headers = unsafe { Bound::from_owned_ptr(py, headers_ptr) };
    let mut idx = 0isize;
    for (name, value) in req.headers_iter() {
        // RFC 7230 5.4: for an absolute-form target the AUTHORITY is
        // definitive and any Host header is to be ignored. Rewriting it
        // here rather than appending keeps the scope self-consistent --
        // an application that reads Host must not see a value an
        // intermediary already declined to route on.
        let value: &[u8] = match authority {
            Some(a) if name == b"host" => a,
            _ => value,
        };
        let n_ptr = hcache.name_ptr(py, name);
        let v_ptr = if value.is_empty() {
            empty_bytes_ptr(py)
        } else {
            unsafe { ffi::PyBytes_FromStringAndSize(value.as_ptr().cast(), value.len() as ffi::Py_ssize_t) }
        };
        let tup = unsafe { ffi::PyTuple_New(2) };
        if n_ptr.is_null() || v_ptr.is_null() || tup.is_null() {
            unsafe {
                ffi::Py_XDECREF(n_ptr);
                ffi::Py_XDECREF(v_ptr);
                ffi::Py_XDECREF(tup);
            }
            return Err(PyErr::fetch(py));
        }
        unsafe {
            ffi::PyTuple_SET_ITEM(tup, 0, n_ptr);
            ffi::PyTuple_SET_ITEM(tup, 1, v_ptr);
            ffi::PyList_SET_ITEM(headers_ptr, idx, tup);
        }
        idx += 1;
    }
    if let Some(a) = authority {
        if !saw_host {
            let n_ptr = hcache.host.clone_ref(py).into_ptr();
            let v_ptr =
                unsafe { ffi::PyBytes_FromStringAndSize(a.as_ptr().cast(), a.len() as ffi::Py_ssize_t) };
            let tup = unsafe { ffi::PyTuple_New(2) };
            if v_ptr.is_null() || tup.is_null() {
                unsafe {
                    ffi::Py_DECREF(n_ptr);
                    ffi::Py_XDECREF(v_ptr);
                    ffi::Py_XDECREF(tup);
                }
                return Err(PyErr::fetch(py));
            }
            unsafe {
                ffi::PyTuple_SET_ITEM(tup, 0, n_ptr);
                ffi::PyTuple_SET_ITEM(tup, 1, v_ptr);
                ffi::PyList_SET_ITEM(headers_ptr, idx, tup);
            }
        }
    }
    scope.set_item(intern!(py, "headers"), headers)?;
    // ASGI defines `client` and `server` as two-item [host, port]
    // iterables. The transport keeps the full socket form, which for IPv6
    // is (host, port, flowinfo, scope_id) -- correct there, since that is
    // what the socket APIs take and return, but handing it to an
    // application breaks the near-universal `host, port = scope["client"]`
    // on IPv6 requests only.
    scope.set_item(intern!(py, "client"), asgi_addr(py, peer)?)?;
    scope.set_item(intern!(py, "server"), asgi_addr(py, local)?)?;
    // R-081: lifespan state, shallow-copied per request (ASGI spec).
    let state_copy = match state.bind(py).cast::<PyDict>() {
        Ok(d) if !d.is_empty() => d.copy()?,
        _ => PyDict::new(py),
    };
    scope.set_item(intern!(py, "state"), state_copy)?;
    Ok(scope)
}

/// R-087: one inbound WS event as its ASGI message dict.
pub(crate) fn ws_message_dict(py: Python<'_>, m: WsMsg) -> PyResult<Py<PyAny>> {
    let d = presized_dict(py, 2)?;
    match m {
        WsMsg::Text(s) => {
            d.set_item(intern!(py, "type"), intern!(py, "websocket.receive"))?;
            d.set_item(intern!(py, "text"), s)?;
        }
        WsMsg::Binary(b) => {
            d.set_item(intern!(py, "type"), intern!(py, "websocket.receive"))?;
            d.set_item(intern!(py, "bytes"), PyBytes::new(py, &b))?;
        }
        WsMsg::Disconnect(code) => {
            d.set_item(intern!(py, "type"), intern!(py, "websocket.disconnect"))?;
            d.set_item(intern!(py, "code"), code)?;
        }
    }
    Ok(d.into_any().unbind())
}

pub(crate) fn disconnect_message(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let d = presized_dict(py, 1)?;
    d.set_item(intern!(py, "type"), intern!(py, "http.disconnect"))?;
    Ok(d.into_any().unbind())
}

/// The disconnect a receive() gets once its connection is already gone.
///
/// `http.disconnect` was returned unconditionally, even for a WebSocket
/// scope -- which happens whenever the peer's close frame is answered and
/// the connection torn down while the app is busy elsewhere rather than
/// parked in receive(). An app that validates the event type rejects it,
/// and one that does not still loses the close code the peer sent.
/// `ws_orphans` keeps what it needs, for as long as its request runs.
fn gone_message(py: Python<'_>, core: &CoreLoop, tid: u64) -> PyResult<Py<PyAny>> {
    match core.with_net(|net, _| net.ws_orphan_message(tid))? {
        Some(msg) => ws_message_dict(py, msg),
        None => disconnect_message(py),
    }
}

/// The websocket.disconnect a WebSocket receive() waiter gets once there
/// is nothing left to wait for: its connection already torn down (the code
/// it closed with, when remembered) or past EOF (1006, as `HttpReceive`
/// answers then).
pub(crate) fn ws_gone_message(py: Python<'_>, core: &CoreLoop, tid: u64) -> PyResult<Py<PyAny>> {
    let msg = core.with_net(|net, _| net.ws_orphan_message(tid))?.unwrap_or(WsMsg::Disconnect(1006));
    ws_message_dict(py, msg)
}

// --------------------------------------------------------------------- //
// awaitables                                                            //
// --------------------------------------------------------------------- //

/// Shared, stateless "already done -> None" awaitable: `__next__` raises
/// bare StopIteration immediately. One global instance serves every
/// `send()` (R-083/R-056 zero-allocation path).
#[pyclass(frozen, module = "cadeloop._core")]
pub struct CompletedAwaitable {}

#[pymethods]
impl CompletedAwaitable {
    fn __await__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    fn __next__(&self) -> Option<()> {
        None // StopIteration(None)
    }
}

pub(crate) fn completed(py: Python<'_>) -> &Py<CompletedAwaitable> {
    COMPLETED.get_or_init(py, || Py::new(py, CompletedAwaitable {}).unwrap())
}

/// Finish an awaitable with `value`: StopIteration carrying it, raised as
/// (StopIteration, value) rather than as an exception instance. That is
/// the form the awaiting frame reads the result straight out of (CPython
/// 3.11's `_PyGen_FetchStopIterationValue`), so no exception object or
/// args tuple is built -- which a normalized StopIteration cost every
/// receive(). A tuple value would be read as the exception's args, so
/// one of those goes wrapped, normalized on the way out as before.
fn stop_iteration(py: Python<'_>, value: Py<PyAny>) -> PyErr {
    if value.bind(py).is_instance_of::<pyo3::types::PyTuple>() {
        return pyo3::exceptions::PyStopIteration::new_err((value,));
    }
    PyErr::from_type(py.get_type::<pyo3::exceptions::PyStopIteration>(), value)
}

/// One-shot "already done -> value" awaitable (receive() results).
#[pyclass(module = "cadeloop._core")]
pub struct ValueAwaitable {
    value: Option<Py<PyAny>>,
    /// A message receive() took off its connection, kept as it is until
    /// this is awaited, and converted then. receive() takes it when
    /// called, not when awaited, so an awaitable dropped unawaited -- held
    /// by a task cancelled before its first step: wait_for(receive(), 0),
    /// a task group aborted in the same tick -- lost the message for good.
    /// It now goes back where it came from instead.
    taken: Option<Taken>,
}

/// See `ValueAwaitable::taken`.
struct Taken {
    core: Py<CoreLoop>,
    tid: u64,
    epoch: u64,
    msg: TakenMsg,
}

enum TakenMsg {
    Connect,
    Ws(WsMsg),
    Body(Vec<u8>),
}

#[pymethods]
impl ValueAwaitable {
    fn __await__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let value = match (self.value.take(), self.taken.take()) {
            (Some(v), _) => v,
            (None, Some(t)) => t.msg.into_message(py)?,
            (None, None) => return Err(PyRuntimeError::new_err("awaitable already consumed")),
        };
        Err(stop_iteration(py, value))
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.value)?;
        if let Some(taken) = &self.taken {
            visit.call(&taken.core)?;
        }
        Ok(())
    }

    fn __clear__(slf: &Bound<'_, Self>) {
        let Ok(mut this) = slf.try_borrow_mut() else { return };
        let taken = (this.value.take(), this.taken.take());
        drop(this);
        drop(taken);
    }
}

impl Drop for ValueAwaitable {
    fn drop(&mut self) {
        if let Some(taken) = self.taken.take() {
            Python::attach(|py| taken.put_back(py));
        }
    }
}

impl TakenMsg {
    fn into_message(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match self {
            TakenMsg::Connect => {
                let d = presized_dict(py, 1)?;
                d.set_item(intern!(py, "type"), intern!(py, "websocket.connect"))?;
                Ok(d.into_any().unbind())
            }
            TakenMsg::Ws(m) => ws_message_dict(py, m),
            TakenMsg::Body(b) => {
                let msg = presized_dict(py, 3)?;
                msg.set_item(intern!(py, "type"), intern!(py, "http.request"))?;
                let body_obj = if b.is_empty() {
                    EMPTY_BYTES.get_or_init(py, || PyBytes::new(py, b"").unbind()).bind(py).clone().into_any()
                } else {
                    PyBytes::new(py, &b).into_any()
                };
                msg.set_item(intern!(py, "body"), body_obj)?;
                msg.set_item(intern!(py, "more_body"), false)?;
                Ok(msg.into_any().unbind())
            }
        }
    }
}

impl Taken {
    /// Return an unawaited message to the connection it was taken from,
    /// while that connection is still on the same request: to a receive()
    /// that parked since -- made after the message left, it is the one
    /// waiting for it -- or else back where it was (the front of the
    /// inbox, the request body, the pending connect). Never from inside
    /// the state cell, which refuses re-entry: the message is then lost,
    /// as it always was.
    fn put_back(self, py: Python<'_>) {
        let Taken { core, tid, epoch, msg } = self;
        let core = core.bind(py).get();
        if let TakenMsg::Ws(m) = msg {
            let _ = core.with_net(|net, reactor| {
                let conn = net.http_conn_mut(tid).filter(|c| c.req_epoch == epoch);
                let Some(w) = conn.and_then(|c| c.ws.as_mut()) else { return };
                w.inbox_bytes += m.charge();
                w.inbox.push_front(m);
                // Each parked receive() is woken to take the front message
                // (or re-park), as on any arrival.
                if let Some(conn) = net.http_conn_mut(tid) {
                    for fut in conn.take_recv_waiters() {
                        net.events.push(net::NetEvent::WsWake { tid, fut });
                    }
                }
                ws_sync_read_pause(py, net, reactor.backend_mut(), tid);
            });
            return;
        }
        let mut msg = Some(msg);
        while let Some(m) = msg.take() {
            let handed = core.with_net(|net, _| {
                let conn = net.http_conn_mut(tid).filter(|c| c.req_epoch == epoch)?;
                if let Some(waiter) = conn.recv_waiters.pop_front() {
                    return Some((waiter, m)); // resolved below, out of the cell
                }
                match m {
                    TakenMsg::Body(b) if conn.req_body.is_none() => conn.req_body = Some(b),
                    TakenMsg::Connect => {
                        if let Some(w) = conn.ws.as_mut() {
                            w.connect_sent = false;
                        }
                    }
                    _ => {}
                }
                None
            });
            let Ok(Some((waiter, m))) = handed else { break };
            let waiter = waiter.bind(py);
            let done: bool =
                waiter.call_method0(intern!(py, "done")).and_then(|v| v.extract()).unwrap_or(true);
            if done {
                msg = Some(m); // a cancelled receive(): the next one, then
            } else if let Ok(value) = m.into_message(py) {
                let _ = waiter.call_method1(intern!(py, "set_result"), (value,));
            }
        }
    }
}

pub(crate) fn value_awaitable(py: Python<'_>, value: Py<PyAny>) -> PyResult<Py<PyAny>> {
    Ok(Py::new(py, ValueAwaitable { value: Some(value), taken: None })?.into_any())
}

// --------------------------------------------------------------------- //
// receive / send (fresh per request, bound to a request epoch)          //
// --------------------------------------------------------------------- //

#[pyclass(frozen, module = "cadeloop._core")]
pub struct HttpReceive {
    core: Py<CoreLoop>,
    tid: u64,
    /// The connection's `req_epoch` when this callable was handed to the
    /// app. Once the connection moves on to a later request this no longer
    /// matches, and the callable reports `http.disconnect` instead of
    /// consuming the new request's body.
    epoch: u64,
}

#[pymethods]
impl HttpReceive {
    fn __call__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let core = self.core.bind(py).get();
        enum R {
            Body(Vec<u8>),
            Disconnect,
            Wait(Py<PyAny>),
            WsConnect,
            Ws(WsMsg),
            WsGone,
            WsWait(Py<PyAny>),
        }
        let r = core.with_net(|net, _| match net.http_conn_mut(self.tid) {
            // A receive() from a request that has already finished (the app
            // retained the callable into a later task): that request's body
            // is gone, so report disconnect rather than hand it the body of
            // whatever request is current now.
            Some(conn) if conn.req_epoch != self.epoch => R::Disconnect,
            None => R::Disconnect,
            Some(conn) if conn.ws.is_some() => {
                let disconnected = conn.disconnected;
                let pyloop = conn.pyloop.clone_ref(py);
                let ws = conn.ws.as_mut().unwrap();
                if !ws.connect_sent {
                    ws.connect_sent = true;
                    R::WsConnect
                } else if let Some(m) = ws.inbox.pop_front() {
                    ws.inbox_bytes = ws.inbox_bytes.saturating_sub(m.charge());
                    R::Ws(m)
                } else if disconnected {
                    R::WsGone
                } else {
                    R::WsWait(pyloop)
                }
            }
            Some(conn) => {
                // Buffered body first, even when the peer has already gone:
                // the request was received in full, so the app is entitled
                // to its body. Reporting http.disconnect ahead of it loses
                // data the client did send (common with half-close after a
                // complete POST).
                if let Some(b) = conn.req_body.take() {
                    R::Body(b)
                } else if conn.disconnected || conn.resp == RespPhase::Done {
                    // ASGI: http.disconnect is what receive() returns
                    // "after a response has been sent" too. Parking here
                    // instead left an app that awaited it after its
                    // response deadlocked against itself until the client
                    // left -- and the connection's next request with it.
                    R::Disconnect
                } else {
                    // Body already delivered: resolve on disconnect (or when
                    // the response completes) — Starlette's disconnect
                    // listeners await here.
                    R::Wait(conn.pyloop.clone_ref(py))
                }
            }
        })?;
        // What was taken off the connection stays restorable until awaited
        // (`ValueAwaitable::taken`).
        let taken = |msg: TakenMsg| -> PyResult<Py<PyAny>> {
            let taken = Taken { core: self.core.clone_ref(py), tid: self.tid, epoch: self.epoch, msg };
            Ok(Py::new(py, ValueAwaitable { value: None, taken: Some(taken) })?.into_any())
        };
        match r {
            R::Disconnect => value_awaitable(py, gone_message(py, core, self.tid)?),
            R::WsGone => value_awaitable(py, ws_message_dict(py, WsMsg::Disconnect(1006))?),
            R::WsConnect => taken(TakenMsg::Connect),
            R::Ws(m) => {
                // A message just left the inbox, so the budget that
                // suppressed reading may have freed up (R-087).
                core.with_net(|net, reactor| {
                    ws_resume_reading(py, net, reactor.backend_mut(), self.tid);
                })?;
                taken(TakenMsg::Ws(m))
            }
            R::Body(b) => taken(TakenMsg::Body(b)),
            R::Wait(pyloop) => park_recv_waiter(py, core, self.tid, &pyloop, false),
            R::WsWait(pyloop) => {
                let (fut, pending) = park_recv_waiter_pending(py, core, self.tid, &pyloop, true)?;
                let recv = WsRecv {
                    core: self.core.clone_ref(py),
                    tid: self.tid,
                    epoch: self.epoch,
                    fut: Some(fut),
                    parked_pending: pending,
                };
                Ok(Py::new(py, recv)?.into_any())
            }
        }
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.core)
    }
}

/// Park a receive() waiter on `tid`, first pruning the ones a cancelled
/// receive() left behind. Returns it already resolved with the gone
/// message when the connection went away meanwhile.
fn park_recv_waiter(
    py: Python<'_>,
    core: &CoreLoop,
    tid: u64,
    pyloop: &Py<PyAny>,
    ws: bool,
) -> PyResult<Py<PyAny>> {
    park_recv_waiter_pending(py, core, tid, pyloop, ws).map(|(fut, _)| fut)
}

/// `park_recv_waiter`, also saying whether the waiter is still pending
/// (false: the connection was gone, and it is already resolved).
fn park_recv_waiter_pending(
    py: Python<'_>,
    core: &CoreLoop,
    tid: u64,
    pyloop: &Py<PyAny>,
    ws: bool,
) -> PyResult<(Py<PyAny>, bool)> {
    let fut_ptr = unsafe {
        let mut args = [pyloop.as_ptr()];
        ffi::PyObject_VectorcallMethod(
            intern!(py, "create_future").as_ptr(),
            args.as_mut_ptr(),
            1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
            std::ptr::null_mut(),
        )
    };
    let fut = unsafe { Bound::from_owned_ptr_or_err(py, fut_ptr)? };
    // The receive loop's case -- nothing parked yet -- in one entry: no
    // queue to take out, filter and put back.
    let store = fut.clone().unbind();
    let first = core.with_net(move |net, _| match net.http_conn_mut(tid) {
        Some(conn) if conn.recv_waiters.is_empty() => {
            conn.recv_waiters.push_back(store);
            None
        }
        _ => Some(store),
    })?;
    if first.is_none() {
        return Ok((fut.unbind(), true));
    }
    drop(first);
    // Prune waiters a cancelled receive() left behind BEFORE parking the
    // new one: the heartbeat pattern (wait_for(receive(), t) in a loop)
    // cancels one future per poll, and retaining them grew the queue
    // without bound on an idle connection. done() is a Python call, so the
    // queue is taken out of the cell, filtered here, and put back in one
    // uninterrupted stretch of loop-thread code.
    let parked = core.with_net(|net, _| net.http_conn_mut(tid).map(|c| c.take_recv_waiters()))?;
    let live: VecDeque<Py<PyAny>> = parked
        .unwrap_or_default()
        .into_iter()
        .filter(|w| {
            let done: bool =
                w.bind(py).call_method0(intern!(py, "done")).and_then(|v| v.extract()).unwrap_or(true);
            !done
        })
        .collect();
    let store = fut.clone().unbind();
    // Parked, never displacing: an earlier live waiter still gets resolved
    // (disconnect resolves every one; a WS wake wakes each). The unstored
    // clone in the None arm drops out-of-cell, here.
    let unstored = core.with_net(move |net, _| match net.http_conn_mut(tid) {
        Some(conn) => {
            conn.recv_waiters = live;
            conn.recv_waiters.push_back(store);
            None
        }
        None => Some(store),
    })?;
    let pending = unstored.is_none();
    if !pending {
        let msg = if ws { ws_gone_message(py, core, tid)? } else { gone_message(py, core, tid)? };
        let _ = fut.call_method1(intern!(py, "set_result"), (msg,));
    }
    Ok((fut.unbind(), pending))
}

/// A WsWake for a receive() waiter still pending (R-087): resolve it with
/// None when a message is queued -- `WsRecv` takes it once its task
/// resumes -- or with the final disconnect once nothing more can arrive.
///
/// With nothing queued (another receive() took it first), the waiter is
/// parked again -- while there is still something to wait for. The wake
/// took it out of recv_waiters, so a teardown between queueing the wake and
/// now (an app callback that ran first, during a graceful shutdown say)
/// could not release it, and parking it on the gone connection dropped it
/// unresolved: receive() pending for good, and its task, which asyncio
/// holds only weakly, destroyed by the collector while pending. Past EOF no
/// message can arrive either.
pub(crate) fn ws_wake(py: Python<'_>, core: &CoreLoop, tid: u64, fut: &Bound<'_, PyAny>) -> PyResult<()> {
    let stored = fut.clone().unbind();
    let (queued, unparked) = core.with_net(move |net, _| match net.http_conn_mut(tid) {
        Some(c) if c.ws.as_ref().is_some_and(|w| !w.inbox.is_empty()) => (true, Some(stored)),
        Some(c) if !c.disconnected => {
            c.recv_waiters.push_back(stored);
            (false, None)
        }
        // Handed back so the reference drops out of the cell (ADR-5).
        _ => (false, Some(stored)),
    })?;
    if queued {
        unsafe {
            let mut args = [fut.as_ptr(), py.None().as_ptr()];
            let res = ffi::PyObject_VectorcallMethod(
                intern!(py, "set_result").as_ptr(),
                args.as_mut_ptr(),
                2 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                std::ptr::null_mut(),
            );
            if res.is_null() {
                ffi::PyErr_Clear();
            } else {
                ffi::Py_DECREF(res);
            }
        }
    } else if unparked.is_some() {
        let msg = ws_gone_message(py, core, tid)?;
        let _ = fut.call_method1(intern!(py, "set_result"), (msg,));
    }
    Ok(())
}

/// What a WebSocket receive() that has to wait returns (R-087): it parks a
/// waiter, and takes the front inbox message itself once the waiter is
/// woken and its task resumes.
///
/// The wake used to pop the message into the waiter's result. A receive()
/// cancelled after that but before its task resumed -- asyncio.timeout
/// firing in the tick the frame arrived, an anyio deadline, a task group
/// aborting -- then dropped the message with the future: a receive loop
/// under a 10 ms timeout lost ~2% of a 1500-message stream. Waking only,
/// and taking the message on resume, is asyncio.Queue.get's discipline:
/// a cancelled receive() takes nothing, and what it was woken for stays
/// at the front of the inbox for the next one.
///
/// Its waiter is resolved with None for "a message is queued", or with
/// the final websocket.disconnect once nothing more can arrive -- a
/// message that is safe to lose, as every later receive() repeats it.
enum Took {
    Value(Py<PyAny>),
    Wait(Py<PyAny>),
}

#[pyclass(module = "cadeloop._core")]
pub struct WsRecv {
    core: Py<CoreLoop>,
    tid: u64,
    epoch: u64,
    /// The parked waiter; `None` once the message has been handed over.
    fut: Option<Py<PyAny>>,
    /// The waiter was parked unresolved and has not been looked at since:
    /// the first resume yields it without asking done(). Only a wake can
    /// resolve it, and a wake is a later loop callback; awaited late, a
    /// done future yielded to the task just resumes it a tick later.
    parked_pending: bool,
}

#[pymethods]
impl WsRecv {
    fn __await__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }
    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        self.resume(py)
    }
    #[pyo3(signature = (_value=None))]
    fn send(&mut self, py: Python<'_>, _value: Option<Bound<'_, PyAny>>) -> PyResult<Option<Py<PyAny>>> {
        self.resume(py)
    }
    /// The task was cancelled (or something else thrown in) while waiting
    /// here: take nothing, and pass a wake this receive() will not use on
    /// to whoever else is parked. Then raise it.
    #[pyo3(signature = (typ, val=None, _tb=None))]
    fn throw(
        &mut self,
        py: Python<'_>,
        typ: Bound<'_, PyAny>,
        val: Option<Bound<'_, PyAny>>,
        _tb: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Option<Py<PyAny>>> {
        self.abandon(py);
        Err(match val {
            Some(v) if !v.is_none() => PyErr::from_value(v),
            _ => PyErr::from_value(typ),
        })
    }
    fn close(&mut self, py: Python<'_>) {
        self.abandon(py);
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.core)?;
        visit.call(&self.fut)
    }

    fn __clear__(slf: &Bound<'_, Self>) {
        let Ok(mut this) = slf.try_borrow_mut() else { return };
        let fut = this.fut.take();
        drop(this);
        drop(fut);
    }
}

impl WsRecv {
    fn resume(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        loop {
            let Some(fut_ref) = self.fut.as_ref() else {
                return Err(PyRuntimeError::new_err("cannot reuse already awaited receive()"));
            };
            let fptr = fut_ref.as_ptr();
            let done: bool = if std::mem::take(&mut self.parked_pending) {
                false
            } else {
                unsafe {
                    let mut args = [fptr];
                    let r = ffi::PyObject_VectorcallMethod(
                        intern!(py, "done").as_ptr(),
                        args.as_mut_ptr(),
                        1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                        std::ptr::null_mut(),
                    );
                    if r.is_null() {
                        return Err(PyErr::fetch(py));
                    }
                    let truthy = ffi::PyObject_IsTrue(r);
                    ffi::Py_DECREF(r);
                    if truthy < 0 {
                        return Err(PyErr::fetch(py));
                    }
                    truthy != 0
                }
            };
            if !done {
                // Future.__await__: yield it to the task, which resumes
                // this once it is resolved.
                let fut = fut_ref.clone_ref(py);
                fut.bind(py).setattr(intern!(py, "_asyncio_future_blocking"), true)?;
                return Ok(Some(fut));
            }
            // A cancelled waiter raises here, as awaiting it would.
            let res_ptr = unsafe {
                let mut args = [fptr];
                ffi::PyObject_VectorcallMethod(
                    intern!(py, "result").as_ptr(),
                    args.as_mut_ptr(),
                    1 | ffi::PY_VECTORCALL_ARGUMENTS_OFFSET,
                    std::ptr::null_mut(),
                )
            };
            let res = if res_ptr.is_null() {
                self.fut = None;
                return Err(PyErr::fetch(py));
            } else if res_ptr == py.None().as_ptr() {
                unsafe { ffi::Py_DECREF(res_ptr) };
                None
            } else {
                Some(unsafe { Bound::from_owned_ptr(py, res_ptr).unbind() })
            };
            let took = match res {
                Some(final_msg) => Took::Value(final_msg),
                None => self.take(py)?,
            };
            match took {
                Took::Value(v) => {
                    self.fut = None;
                    return Err(stop_iteration(py, v));
                }
                // Woken, and the message went to another receive() first:
                // wait again.
                Took::Wait(pyloop) => {
                    let core = self.core.bind(py).get();
                    let (fut, pending) = park_recv_waiter_pending(py, core, self.tid, &pyloop, true)?;
                    self.fut = Some(fut);
                    self.parked_pending = pending;
                }
            }
        }
    }

    /// The front inbox message, or the final disconnect once nothing more
    /// can arrive; else the loop to park a fresh waiter on.
    fn take(&self, py: Python<'_>) -> PyResult<Took> {
        enum T {
            Msg(WsMsg),
            Gone,
            Wait(Py<PyAny>),
        }
        let (tid, epoch) = (self.tid, self.epoch);
        let core = self.core.bind(py).get();
        let t = core.with_net(|net, reactor| {
            let t = match net.http_conn_mut(tid) {
                Some(conn) if conn.req_epoch == epoch => {
                    let disconnected = conn.disconnected;
                    let pyloop = conn.pyloop.clone_ref(py);
                    match conn.ws.as_mut() {
                        Some(ws) => match ws.inbox.pop_front() {
                            Some(m) => {
                                ws.inbox_bytes = ws.inbox_bytes.saturating_sub(m.charge());
                                T::Msg(m)
                            }
                            None if disconnected => T::Gone,
                            None => T::Wait(pyloop),
                        },
                        None => T::Gone,
                    }
                }
                _ => T::Gone,
            };
            if matches!(t, T::Msg(_)) {
                // A message just left the inbox, so the budget that
                // suppressed reading may have freed up.
                ws_resume_reading(py, net, reactor.backend_mut(), tid);
            }
            t
        })?;
        match t {
            T::Msg(m) => Ok(Took::Value(ws_message_dict(py, m)?)),
            T::Gone => Ok(Took::Value(ws_gone_message(py, core, tid)?)),
            T::Wait(pyloop) => Ok(Took::Wait(pyloop)),
        }
    }

    fn abandon(&mut self, py: Python<'_>) {
        let Some(fut) = self.fut.take() else { return };
        let f = fut.bind(py);
        let done: bool = f.call_method0(intern!(py, "done")).and_then(|v| v.extract()).unwrap_or(true);
        if !done {
            // Not woken yet: leave no live waiter for a wake to land on.
            let _ = f.call_method0(intern!(py, "cancel"));
            return;
        }
        let cancelled: bool =
            f.call_method0(intern!(py, "cancelled")).and_then(|v| v.extract()).unwrap_or(true);
        let woken = !cancelled && f.call_method0(intern!(py, "result")).is_ok_and(|r| r.is_none());
        if !woken {
            return;
        }
        // Woken for a message it will now never take, which is still at
        // the front of the inbox: wake whoever else is parked for it.
        let tid = self.tid;
        let _ = self.core.bind(py).get().with_net(|net, _| {
            if let Some(conn) = net.http_conn_mut(tid) {
                if conn.ws.as_ref().is_some_and(|w| !w.inbox.is_empty()) {
                    for fut in conn.take_recv_waiters() {
                        net.events.push(net::NetEvent::WsWake { tid, fut });
                    }
                }
            }
        });
    }
}

#[pyclass(frozen, module = "cadeloop._core")]
pub struct HttpSend {
    core: Py<CoreLoop>,
    tid: u64,
    /// The connection's `req_epoch` when this callable was handed to the
    /// app (see `HttpReceive::epoch`). A send() whose epoch no longer
    /// matches belongs to a finished request; letting it through would
    /// splice bytes into whatever response is being written now.
    epoch: u64,
    /// Immutable for the life of this request: avoids a `with_net` round-trip
    /// per send just to ask whether this is HTTP or WebSocket and what HTTP
    /// minor version to emit.
    is_ws: bool,
    http_minor: u8,
    /// Cached permessage-deflate negotiation state for WebSocket connections;
    /// flips to true on `websocket.accept` if deflate was negotiated.
    ws_deflate: std::sync::atomic::AtomicBool,
}

/// Cold check run only when parsing/validation of a send() message fails
/// before entering the state cell: ensures a stale retained send() still
/// raises `ConnectionResetError` even for a malformed message.
#[cold]
fn stale_or_err(core: &CoreLoop, tid: u64, epoch: u64, err: PyErr) -> PyErr {
    let stale = core
        .with_net(|net, _| net.http_conn_mut(tid).map(|c| c.req_epoch != epoch).unwrap_or(true))
        .unwrap_or(false);
    if stale {
        send_err(SendErr::Gone)
    } else {
        err
    }
}

/// Post-commit in-cell bookkeeping shared by every `process_send` branch:
/// schedules `HttpRelease` for a non-eager Task whose response just finished
/// and reports whether write backpressure is currently over `high_water`.
#[inline]
fn finish_send_in_cell(net: &mut NetState, tid: u64, epoch: u64) -> bool {
    if let Some(c) = net.http_conn_mut(tid) {
        if !c.eager && c.task.is_some() && c.resp == RespPhase::Done && c.ws.is_none() && owns(c, epoch) {
            net.events.push(net::NetEvent::HttpRelease { tid, epoch });
        }
    }
    net::write_pressure(net, tid).map(|(queued, high, _)| queued > high).unwrap_or(false)
}

#[pymethods]
impl HttpSend {
    fn __call__(slf: &Bound<'_, Self>, py: Python<'_>, message: Bound<'_, PyDict>) -> PyResult<Py<PyAny>> {
        let this = slf.get();
        let core = this.core.bind(py).get();
        // Fast path: validation + serialization run outside the cell, and a
        // SINGLE `with_net` checks `req_epoch == this.epoch`, commits the
        // message, schedules non-eager `HttpRelease`, and checks write
        // backpressure. Any early validation error passes through
        // `stale_or_err` so stale sends still report `ConnectionResetError`.
        match process_send(py, core, this, &message)? {
            Sent::FileToSend => return pathsend(py, slf, &message),
            Sent::Done { over_pressure: false } => return Ok(completed(py).clone_ref(py).into_any()),
            Sent::Done { over_pressure: true } => {}
        }

        // R-084 write backpressure (cold path: queue exceeded high_water).
        let pyloop = core.with_net(|net, _| net.http_conn_mut(this.tid).map(|c| c.pyloop.clone_ref(py)))?;
        let Some(pyloop) = pyloop else {
            return Ok(completed(py).clone_ref(py).into_any());
        };
        let fut = pyloop.bind(py).call_method0(intern!(py, "create_future"))?;
        // Park behind the senders already waiting, never in place of one.
        // First prune the waiters cancelled sends left behind: an app that
        // bounds each send with wait_for() against a client that has
        // stopped reading cancels one future per timeout, and keeping
        // them grew the queue for as long as the connection stayed stuck.
        // done() is a Python call, so the queue is taken out of the cell,
        // filtered here and put back in one uninterrupted stretch of
        // loop-thread code, as HttpReceive does with its waiters.
        let parked = core.with_net(|net, _| net.http_conn_mut(this.tid).map(|c| c.take_drain_waiters()))?;
        let live: VecDeque<Py<PyAny>> = parked
            .unwrap_or_default()
            .into_iter()
            .filter(|w| {
                let done: bool =
                    w.bind(py).call_method0(intern!(py, "done")).and_then(|v| v.extract()).unwrap_or(true);
                !done
            })
            .collect();
        let store = fut.clone().unbind();
        // Both go back out of the closure when the connection is gone, so
        // no reference drops in-cell (ADR-5).
        let unstored = core.with_net(move |net, _| match net.http_conn_mut(this.tid) {
            Some(conn) => {
                conn.drain_waiters = live;
                conn.drain_waiters.push_back(store);
                None
            }
            None => Some((live, store)),
        })?;
        if let Some((live, store)) = unstored {
            // Gone between the pressure check and here: nothing will ever
            // drain. Release every producer now; each one's next send()
            // raises instead of hanging.
            for w in live.into_iter().chain(std::iter::once(store)) {
                let w = w.bind(py);
                let done: bool =
                    w.call_method0(intern!(py, "done")).and_then(|v| v.extract()).unwrap_or(true);
                if !done {
                    // As the HttpDrained dispatch does: one failing waiter
                    // must not leave the rest of them parked.
                    let _ = w.call_method1(intern!(py, "set_result"), (py.None(),));
                }
            }
        }
        Ok(fut.unbind())
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.core)
    }
}

enum SendErr {
    /// Connection torn down: ASGI says raise an OSError subclass.
    Gone,
    /// ASGI protocol violation by the application.
    Proto(&'static str),
}

fn send_err(e: SendErr) -> PyErr {
    match e {
        SendErr::Gone => PyConnectionResetError::new_err("connection closed"),
        SendErr::Proto(m) => PyRuntimeError::new_err(m),
    }
}

/// Handle one ASGI send() message: validate, serialize, enqueue (R-084;
/// R-086: reject response header fields that could forge the message frame.
///
/// An ASGI application reflecting unsanitized request data into a header
/// must not be able to smuggle CRLF and split the response (or inject
/// headers into it). Names are RFC 7230 tokens; values may not carry CR,
/// LF, NUL or other C0 controls. Rejecting is safe here because nothing
/// has been committed yet — the caller turns this into the R-086
/// RuntimeError path, which answers 500 since the response never started.
#[inline]
fn validate_response_header(name: &[u8], value: &[u8]) -> Result<(), String> {
    if name.is_empty() {
        return Err("empty header name".to_string());
    }
    for &b in name {
        if !is_tchar(b) {
            return Err(format!("invalid byte {b:#04x} in header name"));
        }
    }
    for &b in value {
        if !is_field_vchar(b) {
            return Err(format!("invalid byte {b:#04x} in header value"));
        }
    }
    Ok(())
}

/// Split a request target into `(authority, origin-form)`.
///
/// absolute-form (`http://host/p?q`) yields `(Some("host"), "/p?q")`;
/// asterisk-form (`*`) and authority-form (`host:port`, CONNECT) have no
/// path and map to `/`; anything already in origin-form passes through
/// with no authority.
///
/// The authority matters, not just the path: RFC 7230 5.4 requires a
/// recipient of an absolute-form request to use THAT authority and ignore
/// any Host header -- and the difference is not academic. An intermediary
/// routing on the request-target while this server's host routing,
/// trusted-host middleware or cache key reads a conflicting header is a
/// routing-confusion primitive, and the header is entirely
/// attacker-controlled.
fn absolute_form_parts(url: &[u8]) -> (Option<&[u8]>, &[u8]) {
    if url.first() == Some(&b'/') {
        return (None, url);
    }
    // scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )
    let scheme_len = url
        .iter()
        .position(|&b| !(b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.')))
        .unwrap_or(url.len());
    let is_absolute =
        scheme_len > 0 && url[0].is_ascii_alphabetic() && url.get(scheme_len..scheme_len + 3) == Some(b"://");
    if !is_absolute {
        // Asterisk-form keeps its target: OPTIONS * is a server-wide
        // request (RFC 7230 5.3.4), and normalizing it to "/" made it
        // indistinguishable from an OPTIONS on the root resource.
        // Authority-form (CONNECT) has no path component.
        if url == b"*" {
            return (None, b"*");
        }
        return (None, b"/");
    }
    let start = scheme_len + 3;
    let (authority, target) = match url[start..].iter().position(|&b| matches!(b, b'/' | b'?' | b'#')) {
        Some(i) => (&url[start..start + i], &url[start + i..]),
        None => (&url[start..], &b"/"[..]),
    };
    (Some(strip_userinfo(authority)), target)
}

/// Drop any `userinfo@` prefix from an absolute-form authority.
///
/// authority = [ userinfo "@" ] host [ ":" port ] (RFC 3986 3.2), and this
/// authority overrides the Host header (RFC 7230 5.4). Userinfo is
/// attacker-controlled and not part of the host an application should route
/// or trust-check on; `http://trusted@evil/x` must not surface a Host of
/// "trusted@evil" (worse, something that string-matches "trusted"). Userinfo
/// contains no '@', so the host begins after the first one.
fn strip_userinfo(authority: &[u8]) -> &[u8] {
    match authority.iter().position(|&b| b == b'@') {
        Some(i) => &authority[i + 1..],
        None => authority,
    }
}

/// RFC 7230 3.3.2 / RFC 7231: responses with these statuses are defined
/// to carry no message body, and no `Content-Length`/`Transfer-Encoding`
/// framing of one.
/// Statuses whose response is terminated by the end of the headers no
/// matter what the headers say (RFC 7230 3.3.3 rule 1): they carry no
/// body *and* need no framing header, so emitting one desynchronizes a
/// keep-alive stream.
///
/// 205 is deliberately absent. It also carries no content, but it is not
/// in rule 1's self-framing set -- RFC 7231 6.3.6 requires the server to
/// frame the empty payload explicitly, so it takes the ordinary
/// `content-length: 0` path with its body bytes suppressed.
fn status_forbids_body(status: u16) -> bool {
    (100..200).contains(&status) || status == 204 || status == 304
}

/// 205 Reset Content: no content, but explicitly framed. Without the
/// suppression an application that sends a body on a 205 puts bytes on
/// the wire the client will read as the next response.
fn status_requires_empty_body(status: u16) -> bool {
    status == 205
}

/// Narrower than `status_forbids_body`: 304 carries no body but MAY
/// carry `Content-Length` describing the representation a 200 would have
/// returned (RFC 7232 4.1), so that header is preserved there.
fn status_forbids_content_length(status: u16) -> bool {
    // 205 is here for a different reason than 204: no body reaches the
    // wire, so whatever length the application declared is a promise the
    // response cannot keep. The engine emits `content-length: 0` for it
    // instead of copying that through.
    (100..200).contains(&status) || status == 204 || status == 205
}

/// Subprotocols offered by the client, in offer order.
///
/// One parser for both the `subprotocols` the app sees in its scope and
/// the check on what it selects -- two would eventually disagree about
/// whitespace or empty tokens, and then an accept the app read straight
/// out of its own scope would be rejected.
fn offered_subprotocols(req: &cadeloop_core::http::Request) -> Vec<String> {
    let mut out = Vec::new();
    for (name, value) in req.headers_iter() {
        if name != b"sec-websocket-protocol" {
            continue;
        }
        for part in value.split(|&b| b == b',') {
            // RFC 7230 OWS is SP *or* HTAB, and it is only legal at the
            // token's edges. Filtering spaces anywhere -- which is what
            // this did -- turned `chat,\tsuperchat` into "\tsuperchat",
            // so the app saw a name it could not select: echoing it back
            // emits an invalid negotiation header, and selecting the real
            // one is rejected as unoffered.
            let t: &[u8] = {
                let start = part.iter().position(|b| !matches!(b, b' ' | b'\t')).unwrap_or(part.len());
                let end = part.iter().rposition(|b| !matches!(b, b' ' | b'\t')).map_or(start, |i| i + 1);
                &part[start..end]
            };
            if !t.is_empty() {
                out.push(String::from_utf8_lossy(t).into_owned());
            }
        }
    }
    out
}

/// 256-entry lookup table for RFC 7230 `tchar`.
const TCHAR_LUT: [bool; 256] = {
    let mut t = [false; 256];
    let mut i = 0usize;
    while i < 256 {
        let b = i as u8;
        t[i] = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'!' | b'#'
                    | b'$'
                    | b'%'
                    | b'&'
                    | b'\''
                    | b'*'
                    | b'+'
                    | b'-'
                    | b'.'
                    | b'^'
                    | b'_'
                    | b'`'
                    | b'|'
                    | b'~'
            );
        i += 1;
    }
    t
};

/// 256-entry lookup table for legal field-value octets (HTAB, SP..=0x7e, obs-text).
const FIELD_VCHAR_LUT: [bool; 256] = {
    let mut t = [false; 256];
    let mut i = 0usize;
    while i < 256 {
        let b = i as u8;
        t[i] = b == b'\t' || (b >= 0x20 && b <= 0x7e) || b >= 0x80;
        i += 1;
    }
    t
};

/// RFC 7230 `tchar`.
#[inline(always)]
fn is_tchar(b: u8) -> bool {
    TCHAR_LUT[b as usize]
}

/// Legal inside a field value: HTAB, SP, VCHAR, and obs-text. Notably NOT
/// CR/LF/NUL (frame forgery) or the remaining C0 controls / DEL.
#[inline(always)]
fn is_field_vchar(b: u8) -> bool {
    FIELD_VCHAR_LUT[b as usize]
}

/// Stack-backed header accumulator for `http.response.start`: avoids heap
/// allocation for response heads <= 512 bytes, spilling cleanly to a `Vec`
/// only for larger header blocks.
#[allow(clippy::large_enum_variant)]
enum HeadBuf {
    Stack { buf: [u8; 512], len: usize },
    Heap(Vec<u8>),
}

impl HeadBuf {
    #[inline]
    fn new() -> Self {
        HeadBuf::Stack { buf: [0u8; 512], len: 0 }
    }

    #[inline]
    fn extend_from_slice(&mut self, s: &[u8]) {
        match self {
            HeadBuf::Stack { buf, len } => {
                let end = *len + s.len();
                if end <= buf.len() {
                    buf[*len..end].copy_from_slice(s);
                    *len = end;
                } else {
                    let mut v = Vec::with_capacity(end.max(1024));
                    v.extend_from_slice(&buf[..*len]);
                    v.extend_from_slice(s);
                    *self = HeadBuf::Heap(v);
                }
            }
            HeadBuf::Heap(v) => v.extend_from_slice(s),
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            HeadBuf::Stack { buf, len } => &buf[..*len],
            HeadBuf::Heap(v) => v.as_slice(),
        }
    }
}

/// Write an HTTP status line directly without allocating a `String`.
#[inline]
fn push_status_line(head: &mut HeadBuf, minor: u8, status: u16) {
    if minor == 1 {
        match status {
            200 => return head.extend_from_slice(b"HTTP/1.1 200 OK\r\n"),
            201 => return head.extend_from_slice(b"HTTP/1.1 201 Created\r\n"),
            204 => return head.extend_from_slice(b"HTTP/1.1 204 No Content\r\n"),
            301 => return head.extend_from_slice(b"HTTP/1.1 301 Moved Permanently\r\n"),
            302 => return head.extend_from_slice(b"HTTP/1.1 302 Found\r\n"),
            304 => return head.extend_from_slice(b"HTTP/1.1 304 Not Modified\r\n"),
            400 => return head.extend_from_slice(b"HTTP/1.1 400 Bad Request\r\n"),
            401 => return head.extend_from_slice(b"HTTP/1.1 401 Unauthorized\r\n"),
            403 => return head.extend_from_slice(b"HTTP/1.1 403 Forbidden\r\n"),
            404 => return head.extend_from_slice(b"HTTP/1.1 404 Not Found\r\n"),
            500 => return head.extend_from_slice(b"HTTP/1.1 500 Internal Server Error\r\n"),
            _ => {}
        }
    }
    head.extend_from_slice(if minor == 0 { b"HTTP/1.0 " } else { b"HTTP/1.1 " });
    let digits =
        [b'0' + (status / 100) as u8, b'0' + ((status / 10) % 10) as u8, b'0' + (status % 10) as u8, b' '];
    head.extend_from_slice(&digits);
    head.extend_from_slice(status_text(status).as_bytes());
    head.extend_from_slice(b"\r\n");
}

/// Append a base-10 `usize` directly onto `out` without allocating a `String`.
#[inline]
fn push_usize_ascii(out: &mut Vec<u8>, mut n: usize) {
    let mut buf = [0u8; 20];
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(&buf[i..]);
}

/// Extract `(name, value)` byte slices from one ASGI header pair without
/// allocating `Vec<u8>`s on the common `(bytes, bytes)` / `[bytes, bytes]` shape.
#[inline]
fn visit_header_pair<F>(py: Python<'_>, pair_ptr: *mut ffi::PyObject, f: &mut F) -> PyResult<()>
where
    F: FnMut(&[u8], &[u8]) -> PyResult<()>,
{
    unsafe {
        let (k, v) = if ffi::PyTuple_CheckExact(pair_ptr) != 0 && ffi::PyTuple_GET_SIZE(pair_ptr) >= 2 {
            (ffi::PyTuple_GET_ITEM(pair_ptr, 0), ffi::PyTuple_GET_ITEM(pair_ptr, 1))
        } else if ffi::PyList_CheckExact(pair_ptr) != 0 && ffi::PyList_GET_SIZE(pair_ptr) >= 2 {
            (ffi::PyList_GET_ITEM(pair_ptr, 0), ffi::PyList_GET_ITEM(pair_ptr, 1))
        } else {
            (std::ptr::null_mut(), std::ptr::null_mut())
        };
        if !k.is_null() && ffi::PyBytes_CheckExact(k) != 0 && ffi::PyBytes_CheckExact(v) != 0 {
            let ks =
                std::slice::from_raw_parts(ffi::PyBytes_AS_STRING(k).cast::<u8>(), ffi::Py_SIZE(k) as usize);
            let vs =
                std::slice::from_raw_parts(ffi::PyBytes_AS_STRING(v).cast::<u8>(), ffi::Py_SIZE(v) as usize);
            return f(ks, vs);
        }
    }
    let pair = unsafe { Bound::from_borrowed_ptr(py, pair_ptr) };
    let name: Vec<u8> = pair.get_item(0)?.extract()?;
    let value: Vec<u8> = pair.get_item(1)?.extract()?;
    f(&name, &value)
}

/// Iterate ASGI `headers` without allocating an iterator or `Vec<u8>`s when
/// `headers` is a standard `list` or `tuple` of `(bytes, bytes)` pairs.
fn visit_response_headers<F>(py: Python<'_>, headers: &Bound<'_, PyAny>, mut f: F) -> PyResult<()>
where
    F: FnMut(&[u8], &[u8]) -> PyResult<()>,
{
    let ptr = headers.as_ptr();
    unsafe {
        if ffi::PyList_CheckExact(ptr) != 0 {
            let n = ffi::PyList_GET_SIZE(ptr);
            for i in 0..n {
                // Re-check size in case a bizarre fallback mutated the list.
                if i >= ffi::PyList_GET_SIZE(ptr) {
                    break;
                }
                let item = ffi::PyList_GET_ITEM(ptr, i);
                visit_header_pair(py, item, &mut f)?;
            }
            return Ok(());
        }
        if ffi::PyTuple_CheckExact(ptr) != 0 {
            let n = ffi::PyTuple_GET_SIZE(ptr);
            for i in 0..n {
                let item = ffi::PyTuple_GET_ITEM(ptr, i);
                visit_header_pair(py, item, &mut f)?;
            }
            return Ok(());
        }
    }
    for item in headers.try_iter()? {
        let pair = item?;
        visit_header_pair(py, pair.as_ptr(), &mut f)?;
    }
    Ok(())
}

/// R-086 protocol violations raise RuntimeError).
fn process_send(
    py: Python<'_>,
    core: &CoreLoop,
    send: &HttpSend,
    message: &Bound<'_, PyDict>,
) -> PyResult<Sent> {
    let tid = send.tid;
    let epoch = send.epoch;
    let mtype: Bound<'_, PyAny> = match message.get_item(intern!(py, "type"))? {
        Some(v) => v,
        None => {
            return Err(stale_or_err(
                core,
                tid,
                epoch,
                PyRuntimeError::new_err("ASGI message missing 'type'"),
            ));
        }
    };
    let mtype = match mtype.cast::<PyString>() {
        Ok(s) => s,
        Err(e) => return Err(stale_or_err(core, tid, epoch, e.into())),
    };
    let mptr = mtype.as_ptr();

    if send.is_ws {
        let kind = if mptr == intern!(py, "websocket.send").as_ptr() {
            "websocket.send"
        } else if mptr == intern!(py, "websocket.accept").as_ptr() {
            "websocket.accept"
        } else if mptr == intern!(py, "websocket.close").as_ptr() {
            "websocket.close"
        } else {
            match mtype.to_str() {
                Ok(s) => s,
                Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
            }
        };
        return ws_send(py, core, send, kind, message);
    }

    let is_start = mptr == intern!(py, "http.response.start").as_ptr();
    let is_body = !is_start && mptr == intern!(py, "http.response.body").as_ptr();
    let kind = if is_start {
        "http.response.start"
    } else if is_body {
        "http.response.body"
    } else {
        match mtype.to_str() {
            Ok(s) => s,
            Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
        }
    };

    if kind == "http.response.start" {
        let status: u16 = match message.get_item(intern!(py, "status"))? {
            Some(v) => match v.extract() {
                Ok(s) => s,
                Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
            },
            None => {
                return Err(stale_or_err(
                    core,
                    tid,
                    epoch,
                    PyRuntimeError::new_err("http.response.start missing 'status'"),
                ));
            }
        };
        // A status line is three digits by grammar; anything else puts a
        // malformed start-line on the wire that clients may discard along
        // with the connection.
        if !(100..=999).contains(&status) {
            return Err(stale_or_err(
                core,
                tid,
                epoch,
                PyRuntimeError::new_err(format!(
                    "ASGI application sent an invalid response status: {status}"
                )),
            ));
        }
        // 1xx is INTERIM: a client keeps waiting for a final response
        // after one. This path allows a single http.response.start and
        // treats its body as the complete response, so emitting 1xx here
        // would leave the client reading the next keep-alive response as
        // this request's final one. Rejected until interim responses are
        // modelled properly.
        if (100..200).contains(&status) {
            return Err(stale_or_err(
                core,
                tid,
                epoch,
                PyRuntimeError::new_err(format!(
                    "ASGI application sent informational status {status}; interim \
                     responses are not supported on http.response.start"
                )),
            ));
        }
        // Serialize caller headers OUTSIDE the cell (arbitrary Python
        // objects), then commit in-cell.
        // Answer in the version the client spoke. The body path already
        // uses HTTP/1.0-compatible close-delimited framing for a 1.0
        // request, but the status line said 1.1 regardless, and a strict
        // 1.0-only client may reject the higher version outright.
        let mut head = HeadBuf::new();
        push_status_line(&mut head, send.http_minor, status);
        let wants_trailers = match message.get_item(intern!(py, "trailers"))? {
            Some(v) => match v.is_truthy() {
                Ok(b) => b,
                Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
            },
            None => false,
        };
        let mut declared_length: Option<u64> = None;
        let mut saw_close = false;
        let mut saw_connection = false;
        if let Some(headers) = message.get_item(intern!(py, "headers"))? {
            let parsed_headers = visit_response_headers(py, &headers, |name, value| {
                if let Err(why) = validate_response_header(name, value) {
                    return Err(PyRuntimeError::new_err(format!(
                        "ASGI application sent an invalid response header: {why}"
                    )));
                }
                if name.eq_ignore_ascii_case(b"content-length") && status_forbids_content_length(status) {
                    // HTTP forbids Content-Length on a 204 (and on 1xx).
                    // Suppressing only the GENERATED framing was not
                    // enough: an app-supplied header was still copied
                    // through, and a client honoring it reads the next
                    // keep-alive response's bytes as this one's body.
                    //
                    // NOT 304: RFC 7232 4.1 explicitly PERMITS
                    // Content-Length there, reporting the size of the
                    // representation a 200 would have carried. Stripping
                    // it discards valid cache metadata, which my first
                    // pass at this did.
                    return Ok(());
                }
                if name.eq_ignore_ascii_case(b"content-length") {
                    // Parsed, not merely noted: the body path enforces it,
                    // and a duplicate that disagrees is ambiguous framing.
                    // RFC 9110: Content-Length = 1*DIGIT. Rust's u64 parser
                    // also accepts a leading '+', which the wire grammar does
                    // not -- and the raw value is copied onto the wire
                    // verbatim below, so a client reading "+2" rejects the
                    // framing. Require ASCII digits only (OWS trimmed).
                    let digits = value.trim_ascii();
                    let valid = !digits.is_empty() && digits.iter().all(|b| b.is_ascii_digit());
                    let parsed = if valid {
                        std::str::from_utf8(digits).ok().and_then(|v| v.parse::<u64>().ok())
                    } else {
                        None
                    };
                    let Some(n) = parsed else {
                        return Err(PyRuntimeError::new_err(
                            "ASGI application sent a non-numeric content-length",
                        ));
                    };
                    if declared_length.is_some_and(|prev| prev != n) {
                        return Err(PyRuntimeError::new_err(
                            "ASGI application sent conflicting content-length headers",
                        ));
                    }
                    // An identical repeat (middleware adding the header the
                    // app already set) goes out once: two Content-Length
                    // fields are what strict clients and proxies refuse as
                    // a smuggling vector (RFC 9112 6.3), even when they
                    // agree.
                    if declared_length.replace(n).is_some() {
                        return Ok(());
                    }
                }
                if name.eq_ignore_ascii_case(b"transfer-encoding") {
                    // Framing is the server's job (R-084). Passing an
                    // app-supplied `chunked` through would either pair it
                    // with our content-length or duplicate our own header,
                    // and the body bytes are not chunk-framed either way.
                    return Ok(());
                }
                if name.eq_ignore_ascii_case(b"connection") {
                    saw_connection = true;
                    // An option such as x-close-id must not end the pipeline.
                    saw_close |= has_token(value, b"close");
                }
                if name.eq_ignore_ascii_case(b"date") || name.eq_ignore_ascii_case(b"server") {
                    return Ok(()); // ours (R-084)
                }
                head.extend_from_slice(name);
                head.extend_from_slice(b": ");
                head.extend_from_slice(value);
                head.extend_from_slice(b"\r\n");
                Ok(())
            });
            if let Err(e) = parsed_headers {
                return Err(stale_or_err(core, tid, epoch, e));
            }
        }
        head.extend_from_slice(b"server: cadeloop\r\n");
        let head_slice = head.as_slice();
        let over = core
            .with_net(|net, reactor| {
                let unix = {
                    let now_ns = reactor.time_cached();
                    net.unix_now_secs(now_ns)
                };
                // Copy into a pooled buffer so start -> body -> on_send_done
                // runs with zero heap allocations in steady state.
                let date_len = date_line(net, unix).len();
                let mut buf = net.take_write_buf(head_slice.len() + date_len + 64);
                buf.extend_from_slice(head_slice);
                buf.extend_from_slice(date_line(net, unix));
                let Some(entry) = net.transports.get_mut(&tid) else {
                    net.put_write_buf(buf);
                    return Err(SendErr::Gone);
                };
                let net::ProtoKind::Http(conn) = &mut entry.proto else {
                    net.put_write_buf(buf);
                    return Err(SendErr::Gone);
                };
                if conn.req_epoch != epoch {
                    net.put_write_buf(buf);
                    return Err(SendErr::Gone);
                }
                if conn.resp != RespPhase::Idle {
                    net.put_write_buf(buf);
                    return Err(SendErr::Proto("http.response.start sent twice"));
                }
                conn.resp_head = buf;
                conn.resp_trailers = wants_trailers;
                conn.resp_started_with_length = declared_length.is_some();
                conn.resp_declared_length = declared_length;
                conn.resp_body_sent = 0;
                conn.resp_bodyless = status_forbids_body(status);
                conn.resp_empty = status_requires_empty_body(status);
                if saw_close {
                    conn.keep_alive = false;
                }
                conn.resp_app_connection = saw_connection;
                conn.resp = RespPhase::Started;
                conn.log_status = status;
                let staged = conn.tls.as_ref().map(|t| t.staged.len()).unwrap_or(0);
                Ok(entry.queued_bytes + staged > entry.high_water)
            })?
            .map_err(send_err)?;
        return Ok(Sent::Done { over_pressure: over });
    }

    if kind == "http.response.body" {
        let more = match message.get_item(intern!(py, "more_body"))? {
            Some(v) => match v.is_truthy() {
                Ok(b) => b,
                Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
            },
            None => false,
        };
        // Borrowed from the bytes object (the GIL is held for as long as
        // `body_obj` lives): its one copy is onto the wire buffer below.
        // Extracting it into a Vec first copied every body twice -- a full
        // extra memcpy per 16 KiB chunk of a streamed response.
        let body_obj = message.get_item(intern!(py, "body"))?;
        let owned: Vec<u8>;
        let mut bytes_obj: Option<&Bound<'_, pyo3::types::PyBytes>> = None;
        let body: &[u8] = match &body_obj {
            Some(v) if !v.is_none() => match v.cast::<pyo3::types::PyBytes>() {
                Ok(b) => {
                    bytes_obj = Some(b);
                    b.as_bytes()
                }
                Err(_) => match v.extract() {
                    Ok(vec) => {
                        owned = vec;
                        &owned
                    }
                    Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
                },
            },
            _ => &[],
        };
        let over = core
            .with_net(|net, reactor| {
                let backend = reactor.backend_mut();
                let Some(conn) = net.http_conn_mut(tid) else { return Err(SendErr::Gone) };
                if conn.req_epoch != epoch {
                    return Err(SendErr::Gone);
                }
                // A large body is not copied at all: the head (and any chunk
                // framing) is queued as before, and the kernel reads the body
                // out of the application's own bytes object, which the write
                // queue holds until it has (`http_enqueue_retained`). Copied
                // behind the head, a 64 KiB response paid for a 64 KiB buffer
                // and a memcpy into it -- a tenth of the server's CPU -- to
                // carry bytes that were already sitting still in memory. Not
                // under TLS, whose output is encrypted out of a staging buffer.
                let retain =
                    bytes_obj.filter(|_| body.len() >= net::HTTP_BODY_RETAIN_MIN && conn.tls.is_none());
                // Set where a branch below leaves the body out of `out`, to be
                // queued by reference behind it; `post` is what follows the
                // body on the wire then (chunk framing).
                let mut by_ref = false;
                let mut post: &'static [u8] = b"";
                match conn.resp {
                    RespPhase::Idle => {
                        return Err(SendErr::Proto("http.response.body before http.response.start"))
                    }
                    RespPhase::Done => {
                        return Err(SendErr::Proto("http.response.body after the response completed"))
                    }
                    RespPhase::AwaitingTrailers => {
                        return Err(SendErr::Proto(
                            "http.response.body after the body completed; send http.response.trailers",
                        ));
                    }
                    RespPhase::Started => {
                        // A message the declared length refuses leaves the
                        // response as it was. Checked after the head had been
                        // taken, the refusal dropped the head: an application
                        // that caught the error and sent a body that did fit
                        // put that body on the wire with no status line or
                        // headers in front of it.
                        if let Some(e) = length_mismatch(conn, body.len() as u64, !more) {
                            return Err(e);
                        }
                        // First body chunk decides the framing (R-084).
                        let mut out = std::mem::take(&mut conn.resp_head);
                        // Framing headers and the chunk-size line need < 64.
                        out.reserve(if retain.is_some() { 64 } else { body.len() + 64 });
                        let saw_length = conn.resp_started_with_length;
                        // A bodyless status must not carry body bytes AND must
                        // not carry framing headers: a client reading a 204/304
                        // starts the next response immediately, so a stray
                        // content-length/chunked header (or body) desynchronizes
                        // the keep-alive stream.
                        let bodyless = conn.resp_bodyless;
                        let empty = conn.resp_empty;
                        let head_req = conn.active_head || bodyless || empty;
                        let minor = conn.active_minor;
                        // A 205 frames up front even when the application
                        // means to stream: it is not in rule 1's self-framing
                        // set, so the client needs an explicit length, and no
                        // body byte will ever follow to justify chunked.
                        // Trailers ride in the chunked terminator and nowhere
                        // else, so a promised-trailers response has to stream
                        // even when the body arrives in one message.
                        let trailers = conn.resp_trailers && !head_req && minor >= 1 && !saw_length;
                        if (!more && !trailers) || empty {
                            if !saw_length && !bodyless {
                                out.extend_from_slice(b"content-length: ");
                                let framed = if empty { 0 } else { body.len() };
                                push_usize_ascii(&mut out, framed);
                                out.extend_from_slice(b"\r\n");
                            }
                            announce_keep_alive_10(conn, &mut out);
                            out.extend_from_slice(b"\r\n");
                            if !head_req {
                                if retain.is_some() {
                                    by_ref = true;
                                } else {
                                    out.extend_from_slice(body);
                                }
                            }
                            conn.resp_body_sent = if head_req { 0 } else { body.len() as u64 };
                            if more {
                                conn.raw_stream = true;
                                conn.resp = RespPhase::Streaming;
                            } else {
                                conn.resp = RespPhase::Done;
                            }
                        } else if !trailers && (saw_length || head_req || minor == 0) {
                            // Raw streaming: caller-framed (their CL), a HEAD
                            // response (no body bytes at all), or HTTP/1.0
                            // (close-delimited — chunked needs 1.1).
                            if minor == 0 && !saw_length && !head_req {
                                // Close-delimited only when the body length is
                                // genuinely implicit; HEAD and bodyless statuses
                                // are self-framing, so the connection survives.
                                conn.keep_alive = false;
                            }
                            announce_keep_alive_10(conn, &mut out);
                            out.extend_from_slice(b"\r\n");
                            if !head_req {
                                if retain.is_some() {
                                    by_ref = true;
                                } else {
                                    out.extend_from_slice(body);
                                }
                            }
                            conn.resp_body_sent = body.len() as u64;
                            conn.raw_stream = true;
                            conn.resp = RespPhase::Streaming;
                        } else {
                            out.extend_from_slice(b"transfer-encoding: chunked\r\n\r\n");
                            if retain.is_some() {
                                push_chunk_size(&mut out, body.len());
                                by_ref = true;
                                post = b"\r\n";
                            } else if !body.is_empty() {
                                push_chunk(&mut out, body);
                            }
                            conn.raw_stream = false;
                            conn.resp_body_sent = body.len() as u64;
                            conn.resp = if !more {
                                // Body done in one message, but the terminator
                                // waits for the trailers it has to carry.
                                RespPhase::AwaitingTrailers
                            } else {
                                RespPhase::Streaming
                            };
                        }
                        enqueue_body(py, net, backend, tid, out, retain.filter(|_| by_ref), post);
                        release_after_response(net, tid);
                    }
                    RespPhase::Streaming => {
                        // (Before anything is counted, as above: a refused
                        // message is not part of the body.)
                        let sent = conn.resp_body_sent.saturating_add(body.len() as u64);
                        if let Some(e) = length_mismatch(conn, sent, !more) {
                            return Err(e);
                        }
                        let raw = conn.raw_stream;
                        let head_req = conn.active_head || conn.resp_bodyless || conn.resp_empty;
                        let trailers = conn.resp_trailers;
                        conn.resp_body_sent = sent;
                        let mut finish_chunked = false;
                        if !more {
                            if !raw && !head_req && trailers {
                                // Terminator withheld: it and the trailer
                                // fields are one unit on the wire.
                                conn.resp = RespPhase::AwaitingTrailers;
                            } else {
                                finish_chunked = !raw && !head_req;
                                conn.resp = RespPhase::Done;
                            }
                        }
                        let cap = if retain.is_some() { 16 } else { body.len() + 16 };
                        let mut out = net.take_write_buf(cap);
                        if head_req {
                            // body bytes suppressed
                        } else if retain.is_some() {
                            by_ref = true;
                            if !raw {
                                push_chunk_size(&mut out, body.len());
                                post = b"\r\n";
                            }
                        } else if raw {
                            out.extend_from_slice(body);
                        } else if !body.is_empty() {
                            push_chunk(&mut out, body);
                        }
                        if finish_chunked {
                            if by_ref {
                                // Behind the body, which `out` precedes.
                                post = b"\r\n0\r\n\r\n";
                            } else {
                                out.extend_from_slice(b"0\r\n\r\n");
                            }
                        }
                        enqueue_body(py, net, backend, tid, out, retain.filter(|_| by_ref), post);
                        release_after_response(net, tid);
                    }
                }
                Ok(finish_send_in_cell(net, tid, epoch))
            })?
            .map_err(send_err)?;
        return Ok(Sent::Done { over_pressure: over });
    }

    if kind == "http.response.trailers" {
        let more = match message.get_item(intern!(py, "more_trailers"))? {
            Some(v) => match v.is_truthy() {
                Ok(b) => b,
                Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
            },
            None => false,
        };
        let mut fields: Vec<u8> = Vec::new();
        if let Some(headers) = message.get_item(intern!(py, "headers"))? {
            let parsed_trailers = visit_response_headers(py, &headers, |name, value| {
                // Same guard as the response head: a CR/LF here would
                // forge the end of the message and start a new one.
                if let Err(why) = validate_response_header(name, value) {
                    return Err(PyRuntimeError::new_err(format!(
                        "ASGI application sent an invalid trailer: {why}"
                    )));
                }
                // RFC 7230 4.1.2 forbids these in trailers: a recipient
                // that merges trailers into the header set would otherwise
                // have its framing or routing decided after the fact.
                if is_forbidden_trailer(name) {
                    return Err(PyRuntimeError::new_err(format!(
                        "ASGI application sent a trailer that is not allowed in trailers: {}",
                        String::from_utf8_lossy(name)
                    )));
                }
                fields.extend_from_slice(name);
                fields.extend_from_slice(b": ");
                fields.extend_from_slice(value);
                fields.extend_from_slice(b"\r\n");
                Ok(())
            });
            if let Err(e) = parsed_trailers {
                return Err(stale_or_err(core, tid, epoch, e));
            }
        }
        let over = core
            .with_net(|net, reactor| {
                let backend = reactor.backend_mut();
                let Some(conn) = net.http_conn_mut(tid) else { return Err(SendErr::Gone) };
                if conn.req_epoch != epoch {
                    return Err(SendErr::Gone);
                }
                if conn.resp == RespPhase::Done && conn.resp_trailers {
                    // Promised in http.response.start and sent as the extension
                    // requires, on a response that has no place for them: to a
                    // HEAD request, to an HTTP/1.0 client, or behind a declared
                    // content-length (trailers ride in the chunked terminator
                    // and nowhere else). The response is complete; they are
                    // dropped. Refusing them raised in an application that had
                    // done nothing wrong.
                    return Ok(finish_send_in_cell(net, tid, epoch));
                }
                if conn.resp != RespPhase::AwaitingTrailers {
                    return Err(SendErr::Proto(
                        "http.response.trailers without a preceding body that promised them",
                    ));
                }
                let mut out = Vec::with_capacity(fields.len() + 8);
                if conn.trailers_started {
                    out.extend_from_slice(&fields);
                } else {
                    // The terminating zero-length chunk introduces the
                    // trailer section; it was withheld until now.
                    conn.trailers_started = true;
                    out.extend_from_slice(b"0\r\n");
                    out.extend_from_slice(&fields);
                }
                if !more {
                    out.extend_from_slice(b"\r\n");
                    conn.resp = RespPhase::Done;
                }
                net::http_enqueue(py, net, backend, tid, out);
                release_after_response(net, tid);
                Ok(finish_send_in_cell(net, tid, epoch))
            })?
            .map_err(send_err)?;
        return Ok(Sent::Done { over_pressure: over });
    }

    if kind == "http.response.pathsend" {
        let stale =
            core.with_net(|net, _| net.http_conn_mut(tid).map(|c| c.req_epoch != epoch).unwrap_or(true))?;
        if stale {
            return Err(send_err(SendErr::Gone));
        }
        return Ok(Sent::FileToSend);
    }
    Err(stale_or_err(
        core,
        tid,
        epoch,
        PyRuntimeError::new_err(format!("unsupported ASGI message type: {mtype}")),
    ))
}

/// What `process_send` did with a message.
#[derive(PartialEq, Eq)]
enum Sent {
    /// Handled: validated, serialized, queued.
    Done { over_pressure: bool },
    /// An `http.response.pathsend`: the caller sends the file.
    FileToSend,
}

/// `cadeloop.server._send_file`, looked up once.
static SEND_FILE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

/// ASGI Path Send (`http.response.pathsend`): the response body is the
/// file at `path`.
///
/// Returns the awaitable that sends it. The sending itself is the
/// facade's `_send_file`, which reads the file and hands its contents to
/// this same callable as ordinary `http.response.body` messages: framing,
/// the declared-length check, HEAD suppression, TLS and write
/// backpressure are then the ones every body goes through, and a body of
/// 16 KiB or more is queued by reference, not copied (ADR-33).
fn pathsend(py: Python<'_>, send: &Bound<'_, HttpSend>, message: &Bound<'_, PyDict>) -> PyResult<Py<PyAny>> {
    let path = message
        .get_item(intern!(py, "path"))?
        .ok_or_else(|| PyRuntimeError::new_err("http.response.pathsend missing 'path'"))?;
    let helper = SEND_FILE
        .get_or_try_init(py, || py.import("cadeloop.server")?.getattr("_send_file").map(Bound::unbind))?;
    // A response that carries no body (HEAD, 204, 304, a 1xx) would have
    // every byte of the file read from disk and then dropped: the helper
    // is told, and ends the response without opening it.
    let this = send.get();
    let bodyless = this.core.bind(py).get().with_net(|net, _| {
        net.http_conn_mut(this.tid).is_some_and(|c| c.active_head || c.resp_bodyless || c.resp_empty)
    })?;
    helper.call1(py, (send, path, bodyless))
}

/// Fields RFC 7230 4.1.2 forbids in a trailer section.
///
/// Framing, routing and authentication must be decided from the header
/// section; a recipient that merges trailers in would otherwise have them
/// changed after the message was already being processed.
fn is_forbidden_trailer(name: &[u8]) -> bool {
    let mut lower = name.to_ascii_lowercase();
    lower.retain(|b| !b" \t".contains(b));
    matches!(
        lower.as_slice(),
        b"transfer-encoding"
            | b"content-length"
            | b"host"
            | b"cache-control"
            | b"expect"
            | b"max-forwards"
            | b"pragma"
            | b"range"
            | b"te"
            | b"authorization"
            | b"set-cookie"
            | b"content-encoding"
            | b"content-type"
            | b"content-range"
            | b"trailer"
    )
}

/// An HTTP/1.0 connection persists only if the response says so (RFC 7230
/// 6.3, appendix A.1.2). A 1.0 client that asked for keep-alive was kept
/// open without being told: one that then read to EOF waited out the idle
/// timeout for a response it already had. Called with the head's framing
/// settled, so a close-delimited body (keep_alive already cleared) is
/// never announced as persistent.
fn announce_keep_alive_10(conn: &HttpConn, out: &mut Vec<u8>) {
    if conn.active_minor == 0 && conn.keep_alive && !conn.resp_app_connection {
        out.extend_from_slice(b"connection: keep-alive\r\n");
    }
}

/// Enforce a declared `content-length` (R-084). Getting this wrong is not
/// a cosmetic error: on a keep-alive connection a short body makes the
/// client read the start of the NEXT response as this one's body, and a
/// long one makes the surplus look like a new response. Either way the
/// stream is desynchronized, which is the request-smuggling shape.
///
/// `sent`: the body's length with the message being checked.
fn length_mismatch(conn: &HttpConn, sent: u64, final_message: bool) -> Option<SendErr> {
    if conn.active_head || conn.resp_bodyless || conn.resp_empty {
        // No body goes on the wire, and for these the declared length
        // legitimately describes a body that is not being sent: a HEAD
        // response carries the would-be GET length (RFC 7231 4.3.2) and a
        // 304 the would-be 200's (RFC 7232 4.1).
        return None;
    }
    let declared = conn.resp_declared_length?;
    if sent > declared {
        return Some(SendErr::Proto("response body exceeded the declared content-length"));
    }
    if final_message && sent < declared {
        return Some(SendErr::Proto("response body was shorter than the declared content-length"));
    }
    None
}

fn push_chunk(out: &mut Vec<u8>, body: &[u8]) {
    push_chunk_size(out, body.len());
    out.extend_from_slice(body);
    out.extend_from_slice(b"\r\n");
}

/// The chunk-size line that opens a chunk of `len` bytes.
#[inline]
fn push_chunk_size(out: &mut Vec<u8>, mut len: usize) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut buf = [0u8; 18];
    let mut i = 16;
    buf[16] = b'\r';
    buf[17] = b'\n';
    loop {
        i -= 1;
        buf[i] = HEX[len & 0xf];
        len >>= 4;
        if len == 0 {
            break;
        }
    }
    out.extend_from_slice(&buf[i..]);
}

/// Queue one `http.response.body`'s wire bytes: `out`, then -- when the
/// body is sent from the application's bytes object rather than copied
/// into `out` -- that object's bytes, and `post` behind them. In-cell.
fn enqueue_body(
    py: Python<'_>,
    net: &mut NetState,
    backend: net::Backend<'_>,
    tid: u64,
    out: Vec<u8>,
    by_ref: Option<&Bound<'_, pyo3::types::PyBytes>>,
    post: &[u8],
) {
    match by_ref {
        Some(b) => {
            let data = b.as_bytes();
            let keep = b.clone().into_any().unbind();
            net::http_enqueue_retained(py, net, backend, tid, out, keep, data.as_ptr(), data.len(), post);
        }
        None => {
            debug_assert!(post.is_empty());
            net::http_enqueue(py, net, backend, tid, out);
        }
    }
}

/// Once the response is complete, receive() waiters parked beside it (a
/// disconnect listener running alongside the response) get
/// http.disconnect, as a receive() made from then on does (`HttpReceive`).
/// They used to stay parked until the app coroutine returned, so an app
/// that awaited one before returning never did. In-cell: the waiters
/// leave as events.
fn release_after_response(net: &mut NetState, tid: u64) {
    let Some(conn) = net.http_conn_mut(tid) else { return };
    if conn.resp != RespPhase::Done || conn.recv_waiters.is_empty() {
        return;
    }
    for fut in conn.take_recv_waiters() {
        net.events.push(net::NetEvent::HttpDisconnect { fut, ws: None });
    }
}

// --------------------------------------------------------------------- //
// request pump + completion handling (R-056, R-085)                     //
// --------------------------------------------------------------------- //

// --------------------------------------------------------------------- //
// native TLS termination (R-059)                                        //
// --------------------------------------------------------------------- //

static SSL_WANT_READ: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static SSL_WANT_WRITE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn ssl_exc<'py>(
    py: Python<'py>,
    cell: &'static PyOnceLock<Py<PyAny>>,
    name: &str,
) -> PyResult<&'py Py<PyAny>> {
    cell.get_or_try_init(py, || Ok(py.import("ssl")?.getattr(name)?.unbind()))
}

impl TlsState {
    fn new(session: TlsSession) -> Self {
        TlsState { session, handshaking: true, staged: Vec::new(), close_after: false, shutdown_sent: false }
    }

    #[cfg(feature = "rustls")]
    #[inline]
    pub(crate) fn can_encrypt_now(&self) -> bool {
        !self.handshaking
            && self.staged.is_empty()
            && !self.shutdown_sent
            && matches!(self.session, TlsSession::Rustls(_))
    }

    /// Encrypt `data` directly into caller-supplied pooled `out` buffer here,
    /// in the cell, if this is a rustls session ready to send now. Returns
    /// `Some(rest_staged)` on inline encryption, `None` to stage all.
    #[cfg(feature = "rustls")]
    pub(crate) fn encrypt_now_into(&mut self, data: &[u8], out: &mut Vec<u8>) -> Option<bool> {
        if self.handshaking || !self.staged.is_empty() || self.shutdown_sent {
            return None;
        }
        let TlsSession::Rustls(sess) = &mut self.session else { return None };
        let taken = crate::rustls_tls::encrypt(sess, data, out);
        let rest = taken < data.len();
        if rest {
            self.staged.extend_from_slice(&data[taken..]);
        }
        Some(rest)
    }
}

/// Build the per-connection TLS session (phase 2): a rustls session for a
/// `RustlsConfig`, else an SSLObject over a MemoryBIO pair.
pub(crate) fn tls_wrap(py: Python<'_>, ctx: &Py<PyAny>) -> PyResult<TlsState> {
    #[cfg(feature = "rustls")]
    if let Ok(config) = ctx.bind(py).cast::<crate::rustls_tls::RustlsConfig>() {
        let sess = crate::rustls_tls::new_session(config.get())?;
        return Ok(TlsState::new(TlsSession::Rustls(Box::new(sess))));
    }
    let ssl_mod = py.import("ssl")?;
    let inbio = ssl_mod.call_method0(intern!(py, "MemoryBIO"))?;
    let outbio = ssl_mod.call_method0(intern!(py, "MemoryBIO"))?;
    let kwargs = PyDict::new(py);
    kwargs.set_item(intern!(py, "server_side"), true)?;
    let sslobj = ctx.bind(py).call_method(intern!(py, "wrap_bio"), (&inbio, &outbio), Some(&kwargs))?;
    Ok(TlsState::new(TlsSession::OpenSsl {
        sslobj: sslobj.unbind(),
        inbio: inbio.unbind(),
        outbio: outbio.unbind(),
    }))
}

/// Drain the outgoing BIO onto the wire (ciphertext).
fn tls_pump_out(py: Python<'_>, core: &CoreLoop, tid: u64, outbio: &Py<PyAny>) -> PyResult<()> {
    let cipher: Vec<u8> = outbio.call_method0(py, intern!(py, "read"))?.extract(py)?;
    if !cipher.is_empty() {
        core.with_net(|net, reactor| {
            net::http_enqueue_raw(py, net, reactor.backend_mut(), tid, cipher);
        })?;
    }
    Ok(())
}

/// Inbound ciphertext for a TLS connection (phase 2, R-059): feed the
/// The negotiated ALPN protocol, when it is one this engine cannot serve.
///
/// `None` (no ALPN) and the HTTP/1 names are fine; anything else -- in
/// practice `h2`, which a general-purpose `SSLContext` usually advertises
/// -- means the peer will send a protocol the HTTP/1 parser cannot read.
fn alpn_unsupported(py: Python<'_>, sslobj: &Py<PyAny>) -> PyResult<Option<String>> {
    let selected = match sslobj.call_method0(py, intern!(py, "selected_alpn_protocol")) {
        Ok(v) => v,
        // Older/alternative SSL backends may not expose it at all; no
        // ALPN opinion is the same as no ALPN.
        Err(_) => return Ok(None),
    };
    if selected.is_none(py) {
        return Ok(None);
    }
    let name: String = selected.extract(py)?;
    if name == "http/1.1" || name == "http/1.0" {
        Ok(None)
    } else {
        Ok(Some(name))
    }
}

/// incoming BIO, drive the handshake, decrypt, and hand plaintext to the
/// HTTP/WS engine exactly as the plain recv path would.
pub(crate) fn tls_ingest(py: Python<'_>, slf: &Bound<'_, CoreLoop>, tid: u64, data: &[u8]) -> PyResult<()> {
    let core = slf.get();
    let Some(session) = core.with_net(|net, _| {
        net.http_conn_mut(tid).and_then(|c| c.tls.as_ref()).map(|t| match &t.session {
            TlsSession::OpenSsl { sslobj, inbio, outbio } => {
                Some((sslobj.clone_ref(py), inbio.clone_ref(py), outbio.clone_ref(py), t.handshaking))
            }
            #[cfg(feature = "rustls")]
            TlsSession::Rustls(_) => None,
        })
    })?
    else {
        return Ok(());
    };
    let Some((sslobj, inbio, outbio, mut handshaking)) = session else {
        #[cfg(feature = "rustls")]
        return tls_ingest_rustls(py, slf, tid, data);
        #[cfg(not(feature = "rustls"))]
        unreachable!();
    };
    inbio.call_method1(py, intern!(py, "write"), (PyBytes::new(py, data),))?;

    let want_read = ssl_exc(py, &SSL_WANT_READ, "SSLWantReadError")?.bind(py);
    let want_write = ssl_exc(py, &SSL_WANT_WRITE, "SSLWantWriteError")?.bind(py);
    if handshaking {
        match sslobj.call_method0(py, intern!(py, "do_handshake")) {
            Ok(_) => {
                if let Some(proto) = alpn_unsupported(py, &sslobj)? {
                    // The engine is HTTP/1-only. Feeding it what an `h2`
                    // client sends -- a connection preface and binary
                    // frames -- fails every request on an otherwise
                    // perfectly good TLS connection, which reads as "the
                    // server is broken" rather than "we do not speak
                    // this". Close instead, and say why.
                    core.report_net_error(
                        py,
                        &format!(
                            "TLS client negotiated ALPN {proto:?}, which cadeloop does not \
                             serve (HTTP/1.1 only) -- closing. Restrict the SSLContext with \
                             set_alpn_protocols([\"http/1.1\"])."
                        ),
                        py.None(),
                    )?;
                    core.with_net(|net, reactor| {
                        net::teardown_with(py, net, reactor.backend_mut(), tid, None);
                    })?;
                    core.drain_graveyards(py)?;
                    return Ok(());
                }
                handshaking = false;
                let flush = core.with_net(|net, _| {
                    if let Some(t) = net.http_conn_mut(tid).and_then(|c| c.tls.as_mut()) {
                        t.handshaking = false;
                        !t.staged.is_empty()
                    } else {
                        false
                    }
                })?;
                if flush {
                    tls_flush_conn(py, slf, tid)?;
                }
            }
            Err(e)
                if e.matches(py, want_read).unwrap_or(false)
                    || e.matches(py, want_write).unwrap_or(false) =>
            {
                tls_pump_out(py, core, tid, &outbio)?;
                return Ok(());
            }
            Err(_) => {
                // Handshake failure (bad ClientHello, cert rejection,
                // plain HTTP on a TLS port): drop the connection.
                core.with_net(|net, reactor| {
                    net::teardown_with(py, net, reactor.backend_mut(), tid, None);
                })?;
                core.drain_graveyards(py)?;
                return Ok(());
            }
        }
        tls_pump_out(py, core, tid, &outbio)?;
    }
    if handshaking {
        return Ok(());
    }

    // Decrypt everything available, then feed the engine.
    let mut plaintext: Vec<u8> = Vec::new();
    let mut peer_closed = false;
    loop {
        match sslobj.call_method1(py, intern!(py, "read"), (65536,)) {
            Ok(obj) => {
                // Read in place: extracting it as a Vec copied every
                // decrypted chunk once more before this copy.
                let obj = obj.into_bound(py);
                let chunk = obj.cast::<PyBytes>()?.as_bytes();
                if chunk.is_empty() {
                    // close_notify: handled once what came before it is
                    // delivered (http_peer_finished).
                    peer_closed = true;
                    break;
                }
                plaintext.extend_from_slice(chunk);
            }
            // WANT_WRITE is retryable here too, not just on the write
            // path: after the handshake, a TLS state transition (a
            // renegotiation or a key update) can require records to go
            // OUT before decryption can continue. Treating it as fatal
            // tore down a perfectly valid session; the pump below flushes
            // whatever the transition produced and the peer's answer
            // re-enters through tls_ingest.
            Err(e)
                if e.matches(py, want_read).unwrap_or(false)
                    || e.matches(py, want_write).unwrap_or(false) =>
            {
                break
            }
            Err(_) => {
                core.with_net(|net, reactor| {
                    net::teardown_with(py, net, reactor.backend_mut(), tid, None);
                })?;
                core.drain_graveyards(py)?;
                return Ok(());
            }
        }
    }
    tls_pump_out(py, core, tid, &outbio)?;
    // Peer bytes are exactly what a WANT_READ from SSL_write was waiting
    // for, so retry any plaintext `tls_flush_conn` had to re-stage.
    // Without this the response would sit staged forever: the TlsFlush
    // event only fires on the empty -> non-empty transition.
    let restaged = core.with_net(|net, _| {
        net.http_conn_mut(tid).and_then(|c| c.tls.as_ref()).map(|t| !t.staged.is_empty()).unwrap_or(false)
    })?;
    if restaged {
        tls_flush_conn(py, slf, tid)?;
    }
    tls_deliver(py, slf, tid, plaintext)?;
    if peer_closed {
        tls_peer_finished(py, core, tid)?;
    }
    Ok(())
}

/// The peer's `close_notify`, after the plaintext that preceded it.
fn tls_peer_finished(py: Python<'_>, core: &CoreLoop, tid: u64) -> PyResult<()> {
    core.with_net(|net, reactor| net::http_peer_finished(py, net, reactor.backend_mut(), tid))?;
    core.drain_graveyards(py)
}

/// Decrypted bytes into the HTTP/WS engine, exactly as the plain receive
/// path hands it what it read.
fn tls_deliver(py: Python<'_>, slf: &Bound<'_, CoreLoop>, tid: u64, plaintext: Vec<u8>) -> PyResult<()> {
    let core = slf.get();
    if plaintext.is_empty() {
        return Ok(());
    }
    let pump = core.with_net(|net, reactor| {
        let backend = reactor.backend_mut();
        let Some(conn) = net.http_conn_mut(tid) else { return false };
        if conn.ws.is_some() {
            ws_ingest(py, net, backend, tid, &plaintext);
            false
        } else if conn.deferred_error.is_some() {
            false // the parser is dead (conn_parse_failed): discarded
        } else {
            match conn_feed(conn, &plaintext) {
                // R-087 parity with the plaintext path: a pre-dispatch WS
                // flood past WS_MAX_MESSAGE drops the connection. This arm
                // touches no `conn` field, so `net` is free to borrow.
                Ok(outcome) if outcome.oversize_ws_trailing => {
                    net::teardown_with(py, net, backend, tid, None);
                    false
                }
                Ok(outcome) => {
                    // TLS reads are driven by the ciphertext recv, which
                    // this path does not repost; flagging the connection
                    // keeps the budget honest so http_resume_reading has
                    // something to release when the queue drains.
                    if outcome.pause_reading {
                        conn.pipeline_paused = true;
                    }
                    if outcome.owes_continue && continue_now_or_later(conn) {
                        // Staged as plaintext like any other response
                        // byte; the TlsFlush below encrypts it.
                        net::http_enqueue(py, net, backend, tid, CONTINUE_RESPONSE.to_vec());
                    }
                    outcome.pump
                }
                Err(e) => {
                    // R-086 parity: answered in its pipeline position
                    // (conn_parse_failed), staged via TLS.
                    conn_parse_failed(py, net, backend, tid, e)
                }
            }
        }
    })?;
    if pump {
        pump_requests(py, slf, tid)?;
    }
    Ok(())
}

/// Encrypt staged plaintext and hand ciphertext to the write queue
/// (phase 2, R-059). Consumes a deferred close once the stage is empty.
pub(crate) fn tls_flush_conn(py: Python<'_>, slf: &Bound<'_, CoreLoop>, tid: u64) -> PyResult<()> {
    let core = slf.get();
    let Some(session) = core.with_net(|net, _| {
        net.http_conn_mut(tid).and_then(|c| c.tls.as_mut()).map(|t| match &t.session {
            TlsSession::OpenSsl { sslobj, outbio, .. } => Some((
                sslobj.clone_ref(py),
                outbio.clone_ref(py),
                std::mem::take(&mut t.staged),
                t.close_after,
                t.handshaking,
            )),
            #[cfg(feature = "rustls")]
            TlsSession::Rustls(_) => None,
        })
    })?
    else {
        return Ok(());
    };
    let Some((sslobj, outbio, staged, close_after, handshaking)) = session else {
        #[cfg(feature = "rustls")]
        return tls_flush_rustls(py, slf, tid);
        #[cfg(not(feature = "rustls"))]
        unreachable!();
    };
    if handshaking {
        // Not ready: re-stage; the handshake completion re-flushes.
        core.with_net(|net, _| {
            if let Some(t) = net.http_conn_mut(tid).and_then(|c| c.tls.as_mut()) {
                let mut back = staged;
                back.extend_from_slice(&t.staged);
                t.staged = back;
            }
        })?;
        return Ok(());
    }
    // Plaintext SSL_write has not consumed yet. Anything left here is
    // re-staged and retried; it must never be dropped, and `close_after`
    // must not fire while it is outstanding, or the response is silently
    // truncated on the wire with no error raised anywhere.
    let mut remaining: &[u8] = &staged;
    while !remaining.is_empty() {
        // A chunk at a time, pumping the ciphertext out between them: the
        // whole staged body in one write held it four or five times over
        // (the staged bytes, their Python copy, the ciphertext in the BIO,
        // its read and that read's copy). After a retryable failure the
        // retry is never shorter than the write that failed -- the chunk
        // size is fixed and what is re-staged only grows -- as OpenSSL
        // requires of a retried SSL_write.
        let chunk = &remaining[..remaining.len().min(TLS_WRITE_CHUNK)];
        match sslobj.call_method1(py, intern!(py, "write"), (PyBytes::new(py, chunk),)) {
            Ok(n) => {
                // SSLObject.write returns the plaintext bytes consumed.
                // With an unbounded MemoryBIO that is normally all of them,
                // but the contract permits fewer and dropping the tail
                // would corrupt the body silently.
                let written: usize = n.extract(py).unwrap_or(chunk.len()).min(chunk.len());
                if written == 0 {
                    break; // no progress; wait for the peer
                }
                remaining = &remaining[written..];
                // Drain between chunks so the out BIO cannot be the thing
                // holding up the next write.
                tls_pump_out(py, core, tid, &outbio)?;
            }
            Err(e) => {
                // WANT_READ/WANT_WRITE are retryable states, not failures:
                // a renegotiation needs peer bytes before more plaintext
                // can be encrypted. Tearing the connection down here (and
                // discarding the plaintext taken above) turned an ordinary
                // TLS state transition into a lost response.
                let want_read = ssl_exc(py, &SSL_WANT_READ, "SSLWantReadError")?;
                let want_write = ssl_exc(py, &SSL_WANT_WRITE, "SSLWantWriteError")?;
                if !(e.is_instance(py, want_read.bind(py)) || e.is_instance(py, want_write.bind(py))) {
                    core.with_net(|net, reactor| {
                        net::teardown_with(py, net, reactor.backend_mut(), tid, None);
                    })?;
                    core.drain_graveyards(py)?;
                    return Ok(());
                }
                break;
            }
        }
    }
    // Push out whatever ciphertext this produced: a retryable state
    // usually needs those records to reach the peer before it can make
    // progress, and the peer's reply re-enters through `tls_ingest`,
    // which re-flushes anything still staged.
    tls_pump_out(py, core, tid, &outbio)?;
    if !remaining.is_empty() {
        // Re-stage in front of anything queued while we were outside the
        // cell, preserving stream order, and hold off the close.
        let rest = remaining.to_vec();
        core.with_net(|net, _| {
            if let Some(t) = net.http_conn_mut(tid).and_then(|c| c.tls.as_mut()) {
                let mut back = rest;
                back.extend_from_slice(&t.staged);
                t.staged = back;
            }
        })?;
        return Ok(());
    }
    if close_after {
        tls_send_close_notify(py, core, tid, &sslobj, &outbio)?;
        core.with_net(|net, reactor| {
            if let Some(t) = net.http_conn_mut(tid).and_then(|c| c.tls.as_mut()) {
                t.close_after = false;
            }
            net::http_close_after_write(py, net, reactor.backend_mut(), tid);
        })?;
    }
    Ok(())
}

/// Inbound ciphertext on a rustls session (ADR-51): decrypted inside the
/// state cell, with no Python call per record, and the plaintext handed
/// to the engine as the OpenSSL path hands it. A handshake that finishes
/// here releases whatever response bytes were staged behind it.
#[cfg(feature = "rustls")]
fn tls_ingest_rustls(py: Python<'_>, slf: &Bound<'_, CoreLoop>, tid: u64, data: &[u8]) -> PyResult<()> {
    use crate::rustls_tls::Ingested;
    let core = slf.get();
    let step = core.with_net(|net, reactor| {
        let backend = reactor.backend_mut();
        let mut plaintext = Vec::new();
        let mut out = Vec::new();
        let (result, flush) = {
            let tls = net.http_conn_mut(tid).and_then(|c| c.tls.as_mut())?;
            let TlsSession::Rustls(sess) = &mut tls.session else { return None };
            let result = crate::rustls_tls::ingest(sess, data, &mut plaintext, &mut out);
            let was = tls.handshaking;
            tls.handshaking = sess.is_handshaking();
            (result, was && !tls.handshaking && !tls.staged.is_empty())
        };
        net::http_enqueue_raw(py, net, backend, tid, out);
        Some(match result {
            Ingested::Failed => {
                // A failed handshake (a bad ClientHello, an unacceptable
                // client certificate, plain HTTP on the TLS port) or a
                // corrupt record: dropped, as the OpenSSL path drops it.
                net::teardown_with(py, net, backend, tid, None);
                None
            }
            // A close_notify is handled once the plaintext before it is
            // delivered (http_peer_finished).
            Ingested::Ok { peer_closed } => Some((plaintext, flush, peer_closed)),
        })
    })?;
    match step {
        None => Ok(()),
        Some(None) => core.drain_graveyards(py),
        Some(Some((plaintext, flush, peer_closed))) => {
            if flush {
                tls_flush_conn(py, slf, tid)?;
            }
            tls_deliver(py, slf, tid, plaintext)?;
            if peer_closed {
                tls_peer_finished(py, core, tid)?;
            }
            Ok(())
        }
    }
}

/// Staged plaintext on a rustls session -- held back by its handshake --
/// and the deferred close: encrypted in the cell, then the `close_notify`
/// alert when a close is owed.
#[cfg(feature = "rustls")]
fn tls_flush_rustls(py: Python<'_>, slf: &Bound<'_, CoreLoop>, tid: u64) -> PyResult<()> {
    let core = slf.get();
    let failed = core.with_net(|net, reactor| {
        let backend = reactor.backend_mut();
        let (out, close, failed) = {
            let Some(tls) = net.http_conn_mut(tid).and_then(|c| c.tls.as_mut()) else { return false };
            if tls.handshaking {
                return false; // its completion flushes (tls_ingest_rustls)
            }
            let TlsSession::Rustls(sess) = &mut tls.session else { return false };
            let staged = std::mem::take(&mut tls.staged);
            let mut out = Vec::with_capacity(staged.len() + staged.len() / 256 + 64);
            let taken =
                if tls.shutdown_sent { 0 } else { crate::rustls_tls::encrypt(sess, &staged, &mut out) };
            // A session that cannot take a response it owes cannot finish
            // it either: dropped, not truncated on the wire.
            let failed = taken < staged.len();
            let close = tls.close_after && !failed;
            if close {
                tls.close_after = false;
                if !tls.shutdown_sent {
                    tls.shutdown_sent = true;
                    crate::rustls_tls::close_notify(sess, &mut out);
                }
            }
            (out, close, failed)
        };
        net::http_enqueue_raw(py, net, backend, tid, out);
        if failed {
            net::teardown_with(py, net, backend, tid, None);
        } else if close {
            net::http_close_after_write(py, net, backend, tid);
        }
        failed
    })?;
    if failed {
        core.drain_graveyards(py)?;
    }
    Ok(())
}

/// Queue the TLS `close_notify` alert ahead of the socket shutdown
/// (R-059).
///
/// Without it the peer sees the TCP connection end mid-session -- a
/// ragged EOF -- and a strict client reports `SSLEOFError` even though
/// the HTTP response (or WebSocket close) that preceded it was complete
/// and correct.
///
/// `SSLObject.unwrap()` writes the alert into the out BIO and then raises
/// `SSLWantReadError`, because a full TLS shutdown is a two-way exchange
/// and it also wants the peer's alert back. We do not wait for that: a
/// server closing after its own response has nothing further to read, and
/// blocking on the peer would turn a clean close into a hang. Sending
/// ours is what makes the EOF orderly.
fn tls_send_close_notify(
    py: Python<'_>,
    core: &CoreLoop,
    tid: u64,
    sslobj: &Py<PyAny>,
    outbio: &Py<PyAny>,
) -> PyResult<()> {
    let already = core.with_net(|net, _| match net.http_conn_mut(tid).and_then(|c| c.tls.as_mut()) {
        Some(t) if t.shutdown_sent => true,
        Some(t) => {
            t.shutdown_sent = true;
            false
        }
        None => true,
    })?;
    if already {
        return Ok(());
    }
    // Any exception here -- the expected want-read, or a session already
    // torn down by the peer -- means no alert to send and nothing useful
    // left to do, since the connection is closing either way.
    let _ = sslobj.call_method0(py, intern!(py, "unwrap"));
    tls_pump_out(py, core, tid, outbio)
}

/// R-087: websocket.* sends (accept / send / close).
fn ws_send(
    py: Python<'_>,
    core: &CoreLoop,
    send: &HttpSend,
    kind: &str,
    message: &Bound<'_, PyDict>,
) -> PyResult<Sent> {
    use cadeloop_core::ws;
    let tid = send.tid;
    let epoch = send.epoch;
    match kind {
        "websocket.accept" => {
            let subprotocol: Option<String> = match message.get_item(intern!(py, "subprotocol"))? {
                Some(v) if !v.is_none() => match v.extract() {
                    Ok(s) => Some(s),
                    Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
                },
                _ => None,
            };
            // The 101 is a real HTTP response head, so it needs the same
            // response-splitting guard as http.response.start: a CR/LF in a
            // subprotocol or extra header would forge frames on the wire.
            // Validate before touching the connection, so a rejected accept
            // leaves `wsc.accepted` clear and the app can retry.
            if let Some(sp) = &subprotocol {
                if let Err(why) = validate_response_header(b"sec-websocket-protocol", sp.as_bytes()) {
                    return Err(stale_or_err(
                        core,
                        tid,
                        epoch,
                        PyRuntimeError::new_err(format!(
                            "websocket.accept sent an invalid subprotocol: {why}"
                        )),
                    ));
                }
                // RFC 6455 4.1: the selected subprotocol must be one the
                // client offered. Sending an unoffered one produced a
                // handshake that looked clean here and made browsers fail
                // the connection immediately -- a disconnect with nothing
                // on the server side to explain it.
                let offered = core.with_net(|net, _| match net.http_conn_mut(tid) {
                    Some(c) if c.req_epoch == epoch => {
                        Ok(c.ws.as_ref().map(|w| w.offered.clone()).unwrap_or_default())
                    }
                    _ => Err(SendErr::Gone),
                })?;
                let offered = offered.map_err(send_err)?;
                if !offered.iter().any(|o| o == sp) {
                    return Err(PyRuntimeError::new_err(format!(
                        "websocket.accept selected subprotocol {sp:?}, which the client \
                         did not offer (offered: {offered:?})"
                    )));
                }
            }
            let mut extra: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
            if let Some(headers) = message.get_item(intern!(py, "headers"))? {
                let parsed = visit_response_headers(py, &headers, |name, value| {
                    if let Err(why) = validate_response_header(name, value) {
                        return Err(PyRuntimeError::new_err(format!(
                            "websocket.accept sent an invalid response header: {why}"
                        )));
                    }
                    // The server generates the handshake fields itself.
                    // Letting an app add its own produces a 101 with
                    // conflicting duplicates, which a compliant client may
                    // reject and intermediaries may resolve differently.
                    // Subprotocol selection has its own dedicated key.
                    const RESERVED: [&[u8]; 4] =
                        [b"sec-websocket-accept", b"sec-websocket-protocol", b"upgrade", b"connection"];
                    if RESERVED.iter().any(|r| name.eq_ignore_ascii_case(r)) {
                        return Err(PyRuntimeError::new_err(format!(
                            "websocket.accept may not set {:?}; it is part of the handshake \
                             the server generates (use 'subprotocol' to select one)",
                            String::from_utf8_lossy(name)
                        )));
                    }
                    // Extensions are negotiated, not declared, and by the
                    // server: it answers a client's offer of
                    // permessage-deflate itself when `ws_compression` is
                    // on, and negotiates nothing otherwise -- `WsRx` then
                    // fails any frame with an RSV bit set (RFC 6455 5.2).
                    // Forwarding an app's own header told the client to
                    // compress and then killed the connection with 1002 on
                    // its first data frame, which reads as a client bug.
                    // Refuse at accept time instead.
                    if name.eq_ignore_ascii_case(b"sec-websocket-extensions") {
                        return Err(PyRuntimeError::new_err(
                            "websocket.accept may not set 'sec-websocket-extensions'; the \
                             server negotiates extensions itself (permessage-deflate, with \
                             the ws_compression setting), and a client that honored an \
                             application's header would be disconnected for setting a \
                             reserved bit",
                        ));
                    }
                    extra.push((name.to_vec(), value.to_vec()));
                    Ok(())
                });
                if let Err(e) = parsed {
                    return Err(stale_or_err(core, tid, epoch, e));
                }
            }
            let (deflate_enabled, over, dirty) = core
                .with_net(|net, reactor| {
                    let backend = reactor.backend_mut();
                    let Some(conn) = net.http_conn_mut(tid) else { return Err(SendErr::Gone) };
                    if conn.req_epoch != epoch {
                        return Err(SendErr::Gone);
                    }
                    let Some(wsc) = conn.ws.as_mut() else { return Err(SendErr::Gone) };
                    if wsc.accepted {
                        return Err(SendErr::Proto("websocket.accept sent twice"));
                    }
                    wsc.accepted = true;
                    let mut head = Vec::with_capacity(192);
                    head.extend_from_slice(b"HTTP/1.1 101 Switching Protocols\r\n");
                    head.extend_from_slice(b"upgrade: websocket\r\nconnection: Upgrade\r\n");
                    head.extend_from_slice(b"sec-websocket-accept: ");
                    head.extend_from_slice(ws::accept_key(&wsc.key).as_bytes());
                    head.extend_from_slice(b"\r\n");
                    if let Some(sp) = &subprotocol {
                        head.extend_from_slice(b"sec-websocket-protocol: ");
                        head.extend_from_slice(sp.as_bytes());
                        head.extend_from_slice(b"\r\n");
                    }
                    let mut deflate_enabled = false;
                    if let Some(response) = wsc.deflate_response.take() {
                        // The client offered permessage-deflate and it is
                        // enabled: from the 101 on, either side may send
                        // a message compressed.
                        head.extend_from_slice(b"sec-websocket-extensions: ");
                        head.extend_from_slice(response.as_bytes());
                        head.extend_from_slice(b"\r\n");
                        wsc.deflate = true;
                        wsc.rx.allow_deflate();
                        deflate_enabled = true;
                    }
                    for (n, v) in &extra {
                        head.extend_from_slice(n);
                        head.extend_from_slice(b": ");
                        head.extend_from_slice(v);
                        head.extend_from_slice(b"\r\n");
                    }
                    head.extend_from_slice(b"\r\n");
                    conn.log_status = 101;
                    let trailing = std::mem::take(&mut conn.ws_trailing);
                    net::http_enqueue(py, net, backend, tid, head);
                    if !trailing.is_empty() {
                        // Client frames that raced ahead of the accept.
                        ws_ingest(py, net, backend, tid, &trailing);
                    }
                    let over = finish_send_in_cell(net, tid, epoch);
                    let dirty = net.has_graveyards() || net.has_special_graveyards();
                    Ok((deflate_enabled, over, dirty))
                })?
                .map_err(send_err)?;
            if deflate_enabled {
                send.ws_deflate.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            if dirty {
                core.drain_graveyards(py)?;
            }
            Ok(Sent::Done { over_pressure: over })
        }
        "websocket.send" => {
            let deflate = send.ws_deflate.load(std::sync::atomic::Ordering::Relaxed);
            // The frame is built straight from the message's own storage
            // (the str's UTF-8, the bytes object's buffer) directly into a
            // pooled write buffer inside `with_net` (zero heap allocation for
            // un-deflated frames). A large plain `bytes` payload is not copied
            // at all -- `Large` keeps the object and the kernel gathers the
            // header and body straight out of it (`http_enqueue_retained`).
            enum WsFrameOut<'a, 'py> {
                Inline { hdr: [u8; 10], hlen: usize, data: &'a [u8] },
                Large { hdr: [u8; 10], hlen: usize, pb: &'a Bound<'py, PyBytes> },
                Owned(Vec<u8>),
            }
            let text_obj = message.get_item(intern!(py, "text"))?;
            let bytes_obj = match &text_obj {
                Some(t) if !t.is_none() => None,
                _ => message.get_item(intern!(py, "bytes"))?,
            };
            let frame_out: WsFrameOut<'_, '_> = match &text_obj {
                Some(t) if !t.is_none() => {
                    let s = match t.cast::<PyString>() {
                        Ok(s) => s,
                        Err(e) => return Err(stale_or_err(core, tid, epoch, e.into())),
                    };
                    let text = match s.to_str() {
                        Ok(s) => s.as_bytes(),
                        Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
                    };
                    match ws_frame_maybe_deflated(py, core, deflate, ws::OP_TEXT, text) {
                        Some(frame) => WsFrameOut::Owned(frame),
                        None => {
                            let mut hdr = [0u8; 10];
                            let hlen = ws::write_frame_header(&mut hdr, ws::OP_TEXT, text.len());
                            WsFrameOut::Inline { hdr, hlen, data: text }
                        }
                    }
                }
                _ => match &bytes_obj {
                    Some(b) if !b.is_none() => match b.cast::<PyBytes>() {
                        Ok(pb) => {
                            let data = pb.as_bytes();
                            match ws_frame_maybe_deflated(py, core, deflate, ws::OP_BINARY, data) {
                                Some(frame) => WsFrameOut::Owned(frame),
                                None if data.len() >= net::HTTP_BODY_RETAIN_MIN => {
                                    let mut hdr = [0u8; 10];
                                    let hlen = ws::write_frame_header(&mut hdr, ws::OP_BINARY, data.len());
                                    WsFrameOut::Large { hdr, hlen, pb }
                                }
                                None => {
                                    let mut hdr = [0u8; 10];
                                    let hlen = ws::write_frame_header(&mut hdr, ws::OP_BINARY, data.len());
                                    WsFrameOut::Inline { hdr, hlen, data }
                                }
                            }
                        }
                        Err(_) => {
                            let v: Vec<u8> = match b.extract() {
                                Ok(v) => v,
                                Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
                            };
                            WsFrameOut::Owned(
                                ws_frame_maybe_deflated(py, core, deflate, ws::OP_BINARY, &v)
                                    .unwrap_or_else(|| ws::frame(ws::OP_BINARY, &v)),
                            )
                        }
                    },
                    _ => {
                        return Err(stale_or_err(
                            core,
                            tid,
                            epoch,
                            PyRuntimeError::new_err("websocket.send needs 'text' or 'bytes'"),
                        ));
                    }
                },
            };
            let over = core
                .with_net(|net, reactor| {
                    let backend = reactor.backend_mut();
                    let state = net.http_conn_mut(tid).and_then(|c| {
                        if c.req_epoch != epoch {
                            return None;
                        }
                        c.ws.as_ref().map(|w| (w.accepted, w.closing, w.app_closed, c.tls.is_some()))
                    });
                    match state {
                        None => Err(SendErr::Gone),
                        Some((true, false, _, tls)) => {
                            match frame_out {
                                WsFrameOut::Inline { hdr, hlen, data } => {
                                    let mut buf = net.take_write_buf(hlen + data.len());
                                    buf.extend_from_slice(&hdr[..hlen]);
                                    buf.extend_from_slice(data);
                                    net::http_enqueue(py, net, backend, tid, buf);
                                }
                                WsFrameOut::Large { hdr, hlen, pb } if !tls => {
                                    let data = pb.as_bytes();
                                    let keep = pb.clone().into_any().unbind();
                                    let mut pre = net.take_write_buf(hlen);
                                    pre.extend_from_slice(&hdr[..hlen]);
                                    net::http_enqueue_retained(
                                        py,
                                        net,
                                        backend,
                                        tid,
                                        pre,
                                        keep,
                                        data.as_ptr(),
                                        data.len(),
                                        b"",
                                    );
                                }
                                // TLS encrypts out of a staging buffer: the
                                // frame goes there whole.
                                WsFrameOut::Large { hdr, hlen, pb } => {
                                    let data = pb.as_bytes();
                                    let mut whole = net.take_write_buf(hlen + data.len());
                                    whole.extend_from_slice(&hdr[..hlen]);
                                    whole.extend_from_slice(data);
                                    net::http_enqueue(py, net, backend, tid, whole);
                                }
                                WsFrameOut::Owned(payload) => {
                                    net::http_enqueue(py, net, backend, tid, payload)
                                }
                            }
                            Ok(net::write_pressure(net, tid).map(|(q, h, _)| q > h).unwrap_or(false))
                        }
                        // Closing without the app having closed it: the peer's
                        // close frame, a protocol failure or the shutdown 1012
                        // got there first. That is a disconnected client, which
                        // ASGI reports from send() as an OSError -- the error
                        // the same send raises a moment later, once the
                        // connection is torn down. A RuntimeError here read as
                        // an application bug (Starlette maps only OSError to
                        // WebSocketDisconnect).
                        Some((true, true, false, _)) => Err(SendErr::Gone),
                        _ => Err(SendErr::Proto("websocket.send before accept or after close")),
                    }
                })?
                .map_err(send_err)?;
            Ok(Sent::Done { over_pressure: over })
        }
        "websocket.close" => {
            let code: u16 = match message.get_item(intern!(py, "code"))? {
                Some(v) if !v.is_none() => match v.extract() {
                    Ok(c) => c,
                    Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
                },
                _ => 1000,
            };
            let reason: String = match message.get_item(intern!(py, "reason"))? {
                Some(v) if !v.is_none() => match v.extract() {
                    Ok(r) => r,
                    Err(e) => return Err(stale_or_err(core, tid, epoch, e)),
                },
                _ => String::new(),
            };
            // RFC 6455 §7.4: 1005/1006/1015 are "not present on the wire"
            // codes and 1004 is reserved, so a peer must treat a close
            // frame carrying one as a protocol error rather than the
            // shutdown the application asked for.
            if !ws::valid_close_code(code) {
                return Err(stale_or_err(
                    core,
                    tid,
                    epoch,
                    PyRuntimeError::new_err(format!(
                        "websocket.close sent a reserved or invalid close code: {code}"
                    )),
                ));
            }
            let (over, dirty) = core
                .with_net(|net, reactor| {
                    let backend = reactor.backend_mut();
                    let Some(conn) = net.http_conn_mut(tid) else { return Err(SendErr::Gone) };
                    if conn.req_epoch != epoch {
                        return Err(SendErr::Gone);
                    }
                    let Some(wsc) = conn.ws.as_mut() else { return Err(SendErr::Gone) };
                    wsc.app_closed = true;
                    if wsc.accepted {
                        if !wsc.closing {
                            wsc.closing = true;
                            let f = ws::close_frame(code, &reason);
                            net::http_enqueue(py, net, backend, tid, f);
                        }
                    } else {
                        // ASGI: closing before accept REJECTS the handshake.
                        wsc.accepted = true;
                        wsc.closing = true;
                        conn.log_status = 403;
                        let body = error_response_for(conn, ParseError { status: 403, reason: "forbidden" });
                        net::http_enqueue(py, net, backend, tid, body);
                    }
                    net::http_close_after_write(py, net, backend, tid);
                    let over = net::write_pressure(net, tid).map(|(q, h, _)| q > h).unwrap_or(false);
                    let dirty = net.has_graveyards() || net.has_special_graveyards();
                    Ok((over, dirty))
                })?
                .map_err(send_err)?;
            if dirty {
                core.drain_graveyards(py)?;
            }
            Ok(Sent::Done { over_pressure: over })
        }
        other => Err(stale_or_err(
            core,
            tid,
            epoch,
            PyRuntimeError::new_err(format!("unsupported ASGI message {other:?} on a websocket connection")),
        )),
    }
}

/// R-087: inbound socket bytes for a WS-mode connection (called from the
/// recv path and for handshake-raced bytes at accept). In-cell.
pub(crate) fn ws_ingest(
    py: Python<'_>,
    net: &mut NetState,
    backend: crate::net::Backend<'_>,
    tid: u64,
    data: &[u8],
) {
    let mut evs = std::mem::take(&mut net.ws_ev_scratch);
    evs.clear();
    let accept_state = match net.http_conn_mut(tid) {
        Some(conn) => match conn.ws.as_mut() {
            Some(wsc) if !wsc.accepted => {
                // Pre-accept client frames wait for the handshake to finish. The
                // app may be doing arbitrary work before it accepts (auth, a
                // database round-trip), and a client is free to stream during that
                // window, so this needs the same cap the accepted path enforces --
                // otherwise one connection can grow it until the worker dies.
                if conn.ws_trailing.len() + data.len() > WS_MAX_MESSAGE {
                    // The 101 has NOT been sent yet -- the app has not accepted --
                    // so the peer is still parsing an HTTP response. Writing a
                    // WebSocket close frame here (which my first version of this
                    // cap did) puts raw binary where a status line belongs. Answer
                    // in the protocol actually in effect.
                    let resp =
                        error_response_for(conn, ParseError { status: 413, reason: "payload too large" });
                    conn.ws_trailing.clear();
                    Some(Some(resp))
                } else {
                    conn.ws_trailing.extend_from_slice(data);
                    Some(None)
                }
            }
            Some(wsc) => {
                wsc.rx_reads = wsc.rx_reads.wrapping_add(1);
                wsc.rx.push(data, &mut evs);
                wsc.held.extend(evs.drain(..));
                None
            }
            None => Some(None),
        },
        None => Some(None),
    };
    if evs.capacity() <= 256 {
        net.ws_ev_scratch = evs;
    }
    if let Some(maybe_resp) = accept_state {
        if let Some(resp) = maybe_resp {
            net::http_enqueue(py, net, backend, tid, resp);
            net::http_close_after_write(py, net, backend, tid);
        }
        return;
    }
    ws_admit(py, net, backend, tid);
}

/// Move what the parser produced into the inbox, in order, for as long as
/// the inbox has room, then settle whether the connection should be
/// reading. Called when frames arrive and whenever receive() takes a
/// message out. In-cell.
///
/// The budget is looked at before every message, not once per read. It
/// used to be checked after a whole read had been turned into messages,
/// which was sound while a message was no larger than the bytes it came
/// in. With permessage-deflate it can be a thousand times larger: a read
/// of 48 KiB held 48 messages of 1 MiB each, all inflated -- on the loop's
/// thread -- before anything was held back. Now at most the budget plus
/// the one message that crossed it is ever inflated and waiting, and the
/// rest of the read waits in `held` as it arrived.
fn ws_admit(py: Python<'_>, net: &mut NetState, backend: crate::net::Backend<'_>, tid: u64) {
    use cadeloop_core::ws::{self, WsEvent};
    let mut enqueues: Vec<Vec<u8>> = Vec::new();
    let mut close_after = false;
    let mut wake = false;
    if let Some(net::TransportEntry { proto: net::ProtoKind::Http(conn), .. }) = net.transports.get_mut(&tid)
    {
        if let Some(wsc) = conn.ws.as_mut() {
            while wsc.inbox_bytes < WS_MAX_INBOX {
                let Some(ev) = wsc.held.pop_front() else { break };
                // A compressed message becomes the message it holds, or the
                // reason the connection fails: too big once inflated (the limit
                // is on what comes out), not DEFLATE, or text that is not UTF-8.
                let ev = match ev {
                    WsEvent::Deflated { text, payload } => {
                        let inflater = net.ws_inflater.get_or_insert_with(ws::Inflater::new);
                        match inflater.message(&payload, WS_MAX_MESSAGE) {
                            Ok(data) if !text => WsEvent::Binary(data),
                            Ok(data) => match String::from_utf8(data) {
                                Ok(s) => WsEvent::Text(s),
                                Err(_) => WsEvent::Fail(1007, "text message not utf-8"),
                            },
                            Err((code, reason)) => WsEvent::Fail(code, reason),
                        }
                    }
                    other => other,
                };
                let failed = matches!(ev, WsEvent::Fail(..));
                if failed {
                    // A failure the parser did not see (a message that would not
                    // inflate) leaves it parsing; nothing behind a failed message
                    // is to be delivered, from this read or a later one.
                    wsc.rx.end();
                    wsc.held.clear();
                }
                match ev {
                    WsEvent::Text(s) => {
                        let m = WsMsg::Text(s);
                        wsc.inbox_bytes += m.charge();
                        wsc.inbox.push_back(m);
                        wake = true;
                    }
                    WsEvent::Binary(b) => {
                        let m = WsMsg::Binary(b);
                        wsc.inbox_bytes += m.charge();
                        wsc.inbox.push_back(m);
                        wake = true;
                    }
                    WsEvent::Ping(p) => enqueues.push(ws::frame(ws::OP_PONG, &p)),
                    WsEvent::Pong => {}
                    WsEvent::Close(code, _reason) => {
                        if !wsc.closing {
                            wsc.closing = true;
                            // Echo the close (1005 = no code on the wire -> bare frame).
                            enqueues.push(if code == 1005 {
                                ws::frame(ws::OP_CLOSE, b"")
                            } else {
                                ws::close_frame(code, "")
                            });
                        }
                        wsc.close_code = Some(code);
                        wsc.inbox.push_back(WsMsg::Disconnect(code));
                        wake = true;
                        close_after = true;
                    }
                    WsEvent::Fail(code, reason) => {
                        if !wsc.closing {
                            wsc.closing = true;
                            enqueues.push(ws::close_frame(code, reason));
                        }
                        wsc.close_code = Some(code);
                        wsc.inbox.push_back(WsMsg::Disconnect(code));
                        wake = true;
                        close_after = true;
                    }
                    // Turned into the message it held, or a failure, above.
                    WsEvent::Deflated { .. } => {}
                }
                if failed {
                    break;
                }
            }
        }
    }
    for buf in enqueues {
        net::http_enqueue(py, net, backend, tid, buf);
    }
    if close_after {
        net::http_close_after_write(py, net, backend, tid);
    }
    if wake {
        // One wake per waiter: each WsWake delivers one inbox message,
        // and a waiter whose wake finds the inbox empty re-parks.
        if let Some(conn) = net.http_conn_mut(tid) {
            for fut in conn.take_recv_waiters() {
                net.events.push(crate::net::NetEvent::WsWake { tid, fut });
            }
        }
    }
    // R-087: WS_MAX_MESSAGE bounds ONE message; nothing bounded the queue
    // of them, nor the write queue the control frames we owe the peer pile
    // up in. Both are read-side pressure, and both are decided in one
    // place -- see ws_sync_read_pause.
    ws_sync_read_pause(py, net, backend, tid);
}

/// R-087: receive() took a message out of the inbox. Admit what was held
/// back for want of room, and re-post the recv the budget suppressed once
/// it has drained far enough. In-cell.
pub(crate) fn ws_resume_reading(py: Python<'_>, net: &mut NetState, backend: net::Backend<'_>, tid: u64) {
    ws_admit(py, net, backend, tid);
}

/// Decide, from EVERY reason at once, whether this WebSocket should be
/// reading -- and make it so.
///
/// There are two reasons to stop: the app is behind on `receive()` (the
/// inbox budget), and the peer is not reading what we owe it (the write
/// queue). The second had no read-side limit at all, so a peer that sent
/// masked pings and stopped reading got a pong queued per ping, for ever,
/// with nothing bounding the transport's write queue.
///
/// Both reasons share one `reading_paused` flag on the transport, so they
/// cannot each own a resume path: whichever released first would start
/// reading again while the other still wanted it stopped. One function
/// recomputes the answer instead. Hysteresis on both sides, so a
/// connection sitting near a threshold does not thrash.
pub(crate) fn ws_sync_read_pause(py: Python<'_>, net: &mut NetState, backend: net::Backend<'_>, tid: u64) {
    let Some(entry) = net.transports.get_mut(&tid) else { return };
    let net::ProtoKind::Http(conn) = &mut entry.proto else { return };
    let staged = conn.tls.as_ref().map(|t| t.staged.len()).unwrap_or(0);
    let queued = entry.queued_bytes + staged;
    let high = entry.high_water;
    let low = entry.low_water;
    let Some(wsc) = conn.ws.as_mut() else { return };
    // Frames held back for want of room are input not yet dealt with:
    // nothing more is read while any are. (They are only ever left behind
    // by a full inbox, so this adds no pause the budget would not ask
    // for; it keeps the two from being decided apart.)
    let want_pause = !wsc.held.is_empty()
        || if wsc.inbox_paused {
            // Already paused: hold until BOTH pressures have properly eased.
            wsc.inbox_bytes * 2 >= WS_MAX_INBOX || queued > low
        } else {
            wsc.inbox_bytes >= WS_MAX_INBOX || queued > high
        };
    if want_pause == wsc.inbox_paused {
        return;
    }
    wsc.inbox_paused = want_pause;
    if want_pause {
        entry.reading_paused = true;
    } else {
        net::resume_reading_after_backpressure(py, net, backend, tid);
    }
}

/// R-087: the app coroutine returned on a WS connection — close out the
/// session (1000 if still open; 403 if it never accepted).
fn ws_app_done(py: Python<'_>, core: &CoreLoop, tid: u64) -> PyResult<()> {
    use cadeloop_core::ws;
    core.with_net(|net, reactor| {
        let backend = reactor.backend_mut();
        let Some(conn) = net.http_conn_mut(tid) else { return };
        let Some(wsc) = conn.ws.as_mut() else { return };
        if !wsc.accepted {
            wsc.accepted = true;
            wsc.closing = true;
            conn.log_status = 403;
            let body = error_response_for(conn, ParseError { status: 403, reason: "forbidden" });
            net::http_enqueue(py, net, backend, tid, body);
        } else if !wsc.closing {
            wsc.closing = true;
            net::http_enqueue(py, net, backend, tid, ws::close_frame(1000, ""));
        }
        net::http_close_after_write(py, net, backend, tid);
    })?;
    finish_request(py, core, tid)
}

enum WsVerdict {
    NotWs,
    Ok(Vec<u8>),
    /// Refused, with the status to answer it with.
    Bad(u16),
}

/// RFC 6455 §4.2.1 server-side handshake validation.
fn ws_validate(req: &Request) -> WsVerdict {
    if req.http_minor == 0 {
        return WsVerdict::Bad(400);
    }
    let mut upgrade_ws = false;
    // None: absent (a malformed handshake); Some(false): a version this
    // server does not speak.
    let mut version = None;
    let mut key = None;
    for (name, value) in req.headers_iter() {
        match name {
            // RFC 7230 6.7: Upgrade is a comma-separated list of
            // protocols, and may be split across repeated fields. Testing
            // the whole value for equality rejected `Upgrade: h2c,
            // websocket` outright, and a later repeated field overwrote an
            // earlier matching one -- so any client or intermediary that
            // offered a second upgrade option got a 400.
            b"upgrade" => upgrade_ws |= has_token(value, b"websocket"),
            // Both fields are singletons on requests (RFC 6455 §11.3).
            // Ignore optional field whitespace before checking and hashing.
            b"sec-websocket-version" if version.is_none() => version = Some(value.trim_ascii() == b"13"),
            b"sec-websocket-key" if key.is_none() => key = Some(value.trim_ascii()),
            b"sec-websocket-version" | b"sec-websocket-key" => return WsVerdict::Bad(400),
            _ => {}
        }
    }
    match (upgrade_ws, version, key, req.method) {
        (true, Some(true), Some(k), "GET") if is_ws_key(k) => WsVerdict::Ok(k.to_vec()),
        // RFC 6455 4.2.2: a well-formed handshake for a version this server
        // does not understand is answered 426 Upgrade Required, naming the
        // version it does, so the client can retry with it -- a bare 400
        // gave it nothing to go on.
        (true, Some(false), Some(k), "GET") if is_ws_key(k) => WsVerdict::Bad(426),
        _ => WsVerdict::Bad(400),
    }
}

/// RFC 6455 §4.1: `Sec-WebSocket-Key` is a 16-byte nonce, base64-encoded —
/// so exactly 24 characters ending in "==". Accepting anything else lets a
/// non-WebSocket client (or a cache-poisoning probe) drive the handshake to
/// a 101 whose accept-key it can predict.
fn is_ws_key(k: &[u8]) -> bool {
    k.len() == 24
        && k[22..] == *b"=="
        && k[..22].iter().all(|&b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/')
}

/// Pipelined requests one connection runs per pump before yielding to
/// everyone else (R-085).
///
/// One 64 KiB read can carry ~2400 minimal pipelined requests, and the pump
/// used to run all of them back to back: every other connection's requests,
/// I/O and timers waited behind one client's burst -- ~6 ms per read here,
/// and a probe's p99 latency went from 0.9 ms to 7.7 ms under four
/// pipelining clients. Past the quantum the pump re-queues itself as an
/// event and the rest run on later passes, after what other connections
/// have queued meanwhile. uvicorn yields after every request; 16 keeps the
/// yield's own cost negligible next to the requests it separates.
const PUMP_QUANTUM: usize = 16;

/// Phase 2: start queued requests until the queue is empty, one suspends,
/// or `PUMP_QUANTUM` have run. ITERATIVE — a pipelined burst runs in a
/// loop, not N nested stacks (AppTask::step never pumps).
pub(crate) fn pump_requests(py: Python<'_>, slf: &Bound<'_, CoreLoop>, tid: u64) -> PyResult<()> {
    let mut scratch = crate::ctxsnap::Scratch::default();
    pump_requests_with_scratch(py, slf, tid, &mut scratch)
}

pub(crate) fn pump_requests_with_scratch(
    py: Python<'_>,
    slf: &Bound<'_, CoreLoop>,
    tid: u64,
    scratch: &mut crate::ctxsnap::Scratch,
) -> PyResult<()> {
    let core = slf.get();
    let mut ran = 0usize;
    loop {
        if ran == PUMP_QUANTUM {
            // Yield: the rest of the pipeline goes behind whatever is queued
            // now, as a pump of its own.
            return core.with_net(|net, _| {
                if net.http_conn_mut(tid).is_some_and(|c| !c.active && !c.pending.is_empty()) {
                    net.events.push(net::NetEvent::HttpPump { tid });
                }
            });
        }
        ran += 1;
        // Pop the next request AND read peer/local in a single StateCell entry.
        let next = core.with_net(|net, reactor| {
            let logging = net.access_sink.is_some() || net.access.is_some();
            let ws_compression = net.ws_compression;
            let now_ns = reactor.time_cached();
            let native_log = net.access.is_some();
            let entry = net.transports.get_mut(&tid)?;
            let socket = entry.socket;
            let peer = entry.peername.as_ref().map(|p| p.clone_ref(py));
            let local = entry.sockname.as_ref().map(|p| p.clone_ref(py));
            let net::ProtoKind::Http(conn) = &mut entry.proto else { return None };
            if conn.active {
                if let Some(p) = peer {
                    net.graveyard_py.push(p);
                }
                if let Some(l) = local {
                    net.graveyard_py.push(l);
                }
                return None;
            }
            match conn.pending.pop_front() {
                None => {
                    if let Some(p) = peer {
                        net.graveyard_py.push(p);
                    }
                    if let Some(l) = local {
                        net.graveyard_py.push(l);
                    }
                    None
                }
                Some(mut req) => {
                    conn.pending_bytes = conn.pending_bytes.saturating_sub(req.queued_size());
                    conn.active = true;
                    conn.req_epoch = conn.req_epoch.wrapping_add(1);
                    conn.keep_alive = req.keep_alive;
                    conn.resp = RespPhase::Idle;
                    conn.resp_head = Vec::new();
                    conn.resp_started_with_length = false;
                    conn.resp_app_connection = false;
                    conn.resp_declared_length = None;
                    conn.resp_body_sent = 0;
                    conn.raw_stream = false;
                    conn.active_head = req.method == "HEAD";
                    conn.resp_bodyless = false;
                    conn.resp_empty = false;
                    conn.resp_trailers = false;
                    conn.trailers_started = false;
                    conn.active_minor = req.http_minor;
                    if logging {
                        // R-140: retained only while a sink is installed.
                        conn.log_method = req.method;
                        conn.log_target = req.url.clone();
                        conn.log_status = 0;
                        conn.log_start_ns = now_ns;
                        // The native log's client text, once per connection, and
                        // now: a request whose connection is reset before it is
                        // logged must still say who it came from, and a reset
                        // socket no longer has a peer to ask.
                        if native_log && conn.log_client.is_empty() {
                            conn.log_client = peer_text(Some(socket));
                        }
                    }
                    // R-087: a valid WebSocket upgrade flips the connection
                    // into WS mode BEFORE dispatch (the scope/receive/send
                    // surfaces all branch on it). An upgrade we can't take
                    // (missing key, wrong version, non-websocket protocol) is
                    // answered 400 below.
                    let ws_verdict = if req.upgrade { ws_validate(&req) } else { WsVerdict::NotWs };
                    match &ws_verdict {
                        WsVerdict::Ok(key) => {
                            conn.keep_alive = false;
                            conn.ws = Some(Box::new(WsConn {
                                rx: cadeloop_core::ws::WsRx::new(WS_MAX_MESSAGE),
                                inbox: std::collections::VecDeque::new(),
                                inbox_bytes: 0,
                                held: std::collections::VecDeque::new(),
                                inbox_paused: false,
                                accepted: false,
                                closing: false,
                                app_closed: false,
                                connect_sent: false,
                                key: key.clone(),
                                offered: offered_subprotocols(&req),
                                close_code: None,
                                deflate_response: if ws_compression {
                                    cadeloop_core::ws::negotiate_deflate(
                                        req.headers_iter()
                                            .filter(|(n, _)| *n == b"sec-websocket-extensions")
                                            .map(|(_, v)| v),
                                    )
                                } else {
                                    None
                                },
                                deflate: false,
                                rx_reads: 0,
                                ping_seen: 0,
                                ping_anchor_ns: 0,
                                ping_sent_ns: 0,
                            }));
                        }
                        WsVerdict::Bad(_) => {}
                        WsVerdict::NotWs => {}
                    }
                    let bad_upgrade = match ws_verdict {
                        WsVerdict::Bad(status) => Some(status),
                        _ => None,
                    };
                    conn.req_body = Some(std::mem::take(&mut req.body));
                    Some((
                        req,
                        peer,
                        local,
                        conn.app.clone_ref(py),
                        conn.state.clone_ref(py),
                        conn.pyloop.clone_ref(py),
                        conn.eager,
                        conn.ws.is_some(),
                        conn.tls.is_some(),
                        bad_upgrade,
                        conn.req_epoch,
                    ))
                }
            }
        })?;
        let Some((req, peer, local, app, state, pyloop, eager, is_ws, is_tls, bad_upgrade, epoch)) = next
        else {
            return Ok(());
        };
        if let Some(status) = bad_upgrade {
            // R-087: malformed upgrade — answered in-cell, connection closed.
            // It is a request like any other for the access log, which
            // never heard of it: finish_request does not run for it.
            let log = core.with_net(|net, reactor| {
                let now_ns = reactor.time_cached();
                let backend = reactor.backend_mut();
                if let Some(c) = net.http_conn_mut(tid) {
                    c.active = false;
                    c.keep_alive = false;
                    c.log_status = status;
                }
                let log = take_access_record(py, net, tid, now_ns);
                let reason =
                    if status == 426 { "unsupported websocket version" } else { "bad websocket upgrade" };
                let mut body = error_response(ParseError { status, reason }, req.http_minor);
                if status == 426 {
                    // After the status line.
                    let at = body.windows(2).position(|w| w == b"\r\n").map_or(0, |i| i + 2);
                    body.splice(at..at, b"sec-websocket-version: 13\r\n".iter().copied());
                }
                net::http_enqueue(py, net, backend, tid, body);
                net::http_close_after_write(py, net, backend, tid);
                log
            })?;
            emit_access_record(py, core, log);
            return Ok(());
        }

        let http_minor = req.http_minor;
        let scope = build_scope(py, &req, peer.as_ref(), local.as_ref(), &state, is_ws, is_tls)?;
        let mut recycle_req = Some(req);

        // Fresh receive/send per request (R-083 note in `req_epoch`): each
        // captures `epoch`, so a callable the app retains past its request
        // is refused by the next request rather than acting on it. The two
        // small allocations are dwarfed by the scope dict and the
        // coroutine the app call creates.
        let recv_obj = Py::new(py, HttpReceive { core: slf.clone().unbind(), tid, epoch })?;
        let send_obj = Py::new(
            py,
            HttpSend {
                core: slf.clone().unbind(),
                tid,
                epoch,
                is_ws,
                http_minor,
                ws_deflate: std::sync::atomic::AtomicBool::new(false),
            },
        )?;

        // The application is called inside the context its request then
        // runs in, as uvicorn calls it inside the request's Task. Using the
        // loop's scratch context avoids a GC-tracked PyContext allocation on
        // every synchronous request, and entering it ONCE around app() + the
        // initial eager step eliminates a second PyContext_Enter/Exit pair.
        let ctx_ptr = unsafe { scratch.acquire_current(py)? };
        if unsafe { ffi::PyContext_Enter(ctx_ptr) } != 0 {
            let err = PyErr::fetch(py);
            unsafe { scratch.give_back(py, ctx_ptr) };
            return Err(err);
        }
        let coro =
            net::call_three_args(py, app.as_ptr(), scope.as_ptr(), recv_obj.as_ptr(), send_obj.as_ptr());
        let coro = match coro {
            Ok(c) => c,
            Err(e) => {
                if unsafe { ffi::PyContext_Exit(ctx_ptr) } != 0 {
                    let exit_err = PyErr::fetch(py);
                    unsafe { scratch.give_back(py, ctx_ptr) };
                    return Err(exit_err);
                }
                unsafe { scratch.give_back(py, ctx_ptr) };
                app_failure(py, core, tid, epoch, e)?;
                continue;
            }
        };

        if eager {
            // Move ownership of `ctx_ptr` into AppTask while `ctx_ptr` stays
            // entered; `step_in_entered_context` exits `ctx_ptr` and returns it
            // when the request finishes synchronously so `scratch` can reuse it.
            let ctx = unsafe { Bound::from_owned_ptr(py, ctx_ptr) }.unbind();
            let task = match AppTask::spawn(py, slf, tid, epoch, coro, pyloop, ctx) {
                Ok(t) => t,
                Err(e) => {
                    let _ = unsafe { ffi::PyContext_Exit(ctx_ptr) };
                    return Err(e);
                }
            };
            let (initial, returned_ctx) = match AppTask::step_in_entered_context(task.bind(py), py, ctx_ptr) {
                Ok(pair) => pair,
                Err(e) if is_process_exit(py, &e) => return Err(e),
                Err(e) => {
                    app_failure(py, core, tid, epoch, e)?;
                    continue;
                }
            };
            if let Some(c) = returned_ctx {
                unsafe { scratch.give_back(py, c.into_ptr()) };
            }
            match initial {
                StepOutcome::Suspended => {
                    let req_back = recycle_req.take();
                    let parked = core.with_net(|net, _| {
                        if let (Some(r), Some(c)) = (req_back, net.http_conn_mut(tid)) {
                            c.parser.recycle_request(r);
                        }
                        park_driver(py, net, tid, epoch, &task)
                    })?;
                    if parked == Parked::Released {
                        // Its response is complete; it runs on detached,
                        // and the next pipelined request goes now.
                        finish_request(py, core, tid)?;
                        continue;
                    }
                    return Ok(()); // resumes via future callbacks
                }
                StepOutcome::Finished => {
                    on_coro_finished_with_recycle(py, core, tid, epoch, recycle_req.take())?;
                }
                StepOutcome::Failed => {} // app_failure already ran in step
            }
        } else {
            // §16 escape hatch: full stdlib Task semantics
            // (asyncio.current_task() is a real Task; contextvars isolated).
            let task_res = pyloop.bind(py).call_method1(intern!(py, "create_task"), (coro,));
            if unsafe { ffi::PyContext_Exit(ctx_ptr) } != 0 {
                let exit_err = PyErr::fetch(py);
                unsafe { scratch.give_back(py, ctx_ptr) };
                return Err(exit_err);
            }
            unsafe { scratch.give_back(py, ctx_ptr) };
            let spawned = (|| -> PyResult<()> {
                let task = task_res?;
                let cb = Py::new(py, HttpTaskDone { core: slf.clone().unbind(), tid, epoch })?;
                task.call_method1(intern!(py, "add_done_callback"), (cb,))?;
                let stored = task.unbind();
                let req_back = recycle_req.take();
                // Handed back when the connection is gone, so the reference
                // drops out of the cell (ADR-5).
                let unstored = core.with_net(move |net, _| match net.http_conn_mut(tid) {
                    Some(c) => {
                        if let Some(r) = req_back {
                            c.parser.recycle_request(r);
                        }
                        c.task = Some(stored);
                        None
                    }
                    None => Some(stored),
                })?;
                drop(unstored);
                Ok(())
            })();
            if let Err(e) = spawned {
                app_failure(py, core, tid, epoch, e)?;
            }
            return Ok(());
        }
    }
}

/// Is request `epoch` still the one running on its connection? Not once it
/// has been released (`release_request`), and not once a later request
/// has started.
pub(crate) fn owns(conn: &HttpConn, epoch: u64) -> bool {
    conn.active && conn.req_epoch == epoch
}

#[derive(PartialEq)]
enum Parked {
    OnConnection,
    Released,
    Detached,
}

/// An eager request just suspended: keep its driver on the connection --
/// or, when its response is already complete, release the connection
/// instead and keep the driver as a detached request (`release_request`).
/// In-cell.
fn park_driver(py: Python<'_>, net: &mut NetState, tid: u64, epoch: u64, task: &Py<AppTask>) -> Parked {
    let owned = match net.http_conn_mut(tid) {
        Some(c) => owns(c, epoch),
        None => false,
    };
    if !owned {
        // Off its connection already -- released, or torn off it (RST,
        // EPIPE), possibly while this very step ran: it runs on detached.
        // Torn off mid-request, it is reclaimed after the dead-peer
        // deadline unless it finishes first.
        if !net.is_detached(task.as_ptr()) {
            // The connection's own deadline went with it.
            let reclaim =
                if net.http_conn_mut(tid).is_none() { net::DISCONNECTED_RECLAIM_FALLBACK_NS } else { 0 };
            net.detach(net::Detached::driver(task.clone_ref(py), reclaim));
        }
        return Parked::Detached;
    }
    let Some(c) = net.http_conn_mut(tid) else { return Parked::Detached };
    if c.resp == RespPhase::Done && c.ws.is_none() {
        if let Some(d) = c.driver.take() {
            net.graveyard_py.push(d.into_any());
        }
        net.detach(net::Detached::driver(task.clone_ref(py), 0));
        return Parked::Released;
    }
    if c.driver.as_ref().is_none_or(|d| !d.is(task)) {
        if let Some(d) = c.driver.replace(task.clone_ref(py)) {
            net.graveyard_py.push(d.into_any());
        }
    }
    Parked::OnConnection
}

/// The response of request `epoch` is complete but its coroutine runs on
/// (background work: Starlette's BackgroundTask runs inside the app call,
/// after the last body message): end its turn on the connection now, as
/// uvicorn does at response completion. The next request on the
/// connection then starts at once, and a close-delimited response is
/// closed at once, rather than both waiting for the background work. The
/// coroutine runs on as a detached request (`net::Detached`), which a
/// graceful shutdown waits for and cancels.
///
/// For the eager driver this happens where it suspends (`park_driver`).
/// A non-eager Task suspends out of sight, so its final send() queues an
/// `HttpRelease` event that lands here.
pub(crate) fn release_request(
    py: Python<'_>,
    slf: &Bound<'_, CoreLoop>,
    tid: u64,
    epoch: u64,
) -> PyResult<()> {
    let core = slf.get();
    let released = core.with_net(|net, _| {
        let Some(c) = net.http_conn_mut(tid) else { return false };
        if !owns(c, epoch) || c.resp != RespPhase::Done || c.ws.is_some() {
            return false;
        }
        let task = c.task.take();
        if let Some(t) = task {
            net.detach(net::Detached::task(t, 0)); // response complete: never reclaimed
        }
        true
    })?;
    if released {
        finish_request(py, core, tid)?;
        pump_requests(py, slf, tid)?;
    }
    Ok(())
}

/// The app coroutine of request `epoch` returned: verify the response
/// completed (R-086) and finish the request cycle -- unless the request was
/// released already, in which case its connection has moved on.
fn on_coro_finished(py: Python<'_>, core: &CoreLoop, tid: u64, epoch: u64) -> PyResult<()> {
    on_coro_finished_with_recycle(py, core, tid, epoch, None)
}

/// Fused `on_coro_finished` + `finish_request` + `Request` recycling in a
/// single `StateCell` entry on the common HTTP completion path.
fn on_coro_finished_with_recycle(
    py: Python<'_>,
    core: &CoreLoop,
    tid: u64,
    epoch: u64,
    recycle_req: Option<Request>,
) -> PyResult<()> {
    enum Outcome {
        Skip,
        Ws,
        Incomplete,
        Finished { waiters: VecDeque<Py<PyAny>>, ws_code: Option<u16>, log: Option<Logged>, dirty: bool },
    }
    let outcome = core.with_net(|net, reactor| {
        if let (Some(req), Some(c)) = (recycle_req, net.http_conn_mut(tid)) {
            c.parser.recycle_request(req);
        }
        match net.http_conn_mut(tid) {
            Some(c) if !owns(c, epoch) => return Outcome::Skip,
            Some(c) if c.ws.is_some() => return Outcome::Ws,
            Some(c) if c.resp != RespPhase::Done && !c.disconnected => return Outcome::Incomplete,
            _ => {}
        }
        let (waiters, ws_code, log, dirty) = finish_request_in_cell(py, net, reactor, tid);
        Outcome::Finished { waiters, ws_code, log, dirty }
    })?;
    match outcome {
        Outcome::Skip => Ok(()),
        Outcome::Ws => ws_app_done(py, core, tid),
        Outcome::Incomplete => app_failure(
            py,
            core,
            tid,
            epoch,
            PyRuntimeError::new_err("ASGI application returned without completing the response"),
        ),
        Outcome::Finished { waiters, ws_code, log, dirty } => {
            finish_request_post(py, core, waiters, ws_code, log, dirty)
        }
    }
}

/// App raised (R-086): 500 if the response never started, teardown if it
/// died mid-response. Client disconnects are not reported as app errors.
pub(crate) fn app_failure(py: Python<'_>, core: &CoreLoop, tid: u64, epoch: u64, err: PyErr) -> PyResult<()> {
    if is_process_exit(py, &err) {
        // SystemExit and KeyboardInterrupt ask the process to stop rather
        // than fail the request: they go on out of the loop, as from an
        // asyncio Task -- once the request is answered like any failed
        // one. Raised before that, they left its client with no answer
        // until the shutdown's deadline closed the connection under it.
        fail_request(py, core, tid, epoch)?;
        return Err(err);
    }
    // CancelledError is not an application error: it is how a request is
    // abandoned (the disconnect reclaim cancels a parked coroutine whose
    // client is gone -- H4 -- and anyio/Starlette cancel scopes raise it
    // too). asyncio itself never logs a cancellation; neither do we.
    let cancelled = err.is_instance(py, cancelled_error_type(py)?.bind(py));
    let disconnect = cancelled
        || err.is_instance_of::<PyConnectionResetError>(py)
        || err.is_instance_of::<PyBrokenPipeError>(py);
    if !disconnect {
        core.report_net_error(py, "Exception in ASGI application", err.into_value(py).into_any())?;
    }
    fail_request(py, core, tid, epoch)
}

/// Plaintext handed to `SSLObject.write` at a time by `tls_flush_conn`.
const TLS_WRITE_CHUNK: usize = 256 << 10;

/// `repr(obj)`, or its type's name when its `__repr__` raises: for an
/// error message, which must not fail in turn.
fn repr_or_type(obj: &Bound<'_, PyAny>) -> String {
    match obj.repr() {
        Ok(r) => r.to_string(),
        Err(_) => format!("<{} object>", obj.get_type().name().map(|n| n.to_string()).unwrap_or_default()),
    }
}

fn is_process_exit(py: Python<'_>, err: &PyErr) -> bool {
    err.is_instance_of::<PyKeyboardInterrupt>(py) || err.is_instance_of::<PySystemExit>(py)
}

/// What a request whose coroutine raised gets (R-086): 500 if its response
/// never started, a hard close if it died mid-response; a WebSocket, 1011.
fn fail_request(py: Python<'_>, core: &CoreLoop, tid: u64, epoch: u64) -> PyResult<()> {
    // A request already released (it failed in its background work) or
    // superseded: its connection has moved on to another request, which
    // this must neither answer for nor tear down.
    let owned = core.with_net(|net, _| net.http_conn_mut(tid).map(|c| owns(c, epoch)).unwrap_or(true))?;
    if !owned {
        return Ok(());
    }
    let is_ws = core.with_net(|net, _| net.http_conn_mut(tid).map(|c| c.ws.is_some()).unwrap_or(false))?;
    if is_ws {
        // R-087: app died mid-session -> 1011 (or reject if never accepted).
        use cadeloop_core::ws;
        core.with_net(|net, reactor| {
            let backend = reactor.backend_mut();
            let Some(conn) = net.http_conn_mut(tid) else { return };
            let Some(wsc) = conn.ws.as_mut() else { return };
            if !wsc.accepted {
                wsc.accepted = true;
                wsc.closing = true;
                conn.log_status = 500;
                let body =
                    error_response_for(conn, ParseError { status: 500, reason: "internal server error" });
                net::http_enqueue(py, net, backend, tid, body);
            } else if !wsc.closing {
                wsc.closing = true;
                net::http_enqueue(py, net, backend, tid, ws::close_frame(1011, ""));
            }
            net::http_close_after_write(py, net, backend, tid);
        })?;
        return finish_request(py, core, tid);
    }
    let phase = core.with_net(|net, _| net.http_conn_mut(tid).map(|c| c.resp))?;
    match phase {
        None => Ok(()), // connection already gone
        Some(RespPhase::Done) => {
            // Post-response failure (background task): the response is
            // intact — just finish the cycle.
            finish_request(py, core, tid)
        }
        Some(RespPhase::Idle) => {
            let log = core.with_net(|net, reactor| {
                let now_ns = reactor.time_cached();
                let backend = reactor.backend_mut();
                let mut minor = 1;
                if let Some(c) = net.http_conn_mut(tid) {
                    c.resp = RespPhase::Done;
                    c.keep_alive = false;
                    c.log_status = 500;
                    minor = c.active_minor;
                }
                let log = take_access_record(py, net, tid, now_ns);
                let body = error_response(ParseError { status: 500, reason: "internal server error" }, minor);
                net::http_enqueue(py, net, backend, tid, body);
                release_after_response(net, tid);
                net::http_close_after_write(py, net, backend, tid);
                log
            })?;
            emit_access_record(py, core, log);
            core.drain_graveyards(py)
        }
        Some(_) => {
            // Mid-response: the framing cannot be repaired — hard close.
            core.with_net(|net, reactor| net::teardown_with(py, net, reactor.backend_mut(), tid, None))?;
            core.drain_graveyards(py)
        }
    }
}

/// Reset per-request state; close (`connection: close` / disconnect) or
/// continue keep-alive. The caller pumps pipelined requests (R-085).
/// R-140: pull the completed request's access record + sink out of the
/// state cell (None while logging is disabled). Must be called BEFORE
/// the record fields are reset for the next request.
type AccessRecord = (Py<PyAny>, Option<Py<PyAny>>, &'static str, Vec<u8>, u16, f64);

/// What a finished request leaves to do outside the cell: the logging
/// path's sink to call with its record, and -- when this request opened
/// a batch for the native log's tap -- the method that delivers it, to
/// schedule. `held`: the peer reference the record was taken with, when no
/// sink took it, dropped out there too (no decref inside the cell).
pub(crate) struct Logged {
    python: Option<AccessRecord>,
    tap_flush: Option<Py<PyAny>>,
    held: Option<Py<PyAny>>,
}

fn take_access_record(
    py: Python<'_>,
    net: &mut crate::net::NetState,
    tid: u64,
    now_ns: u64,
) -> Option<Logged> {
    let parts = take_access_parts(py, net, tid)?;
    let (logged, client) = record_access_parts(py, net, parts, now_ns);
    // Kept for the connection's next request.
    if let Some(conn) = net.http_conn_mut(tid) {
        conn.log_client = client;
    }
    Some(logged)
}

/// A request's access record taken off its connection, not yet written:
/// everything the record needs that only the connection knows. The
/// connection may be gone by the time it is written (`record_access_parts`).
pub(crate) struct AccessParts {
    client: Box<str>,
    peer: Option<Py<PyAny>>,
    method: &'static str,
    target: Vec<u8>,
    status: u16,
    start_ns: u64,
}

/// The first half of `take_access_record`: take the in-progress request's
/// record off its connection (once -- `log_method` is cleared, so no
/// second record can be made for it). None while logging is off, or when
/// no request is in progress.
pub(crate) fn take_access_parts(
    py: Python<'_>,
    net: &mut crate::net::NetState,
    tid: u64,
) -> Option<AccessParts> {
    if net.access_sink.is_none() && net.access.is_none() {
        return None;
    }
    let native = net.access.is_some();
    let entry = net.transports.get_mut(&tid)?;
    let socket = entry.socket;
    let crate::net::ProtoKind::Http(conn) = &mut entry.proto else { return None };
    if conn.log_method.is_empty() {
        return None;
    }
    let peer = entry.peername.as_ref().map(|p| p.clone_ref(py));
    let crate::net::ProtoKind::Http(conn) = &mut entry.proto else { return None };
    let method = std::mem::take(&mut conn.log_method);
    let target = std::mem::take(&mut conn.log_target);
    let status = conn.log_status;
    let start_ns = conn.log_start_ns;
    let mut client: Box<str> = "".into();
    if native {
        // The native log's client text, worked out once per connection.
        if conn.log_client.is_empty() {
            conn.log_client = peer_text(Some(socket));
        }
        client = std::mem::take(&mut conn.log_client);
    }
    Some(AccessParts { client, peer, method, target, status, start_ns })
}

/// The peer of `socket` as the native access log prints it.
fn peer_text(socket: Option<cadeloop_core::backend::RawSocket>) -> Box<str> {
    let addr = socket.and_then(|s| match cadeloop_core::netsys::peername_any(s) {
        Ok(cadeloop_core::netsys::Addr::Inet(a)) => Some(a),
        _ => None,
    });
    crate::accesslog::client_text(addr)
}

/// The second half: write the record (the native log, in the cell) and
/// return what is left to do outside it (`emit_access_record`), and the
/// client text, for the connection to keep if it is still there.
pub(crate) fn record_access_parts(
    py: Python<'_>,
    net: &mut crate::net::NetState,
    parts: AccessParts,
    now_ns: u64,
) -> (Logged, Box<str>) {
    let AccessParts { client, peer, method, target, status, start_ns } = parts;
    let dur_ms = now_ns.saturating_sub(start_ns) as f64 / 1e6;
    let mut tap_flush = None;
    if let Some(access) = net.access.as_mut() {
        // The native log: formatted here, no Python object made or freed.
        tap_flush = access.record(py, &client, peer.as_ref(), method, &target, status, dur_ms);
    }
    let (python, held) = match net.access_sink.as_ref() {
        Some(sink) => (Some((sink.clone_ref(py), peer, method, target, status, dur_ms)), None),
        None => (None, peer),
    };
    (Logged { python, tap_flush, held }, client)
}

/// Emit outside the state cell: the sink is arbitrary Python (R-140).
pub(crate) fn emit_access_record(py: Python<'_>, core: &CoreLoop, logged: Option<Logged>) {
    let Some(Logged { python, tap_flush, held }) = logged else { return };
    drop(held);
    if let Some((sink, peer, method, target, status, dur_ms)) = python {
        let target = pyo3::types::PyBytes::new(py, &target);
        if let Err(e) = sink.call1(py, (peer, method, target, status, dur_ms)) {
            e.write_unraisable(py, None);
        }
    }
    if let Some(flush) = tap_flush {
        // Runs at the next tick, after every request this one finishes:
        // the tap is called once for all of them.
        if let Err(e) = core.hand_over(py, flush.bind(py), crate::handles::CallArgs::Zero) {
            // Not scheduled after all: left latched, no later record would
            // schedule it again and the tap would never be called.
            let _ = core.with_net(|net, _| {
                if let Some(access) = net.access.as_mut() {
                    access.unschedule_tap();
                }
            });
            e.write_unraisable(py, None);
        }
    }
}

fn finish_request_in_cell(
    py: Python<'_>,
    net: &mut NetState,
    reactor: &mut cadeloop_core::reactor::Reactor<crate::handles::HandleRef>,
    tid: u64,
) -> (VecDeque<Py<PyAny>>, Option<u16>, Option<Logged>, bool) {
    let now_ns = reactor.time_cached();
    let backend = reactor.backend_mut();
    let log = take_access_record(py, net, tid, now_ns);
    let (waiters, ws_code, driver, close, parked_error) = {
        let Some(conn) = net.http_conn_mut(tid) else {
            return (VecDeque::new(), None, None, net.has_graveyards() || net.has_special_graveyards());
        };
        conn.active = false;
        conn.req_body = None;
        conn.activity = conn.activity.wrapping_add(1);
        // A parse error parked by conn_parse_failed goes out only
        // once everything ahead of it in the pipeline is answered.
        let parked_error = if conn.pending.is_empty() { conn.deferred_error.take() } else { None };
        // A peer that half-closed after pipelining is still owed an
        // answer to every request it finished sending: the EOF says
        // it will send no more, not that it stopped reading. The
        // connection closes after the last of them. (Closing as soon
        // as the EOF had been seen answered whichever happened to be
        // dispatched before it was read -- 33 of 40, at the pump's
        // quantum.) A reset, rather than a FIN, still ends it at once:
        // the write path sees it.
        let close = !conn.keep_alive || (conn.disconnected && conn.pending.is_empty());
        if close {
            // Requests pipelined behind it are never dispatched. The
            // pump ran them anyway -- the application and its side
            // effects included -- for responses the closing
            // connection then discarded (RFC 7230 6.6: no further
            // requests are processed after a "close").
            conn.pending.clear();
            conn.pending_bytes = 0;
        }
        (
            conn.take_recv_waiters(),
            // A WebSocket's waiters are owed websocket.disconnect, with
            // the code a receive() after the teardown reports.
            conn.ws.as_ref().map(|w| w.close_code.unwrap_or(1006)),
            conn.driver.take(),
            close,
            parked_error,
        )
    };
    if let Some(d) = driver {
        net.graveyard_py.push(d.into_any());
    }
    if close {
        // The response that just finished was close-marked: the
        // connection ends here, and a parked 400 (if any) has
        // nowhere valid to go after a close-delimited exchange.
        net::http_close_after_write(py, net, backend, tid);
    } else if let Some(resp) = parked_error {
        net::http_enqueue(py, net, backend, tid, resp);
        net::http_close_after_write(py, net, backend, tid);
    } else {
        // Every response ahead of a deferred 100 Continue is complete
        // once nothing else is queued: it goes out now, behind them.
        let (owed, pipeline_paused) = net
            .http_conn_mut(tid)
            .map(|c| {
                let now = c.continue_deferred && c.pending.is_empty() && c.parser.expecting_body();
                if c.pending.is_empty() {
                    c.continue_deferred = false;
                }
                (now, c.pipeline_paused)
            })
            .unwrap_or((false, false));
        if owed {
            net::http_enqueue(py, net, backend, tid, CONTINUE_RESPONSE.to_vec());
        }
        // R-085: a request just left the pipeline queue, so the budget
        // that suppressed reading may have freed up.
        if pipeline_paused {
            net::http_resume_reading(py, net, backend, tid);
        }
    }
    let dirty = net.has_graveyards() || net.has_special_graveyards();
    (waiters, ws_code, log, dirty)
}

fn finish_request_post(
    py: Python<'_>,
    core: &CoreLoop,
    waiters: VecDeque<Py<PyAny>>,
    ws_code: Option<u16>,
    log: Option<Logged>,
    dirty: bool,
) -> PyResult<()> {
    if log.is_some() {
        emit_access_record(py, core, log);
    }
    if dirty {
        core.drain_graveyards(py)?;
    }
    for fut in waiters {
        let fut = fut.bind(py);
        let done: bool = fut.call_method0(intern!(py, "done")).and_then(|v| v.extract()).unwrap_or(true);
        if !done {
            let msg = match ws_code {
                Some(code) => ws_message_dict(py, WsMsg::Disconnect(code))?,
                None => disconnect_message(py)?,
            };
            let _ = fut.call_method1(intern!(py, "set_result"), (msg,));
        }
    }
    Ok(())
}

pub(crate) fn finish_request(py: Python<'_>, core: &CoreLoop, tid: u64) -> PyResult<()> {
    let (waiters, ws_code, log, dirty) =
        core.with_net(|net, reactor| finish_request_in_cell(py, net, reactor, tid))?;
    finish_request_post(py, core, waiters, ws_code, log, dirty)
}

/// Drop the stored driver reference (failure paths where finish_request
/// did not run).
fn drop_driver(py: Python<'_>, core: &CoreLoop, tid: u64, driver: *mut ffi::PyObject) -> PyResult<()> {
    let dropped = core.with_net(|net, _| {
        net.forget_ws_orphan(tid);
        // On its connection, or detached: never another request's driver.
        let on_conn =
            net.http_conn_mut(tid).filter(|c| c.driver.as_ref().is_some_and(|d| d.as_ptr() == driver));
        let d = match on_conn {
            Some(c) => c.driver.take().map(Py::into_any),
            None => net.forget_detached(driver),
        };
        if let Some(d) = d {
            net.graveyard_py.push(d);
            true
        } else {
            false
        }
    })?;
    if dropped {
        core.drain_graveyards(py)?;
    }
    Ok(())
}

// --------------------------------------------------------------------- //
// AppTask: the eager continuation driver                                //
// --------------------------------------------------------------------- //

#[derive(Debug)]
pub(crate) enum StepOutcome {
    Suspended,
    Finished,
    /// The coroutine raised; `app_failure` already handled it.
    Failed,
}

/// `asyncio.tasks._enter_task` / `_leave_task` (C-accelerated when
/// available): registers the AppTask as `asyncio.current_task()` while it
/// steps, which anyio/Starlette task groups rely on (they weakref and
/// interrogate the host task).
static ENTER_TASK: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static LEAVE_TASK: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static CANCELLED_ERROR: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

/// The `asyncio.CancelledError` class (cached).
fn cancelled_error_type(py: Python<'_>) -> PyResult<&Py<PyAny>> {
    CANCELLED_ERROR.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        Ok(py.import("asyncio")?.getattr("CancelledError")?.unbind())
    })
}

fn cancelled_error(py: Python<'_>) -> PyErr {
    cancelled_error_with(py, None)
}

/// `CancelledError(msg)`, or a bare one (Future._make_cancelled_error).
fn cancelled_error_with(py: Python<'_>, msg: Option<Py<PyAny>>) -> PyErr {
    let made = cancelled_error_type(py).and_then(|cls| match msg {
        Some(m) => cls.bind(py).call1((m,)),
        None => cls.bind(py).call0(),
    });
    match made {
        Ok(exc) => PyErr::from_value(exc),
        Err(e) => e,
    }
}

fn task_hook<'py>(
    py: Python<'py>,
    cell: &'static PyOnceLock<Py<PyAny>>,
    name: &str,
) -> PyResult<&'py Py<PyAny>> {
    cell.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
        let m = py.import("_asyncio").or_else(|_| py.import("asyncio.tasks"))?;
        Ok(m.getattr(name)?.unbind())
    })
}

/// Lightweight Task stand-in driving eagerly-stepped app coroutines
/// (R-056). While stepping it registers as `asyncio.current_task()` and
/// exposes the Task surface anyio-based frameworks touch (weakref,
/// cancel(msg)/cancelling/uncancel, get_loop/get_name); it is still not a
/// full `asyncio.Task` — switch `eager_tasks` off (§16) for libraries that
/// need complete Task semantics (e.g. task introspection).
///
/// Tracked by the cycle collector. A request's context routinely leads back
/// to its task (a contextvar holding request state that keeps
/// `asyncio.current_task()`, a coroutine frame with the task in a local),
/// and asyncio.Task reports all of that; untracked, every such cycle was
/// unreachable garbage the collector could not see, and each request leaked
/// its task, coroutine, context and whatever they held. While the request
/// runs, its connection (or the detached list) holds the task through a
/// reference the collector is never shown, so a live task is never judged
/// garbage; only a task nothing outside its own cycle refers to is cleared.
/// The Python references are therefore Options: `__clear__` takes them all,
/// and every method treats a cleared task as finished rather than panic.
#[pyclass(weakref, module = "cadeloop._core")]
pub struct AppTask {
    core: Option<Py<CoreLoop>>,
    tid: u64,
    /// The connection's `req_epoch` for the request this drives: once the
    /// request has been released or superseded, its completion must leave
    /// the connection alone (`owns`).
    epoch: u64,
    coro: Option<Py<PyAny>>,
    pyloop: Option<Py<PyAny>>,
    finished: bool,
    cancelled: bool,
    must_cancel: bool,
    /// The message of the cancel() that latched `must_cancel`
    /// (Task._cancel_message). anyio tells its own cancellations from
    /// anyone else's by it: delivered as a bare CancelledError, a
    /// cancel scope hit at a checkpoint did not recognize its own
    /// cancel and let it escape the `with` block.
    cancel_msg: Option<Py<PyAny>>,
    /// Task._num_cancels_requested: what cancelling() reports and
    /// uncancel() takes back. asyncio.timeout and anyio decide by it
    /// whether a CancelledError is theirs to absorb; pinned at 0, an
    /// inner scope absorbed an outer scope's cancellation as well.
    cancels_requested: u32,
    /// The future this task is suspended on (cancel() forwards to it,
    /// mirroring Task.cancel()).
    waiting_on: Option<Py<PyAny>>,
    /// A copy of the loop's context taken before the application was
    /// called -- the call itself runs in it (`pump_requests`), as it does
    /// inside a uvicorn request Task -- and entered/exited around every
    /// coroutine step in step_inner — without this, contextvars set
    /// during one request are visible to unrelated concurrent or later
    /// requests on the same worker (handles.rs::run_handle already
    /// applies this discipline to plain callbacks; AppTask's raw
    /// PyIter_Send stepping never did).
    context: Option<Py<PyAny>>,
    /// Future/Task done-callback protocol. anyio's asyncio backend
    /// resolves the "root task" for a thread-offload
    /// (anyio.to_thread.run_sync, which FastAPI's plain `def` routes and
    /// sync Depends() go through) to whatever `asyncio.current_task()`
    /// returns — the AppTask itself under the eager engine — then reads
    /// `root_task._loop` and calls `root_task.add_done_callback(...)`.
    /// Without these AppTask previously raised AttributeError on every
    /// sync route/dependency.
    callbacks: Vec<(Py<PyAny>, Py<PyAny>)>,
}

#[pymethods]
impl AppTask {
    /// Future done-callback: resume the coroutine (Task.__wakeup mirror).
    fn _wake(slf: Bound<'_, Self>, py: Python<'_>, fut: Bound<'_, PyAny>) -> PyResult<()> {
        let throw = fut.call_method0(intern!(py, "result")).err();
        let out = AppTask::step(&slf, py, throw)?;
        AppTask::after_step(&slf, py, out)
    }

    /// Bare-yield resume path (sleep(0)-style cooperative yields).
    fn _resume_bare(slf: Bound<'_, Self>, py: Python<'_>) -> PyResult<()> {
        let out = AppTask::step(&slf, py, None)?;
        AppTask::after_step(&slf, py, out)
    }

    // ---- minimal asyncio.Task surface (anyio compatibility) -----------

    #[pyo3(signature = (msg=None))]
    fn cancel(slf: Bound<'_, Self>, py: Python<'_>, msg: Option<Bound<'_, PyAny>>) -> PyResult<bool> {
        let waiting = {
            let mut this = slf.borrow_mut();
            if this.finished {
                return Ok(false);
            }
            this.cancels_requested += 1;
            this.waiting_on.as_ref().map(|f| f.clone_ref(py))
        };
        if let Some(fut) = waiting {
            // Task.cancel semantics: cancel the awaited future; the
            // CancelledError arrives through _wake.
            let forwarded: bool = match &msg {
                Some(m) => fut.call_method1(py, intern!(py, "cancel"), (m,))?,
                None => fut.call_method0(py, intern!(py, "cancel"))?,
            }
            .extract(py)
            .unwrap_or(false);
            if forwarded {
                return Ok(true);
            }
            // The awaited future completed first, so cancelling it was a
            // no-op and no CancelledError will arrive through _wake —
            // the queued wake would otherwise resume the coroutine with
            // the successful result and silently swallow the cancel.
        }
        // Nothing awaited (a bare yield, or a cancel() from inside the
        // step), or the future above completed first: asyncio.Task
        // latches the request, message and all, for the next step to
        // deliver -- mirror that so request timeouts and anyio cancel
        // scopes still fire, and still know their own cancellation.
        // The message it replaces is dropped after the borrow: a decref
        // can run a finalizer that comes back into this task.
        let mut this = slf.borrow_mut();
        this.must_cancel = true;
        let replaced = std::mem::replace(&mut this.cancel_msg, msg.map(Bound::unbind));
        drop(this);
        drop(replaced);
        Ok(true)
    }

    fn done(&self) -> bool {
        self.finished
    }

    fn cancelled(&self) -> bool {
        self.cancelled
    }

    fn cancelling(&self) -> u32 {
        self.cancels_requested
    }

    fn uncancel(slf: &Bound<'_, Self>) -> u32 {
        let mut this = slf.borrow_mut();
        // Task.uncancel changes nothing when no cancellation is counted.
        if this.cancels_requested == 0 {
            return 0;
        }
        this.cancels_requested -= 1;
        let remaining = this.cancels_requested;
        // 3.13 Task.uncancel rescinds a not-yet-delivered cancellation
        // when the count reaches zero; 3.11 and 3.12 leave it latched. The message is dropped after the borrow:
        // a decref is never made while this object is mutably borrowed.
        #[cfg(Py_3_13)]
        let rescinded = if remaining == 0 {
            this.must_cancel = false;
            this.cancel_msg.take()
        } else {
            None
        };
        drop(this);
        #[cfg(Py_3_13)]
        drop(rescinded);
        remaining
    }

    /// asyncio.Task private surface read directly (not called) by anyio's
    /// `CancelScope._deliver_cancellation` and
    /// `TaskInfo.has_pending_cancellation` — without these, any Starlette/
    /// FastAPI cancel scope raises AttributeError mid-cancellation.
    #[getter(_must_cancel)]
    fn must_cancel_attr(&self) -> bool {
        self.must_cancel
    }

    #[getter(_fut_waiter)]
    fn fut_waiter_attr(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.waiting_on.as_ref().map(|f| f.clone_ref(py))
    }

    fn get_loop(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.pyloop.as_ref().map(|l| l.clone_ref(py))
    }

    /// Read directly (not called) by anyio's `WorkerThread.__init__`
    /// (`root_task._loop`) when resolving the loop to hand a
    /// thread-offloaded call back to.
    #[getter(_loop)]
    fn loop_attr(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.pyloop.as_ref().map(|l| l.clone_ref(py))
    }

    fn get_coro(&self, py: Python<'_>) -> Option<Py<PyAny>> {
        self.coro.as_ref().map(|c| c.clone_ref(py))
    }

    fn get_name(&self) -> &'static str {
        "cadeloop.AppTask"
    }

    /// Future/Task protocol (mirrors asyncio.Future.add_done_callback):
    /// pending -> queued for firing when the task finishes; already-done
    /// -> scheduled via call_soon immediately, same as real asyncio.
    #[pyo3(signature = (fn_, *, context=None))]
    fn add_done_callback(
        slf: Bound<'_, Self>,
        py: Python<'_>,
        fn_: Py<PyAny>,
        context: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let ctx = match context {
            Some(c) => c,
            None => crate::coreloop::copy_context(py)?,
        };
        let finished = slf.borrow().finished;
        if finished {
            AppTask::schedule_callback(&slf, py, fn_, ctx)?;
        } else {
            slf.borrow_mut().callbacks.push((fn_, ctx));
        }
        Ok(())
    }

    /// Mirrors asyncio.Future.remove_done_callback: drops every
    /// registered entry equal (by `==`, e.g. anyio compares bound
    /// methods) to `fn_`, returns the count removed.
    ///
    /// The comparisons run with no borrow held (`==` is the callback's own
    /// code), and the removed entries are dropped after the borrow.
    fn remove_done_callback(slf: &Bound<'_, Self>, py: Python<'_>, fn_: Py<PyAny>) -> PyResult<usize> {
        let target = fn_.bind(py);
        let registered: Vec<Py<PyAny>> =
            slf.borrow().callbacks.iter().map(|(cb, _)| cb.clone_ref(py)).collect();
        let mut matching = Vec::new();
        for cb in &registered {
            if cb.bind(py).eq(target)? {
                matching.push(cb.as_ptr());
            }
        }
        let removed: Vec<(Py<PyAny>, Py<PyAny>)> = {
            let mut this = slf.borrow_mut();
            let (removed, kept) = std::mem::take(&mut this.callbacks)
                .into_iter()
                .partition(|(cb, _)| matching.contains(&cb.as_ptr()));
            this.callbacks = kept;
            removed
        };
        let count = removed.len();
        drop(removed);
        drop(registered);
        Ok(count)
    }

    fn __repr__(&self) -> String {
        format!("<cadeloop.AppTask tid={} done={}>", self.tid, self.finished)
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.core)?;
        visit.call(&self.coro)?;
        visit.call(&self.pyloop)?;
        visit.call(&self.context)?;
        visit.call(&self.cancel_msg)?;
        visit.call(&self.waiting_on)?;
        for (cb, ctx) in &self.callbacks {
            visit.call(cb)?;
            visit.call(ctx)?;
        }
        Ok(())
    }

    /// The collector found this task garbage: give up every reference.
    /// They are taken out under the borrow and dropped after it, since a
    /// decref can run a finalizer that comes back into this task. A task
    /// borrowed right now is in use, not garbage, and is left alone.
    fn __clear__(slf: &Bound<'_, Self>) {
        let Ok(mut this) = slf.try_borrow_mut() else { return };
        let taken = (
            this.core.take(),
            this.coro.take(),
            this.pyloop.take(),
            this.context.take(),
            this.cancel_msg.take(),
            this.waiting_on.take(),
            std::mem::take(&mut this.callbacks),
        );
        // Whatever reaches it from now on finds a finished task.
        this.finished = true;
        drop(this);
        drop(taken);
    }
}

/// What a task cleared by the collector answers when something still
/// steps it (only possible from the same collection's other finalizers).
fn cleared_task() -> PyErr {
    PyRuntimeError::new_err("AppTask was cleared by the garbage collector")
}

/// `_asyncio.Future` and `_asyncio.Task`, the C types (see `future_loop`).
static C_FUTURE_TYPES: PyOnceLock<(Py<PyAny>, Py<PyAny>)> = PyOnceLock::new();

/// The loop a future is attached to, mirroring `asyncio.futures._get_loop`:
/// `get_loop()` when it exists, else the `_loop` attribute. `None` when
/// neither is available -- an awaitable too exotic to judge, left alone.
fn future_loop<'py>(py: Python<'py>, fut: &Bound<'py, PyAny>) -> Option<Bound<'py, PyAny>> {
    // asyncio's C Future and Task -- exactly those types, so no override
    // of get_loop() is skipped -- answer by their `_loop`, which is what
    // their get_loop() returns: a slot read, where get_loop() was a
    // bound-method allocation and a call on every suspension.
    let c_types = C_FUTURE_TYPES.get_or_try_init(py, || -> PyResult<_> {
        let m = py.import("_asyncio")?;
        Ok((m.getattr("Future")?.unbind(), m.getattr("Task")?.unbind()))
    });
    if let Ok((future, task)) = c_types {
        let ty = fut.get_type();
        if ty.is(future.bind(py)) || ty.is(task.bind(py)) {
            return fut.getattr(intern!(py, "_loop")).ok();
        }
    }
    if let Ok(get_loop) = fut.getattr(intern!(py, "get_loop")) {
        return get_loop.call0().ok();
    }
    fut.getattr(intern!(py, "_loop")).ok()
}

impl AppTask {
    pub(crate) fn is_finished(&self) -> bool {
        self.finished
    }

    pub(crate) fn spawn(
        py: Python<'_>,
        slf: &Bound<'_, CoreLoop>,
        tid: u64,
        epoch: u64,
        coro: Py<PyAny>,
        pyloop: Py<PyAny>,
        context: Py<PyAny>,
    ) -> PyResult<Py<AppTask>> {
        Py::new(
            py,
            AppTask {
                core: Some(slf.clone().unbind()),
                tid,
                epoch,
                coro: Some(coro),
                pyloop: Some(pyloop),
                finished: false,
                cancelled: false,
                must_cancel: false,
                cancel_msg: None,
                cancels_requested: 0,
                waiting_on: None,
                context: Some(context),
                callbacks: Vec::new(),
            },
        )
    }

    /// call_soon(callback, self, context=ctx) — the exact scheduling this
    /// codebase already uses for the bare-yield resume path (below), just
    /// with the task itself as the sole positional argument.
    fn schedule_callback(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        callback: Py<PyAny>,
        ctx: Py<PyAny>,
    ) -> PyResult<()> {
        let core_py = slf.borrow().core.as_ref().map(|c| c.clone_ref(py)).ok_or_else(cleared_task)?;
        let core_bound = core_py.bind(py);
        let core = core_bound.get();
        let self_arg = crate::handles::CallArgs::One(slf.clone().into_any().unbind());
        let handle =
            core.make_handle(py, callback.bind(py), self_arg, Some(ctx.bind(py)), "add_done_callback")?;
        let token = crate::handles::HandleRef(Py::new(py, handle)?);
        core.with_net(move |_, reactor| reactor.push_ready(token))?;
        Ok(())
    }

    /// Future.__schedule_callbacks mirror: fires once, when the task
    /// transitions to done (Finished/Failed). Failures here are reported
    /// unraisable rather than propagated — a broken done-callback must
    /// not corrupt the request whose completion triggered it, matching
    /// the _leave_task error handling right above in step().
    fn fire_done_callbacks(slf: &Bound<'_, Self>, py: Python<'_>) -> PyResult<()> {
        let callbacks = std::mem::take(&mut slf.borrow_mut().callbacks);
        for (cb, ctx) in callbacks {
            if let Err(e) = AppTask::schedule_callback(slf, py, cb, ctx) {
                e.write_unraisable(py, None);
            }
        }
        Ok(())
    }

    /// Step the coroutine until it suspends or finishes. Runs OUTSIDE the
    /// state cell. Never pumps — completion handling is the caller's job
    /// (keeps pipelined bursts iterative).
    pub(crate) fn step(slf: &Bound<'_, Self>, py: Python<'_>, throw: Option<PyErr>) -> PyResult<StepOutcome> {
        let (pyloop, waited) = {
            let mut this = slf.borrow_mut();
            (this.pyloop.as_ref().map(|l| l.clone_ref(py)), this.waiting_on.take())
        };
        drop(waited);
        let pyloop = pyloop.ok_or_else(cleared_task)?;
        // Register as asyncio.current_task() for the duration of the step
        // (anyio/Starlette task groups weakref the current task).
        let enter_fn = task_hook(py, &ENTER_TASK, "_enter_task")?;
        net::call_two_args(py, enter_fn.as_ptr(), pyloop.as_ptr(), slf.as_ptr())?;
        let out = Self::step_inner(slf, py, throw);
        if let Err(e) = task_hook(py, &LEAVE_TASK, "_leave_task")
            .and_then(|f| net::call_two_args(py, f.as_ptr(), pyloop.as_ptr(), slf.as_ptr()))
        {
            e.write_unraisable(py, None);
        }
        let finished = match &out {
            Ok(o) => matches!(o, StepOutcome::Finished | StepOutcome::Failed),
            // A process-exit exception the coroutine raised (step_body).
            Err(_) => slf.borrow().finished,
        };
        if finished {
            // A context variable may hold the task itself. Break that cycle
            // even if the task was frozen while suspended. Done callbacks
            // have their own contexts; a finalizer must run outside the borrow.
            let context = {
                let mut this = slf.borrow_mut();
                this.finished = true;
                this.context.take()
            };
            AppTask::fire_done_callbacks(slf, py)?;
            drop(context);
        }
        out
    }

    /// Initial eager step when the caller (`pump_requests_with_scratch`) has
    /// already entered `ctx_ptr` (which is also owned by `self.context`) around
    /// `app(scope, recv, send)`. Always exits `ctx_ptr` before returning or
    /// firing done callbacks; on terminal completion returns the taken
    /// `context` so the caller can hand it back to `ctxsnap::Scratch`.
    pub(crate) fn step_in_entered_context(
        slf: &Bound<'_, Self>,
        py: Python<'_>,
        ctx_ptr: *mut ffi::PyObject,
    ) -> PyResult<(StepOutcome, Option<Py<PyAny>>)> {
        let pyloop = match slf.borrow().pyloop.as_ref().map(|l| l.clone_ref(py)) {
            Some(l) => l,
            None => {
                let _ = unsafe { ffi::PyContext_Exit(ctx_ptr) };
                return Err(cleared_task());
            }
        };
        let enter_res = task_hook(py, &ENTER_TASK, "_enter_task")
            .and_then(|f| net::call_two_args(py, f.as_ptr(), pyloop.as_ptr(), slf.as_ptr()));
        if let Err(e) = enter_res {
            let _ = unsafe { ffi::PyContext_Exit(ctx_ptr) };
            return Err(e);
        }
        let mut out = AppTask::step_body(slf, py, None);
        if unsafe { ffi::PyContext_Exit(ctx_ptr) } != 0 {
            // Context-stack corruption is a Rust-side invariant break —
            // surface it loudly rather than let it silently mis-scope a
            // later, unrelated step's contextvars.
            out = Err(PyErr::fetch(py));
        }
        if let Err(e) = task_hook(py, &LEAVE_TASK, "_leave_task")
            .and_then(|f| net::call_two_args(py, f.as_ptr(), pyloop.as_ptr(), slf.as_ptr()))
        {
            e.write_unraisable(py, None);
        }
        let finished = match &out {
            Ok(o) => matches!(o, StepOutcome::Finished | StepOutcome::Failed),
            Err(_) => slf.borrow().finished,
        };
        if finished {
            let context = {
                let mut this = slf.borrow_mut();
                this.finished = true;
                this.context.take()
            };
            AppTask::fire_done_callbacks(slf, py)?;
            match out {
                Ok(o) => Ok((o, context)),
                Err(e) => {
                    drop(context);
                    Err(e)
                }
            }
        } else {
            out.map(|o| (o, None))
        }
    }

    /// Enters the Context captured at spawn() around the whole step
    /// (mirrors run_handle's enter -> call -> always-exit discipline in
    /// handles.rs) so contextvars stay isolated per request, then
    /// delegates to step_body for the actual coroutine stepping.
    fn step_inner(slf: &Bound<'_, Self>, py: Python<'_>, throw: Option<PyErr>) -> PyResult<StepOutcome> {
        let ctx = slf.borrow().context.as_ref().map(|c| c.clone_ref(py)).ok_or_else(cleared_task)?;
        let ctx_ptr = ctx.as_ptr();
        if unsafe { ffi::PyContext_Enter(ctx_ptr) } != 0 {
            return Err(PyErr::fetch(py));
        }
        let result = AppTask::step_body(slf, py, throw);
        if unsafe { ffi::PyContext_Exit(ctx_ptr) } != 0 {
            // Context-stack corruption is a Rust-side invariant break —
            // surface it loudly rather than let it silently mis-scope a
            // later, unrelated step's contextvars.
            return Err(PyErr::fetch(py));
        }
        result
    }

    fn step_body(slf: &Bound<'_, Self>, py: Python<'_>, mut throw: Option<PyErr>) -> PyResult<StepOutcome> {
        let (coro_core, tid, epoch, latched) = {
            let mut this = slf.borrow_mut();
            let latched = if this.must_cancel {
                this.must_cancel = false;
                Some(this.cancel_msg.take())
            } else {
                None
            };
            let refs =
                this.coro.as_ref().zip(this.core.as_ref()).map(|(c, l)| (c.clone_ref(py), l.clone_ref(py)));
            (refs, this.tid, this.epoch, latched)
        };
        let (coro, core_py) = coro_core.ok_or_else(cleared_task)?;
        if let Some(msg) = latched {
            // Task.__step: a CancelledError already on its way in (the
            // awaited future's, carrying the message its cancel() was
            // given) is kept; anything else is replaced by one carrying
            // the latched cancel's message.
            let incoming = match &throw {
                Some(e) => e.is_instance(py, cancelled_error_type(py)?.bind(py)),
                None => false,
            };
            if !incoming {
                throw = Some(cancelled_error_with(py, msg));
            }
        }
        let core = core_py.bind(py).get();
        loop {
            let step_result: Result<Option<Py<PyAny>>, PyErr> = if let Some(exc) = throw.take() {
                let res = coro.bind(py).call_method1(intern!(py, "throw"), (exc.into_value(py),));
                match res {
                    Ok(v) => Ok(Some(v.unbind())),
                    Err(e) if e.is_instance_of::<pyo3::exceptions::PyStopIteration>(py) => Ok(None),
                    Err(e) => Err(e),
                }
            } else {
                unsafe {
                    let mut result: *mut ffi::PyObject = std::ptr::null_mut();
                    let rc = ffi::PyIter_Send(coro.as_ptr(), py.None().as_ptr(), &mut result);
                    match rc {
                        ffi::PySendResult::PYGEN_RETURN => {
                            if !result.is_null() {
                                ffi::Py_DECREF(result);
                            }
                            Ok(None)
                        }
                        ffi::PySendResult::PYGEN_NEXT => Ok(Some(Bound::from_owned_ptr(py, result).unbind())),
                        ffi::PySendResult::PYGEN_ERROR => Err(PyErr::fetch(py)),
                    }
                }
            };
            match step_result {
                Ok(None) => return Ok(StepOutcome::Finished),
                Ok(Some(yielded)) => {
                    let y = yielded.bind(py);
                    if y.is_none() {
                        // bare `yield`: resume on the ready queue next tick.
                        let resume = slf.getattr(intern!(py, "_resume_bare"))?;
                        let h =
                            core.make_handle(py, &resume, crate::handles::CallArgs::Zero, None, "AppTask")?;
                        let token = crate::handles::HandleRef(Py::new(py, h)?);
                        core.with_net(move |_, reactor| reactor.push_ready(token))?;
                        return Ok(StepOutcome::Suspended);
                    }
                    // asyncio future protocol (Task.__step semantics).
                    match y.getattr(intern!(py, "_asyncio_future_blocking")) {
                        Ok(flag) if !flag.is_none() => {
                            // A Future belonging to another loop must not
                            // simply be subscribed to. If that loop is not
                            // running the request hangs for good; if it is
                            // running on another thread, `_wake` fires
                            // there and StateCell rejects the cross-thread
                            // access, leaving the request wedged behind a
                            // logged exception. asyncio.Task raises into
                            // the coroutine instead, which reaches the
                            // app-failure path and ends the request --
                            // match it (Task.__step_run_and_handle).
                            if let (Some(fut_loop), Ok(owner)) = (future_loop(py, y), core.require_owner()) {
                                if !fut_loop.is(owner.bind(py)) {
                                    throw = Some(PyRuntimeError::new_err(format!(
                                        "Task got Future {} attached to a different loop",
                                        repr_or_type(y)
                                    )));
                                    continue;
                                }
                            }
                            // `yield fut` rather than `await fut` (the flag
                            // is False): Task.__step throws this in.
                            match flag.is_truthy() {
                                Ok(true) => {}
                                Ok(false) => {
                                    throw = Some(PyRuntimeError::new_err(format!(
                                        "yield was used instead of yield from in task with {}",
                                        repr_or_type(y)
                                    )));
                                    continue;
                                }
                                Err(e) => {
                                    throw = Some(e);
                                    continue;
                                }
                            }
                            // The application's object, which may only look
                            // like a future: what it raises goes into the
                            // coroutine that awaited it, and from there to
                            // the request's failure path. Raised from here,
                            // the first step's error went out through the
                            // native tick and stopped the worker's loop --
                            // every connection, for one request's mistake.
                            let subscribed = (|| -> PyResult<()> {
                                y.setattr(intern!(py, "_asyncio_future_blocking"), false)?;
                                let wake = slf.getattr(intern!(py, "_wake"))?;
                                y.call_method1(intern!(py, "add_done_callback"), (wake,))?;
                                Ok(())
                            })();
                            if let Err(e) = subscribed {
                                if is_process_exit(py, &e) {
                                    return Err(e);
                                }
                                throw = Some(e);
                                continue;
                            }
                            let replaced = slf.borrow_mut().waiting_on.replace(yielded.clone_ref(py));
                            drop(replaced);
                            // A cancel() that arrived while this step ran
                            // could only latch must_cancel (nothing was
                            // awaited yet). Task.__step applies it to the
                            // future just awaited; left latched, it waited
                            // for that future to finish by itself -- for
                            // ever, for one that never does.
                            let latched = {
                                let this = slf.borrow();
                                this.must_cancel.then(|| this.cancel_msg.as_ref().map(|m| m.clone_ref(py)))
                            };
                            if let Some(msg) = latched {
                                let cancelled: bool = match msg {
                                    Some(m) => y.call_method1(intern!(py, "cancel"), (m,)),
                                    None => y.call_method0(intern!(py, "cancel")),
                                }
                                .and_then(|v| v.extract())
                                .unwrap_or(false);
                                if cancelled {
                                    // Dropped after the borrow, as in cancel().
                                    let delivered = {
                                        let mut this = slf.borrow_mut();
                                        this.must_cancel = false;
                                        this.cancel_msg.take()
                                    };
                                    drop(delivered);
                                }
                            }
                            return Ok(StepOutcome::Suspended);
                        }
                        _ => {
                            throw = Some(PyRuntimeError::new_err(format!(
                                "Task got bad yield: {}",
                                repr_or_type(y)
                            )));
                        }
                    }
                }
                Err(e) => {
                    // cancelled() describes the terminal outcome, not
                    // whether cancel() was ever requested (an app may
                    // catch CancelledError and continue successfully).
                    if e.is_instance(py, cancelled_error_type(py)?.bind(py)) {
                        slf.borrow_mut().cancelled = true;
                    }
                    if let Err(fatal) = app_failure(py, core, tid, epoch, e) {
                        // SystemExit or KeyboardInterrupt, going on out of
                        // the loop: the coroutine that raised it is
                        // finished all the same (`step` fires its done
                        // callbacks), and no longer the connection's.
                        slf.borrow_mut().finished = true;
                        drop_driver(py, core, tid, slf.as_ptr())?;
                        return Err(fatal);
                    }
                    return Ok(StepOutcome::Failed);
                }
            }
        }
    }

    /// Shared post-step handling for the resume paths (_wake /
    /// _resume_bare). The initial eager step in pump_requests handles its
    /// outcomes inline instead.
    fn after_step(slf: &Bound<'_, Self>, py: Python<'_>, out: StepOutcome) -> PyResult<()> {
        let (core_py, tid, epoch) = {
            let this = slf.borrow();
            (this.core.as_ref().map(|c| c.clone_ref(py)), this.tid, this.epoch)
        };
        let core_py = core_py.ok_or_else(cleared_task)?;
        let core_bound = core_py.bind(py);
        let core = core_bound.get();
        if matches!(out, StepOutcome::Suspended) {
            // Suspended with its response complete: release the connection
            // now rather than when the coroutine returns (`release_request`).
            let task = slf.clone().unbind();
            let parked = core.with_net(|net, _| park_driver(py, net, tid, epoch, &task))?;
            if parked == Parked::Released {
                finish_request(py, core, tid)?;
                core.with_net(|net, _| {
                    if net.http_conn_mut(tid).is_some_and(|c| !c.active && !c.pending.is_empty()) {
                        net.events.push(net::NetEvent::HttpPump { tid });
                    }
                })?;
            }
            return Ok(());
        }
        if matches!(out, StepOutcome::Finished) {
            on_coro_finished(py, core, tid, epoch)?;
        }
        drop_driver(py, core, tid, slf.as_ptr())?;
        // Pump pipelined requests that queued while this one ran (R-085)
        // -- from the event phase, not from here. This runs inside
        // `_wake`, in a copy of the finished request's own context, and
        // AppTask::spawn copies whatever context is current: pumping here
        // started the next request with every contextvar the previous one
        // had set (a user, a tenant, a DB session). The event phase runs
        // in the loop's own context, as the first request on a
        // connection always has.
        core.with_net(|net, _| {
            if net.http_conn_mut(tid).is_some_and(|c| !c.active && !c.pending.is_empty()) {
                net.events.push(net::NetEvent::HttpPump { tid });
            }
        })
    }
}

/// Done-callback for the non-eager (stdlib asyncio.Task) path.
#[pyclass(frozen, module = "cadeloop._core")]
pub struct HttpTaskDone {
    core: Py<CoreLoop>,
    tid: u64,
    /// See `AppTask::epoch`.
    epoch: u64,
}

#[pymethods]
impl HttpTaskDone {
    fn __call__(&self, py: Python<'_>, task: Bound<'_, PyAny>) -> PyResult<()> {
        let core_bound = self.core.bind(py);
        let core = core_bound.get();
        // Done whichever way it ended, so it is no longer a request a
        // shutdown has to cancel -- on its connection or detached. Dropped
        // out here: the caller holds the same task, so this is never the
        // last reference.
        let ptr = task.as_ptr();
        let stored = core.with_net(|net, _| {
            net.forget_ws_orphan(self.tid);
            let on_conn =
                net.http_conn_mut(self.tid).filter(|c| c.task.as_ref().is_some_and(|t| t.as_ptr() == ptr));
            match on_conn {
                Some(c) => c.task.take(),
                None => net.forget_detached(ptr),
            }
        })?;
        drop(stored);
        let cancelled: bool =
            task.call_method0(intern!(py, "cancelled")).and_then(|v| v.extract()).unwrap_or(false);
        if cancelled {
            // As a CancelledError, which app_failure treats as the request
            // being abandoned -- exactly what the eager driver reports. A
            // RuntimeError here logged every cancelled request (each one
            // still in flight at a graceful shutdown's deadline, say) as
            // an exception in the application.
            app_failure(py, core, self.tid, self.epoch, cancelled_error(py))?;
        } else {
            let exc = task.call_method0(intern!(py, "exception"))?;
            if exc.is_none() {
                on_coro_finished(py, core, self.tid, self.epoch)?;
            } else {
                let err = PyErr::from_value(exc);
                if is_process_exit(py, &err) {
                    // The Task raised it out of the loop itself already;
                    // raised again from here it would cut the shutdown
                    // that it started short.
                    fail_request(py, core, self.tid, self.epoch)?;
                } else {
                    app_failure(py, core, self.tid, self.epoch, err)?;
                }
            }
        }
        pump_requests(py, core_bound, self.tid)
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.core)
    }
}
