//! HTTP/1.1 request parsing over vendored llhttp (R-080).
//!
//! Pure Rust + C — zero Python objects until dispatch (the pyshim layer
//! builds the ASGI scope from [`Request`] parts). Strict mode (all lenient
//! flags off — llhttp's default). Limits per R-080 are enforced inside the
//! callbacks; violations surface as [`ParseError`] with the right 4xx
//! status.
//!
//! Chunked transfer decoding is llhttp's job: `on_body` receives decoded
//! bytes. Keep-alive/pipelining (R-085): one `execute` call parses every
//! complete message in the buffer; completed requests queue in order.

use std::collections::VecDeque;
use std::ffi::c_void;
use std::os::raw::{c_char, c_int};

// ---- llhttp FFI (layout mirrors vendor/llhttp/llhttp.h exactly) --------

#[repr(C)]
pub struct Llhttp {
    _index: i32,
    _span_pos0: *mut c_void,
    _span_cb0: *mut c_void,
    error: i32,
    reason: *const c_char,
    error_pos: *const c_char,
    data: *mut c_void,
    _current: *mut c_void,
    content_length: u64,
    type_: u8,
    method: u8,
    http_major: u8,
    http_minor: u8,
    header_state: u8,
    lenient_flags: u16,
    upgrade: u8,
    finish: u8,
    flags: u16,
    status_code: u16,
    initial_message_completed: u8,
    settings: *mut c_void,
}

type Cb = Option<unsafe extern "C" fn(*mut Llhttp) -> c_int>;
type DataCb = Option<unsafe extern "C" fn(*mut Llhttp, *const c_char, usize) -> c_int>;

#[repr(C)]
#[derive(Default)]
pub struct Settings {
    on_message_begin: Cb,
    on_url: DataCb,
    on_status: DataCb,
    on_method: DataCb,
    on_version: DataCb,
    on_header_field: DataCb,
    on_header_value: DataCb,
    on_chunk_extension_name: DataCb,
    on_chunk_extension_value: DataCb,
    on_headers_complete: Cb,
    on_body: DataCb,
    on_message_complete: Cb,
    on_url_complete: Cb,
    on_status_complete: Cb,
    on_method_complete: Cb,
    on_version_complete: Cb,
    on_header_field_complete: Cb,
    on_header_value_complete: Cb,
    on_chunk_extension_name_complete: Cb,
    on_chunk_extension_value_complete: Cb,
    on_chunk_header: Cb,
    on_chunk_complete: Cb,
    on_reset: Cb,
}

extern "C" {
    fn llhttp_init(parser: *mut Llhttp, kind: c_int, settings: *const Settings);
    fn llhttp_execute(parser: *mut Llhttp, data: *const c_char, len: usize) -> c_int;
    fn llhttp_should_keep_alive(parser: *const Llhttp) -> c_int;
    fn llhttp_method_name(method: c_int) -> *const c_char;
    fn llhttp_errno_name(err: c_int) -> *const c_char;
}

const HTTP_REQUEST: c_int = 1;
/// llhttp's number for CONNECT (`llhttp_method_t`), whose upgrade is the
/// method itself, not an offer in a header.
const HTTP_CONNECT: u8 = 5;
/// llhttp's `llhttp_flags` bits read at headers-complete.
const F_CHUNKED: u16 = 0x8;
const F_CONTENT_LENGTH: u16 = 0x20;
const HPE_OK: c_int = 0;
const HPE_PAUSED_UPGRADE: c_int = 22;
/// Our limit violations (callbacks return -1 == HPE_USER... actually
/// llhttp maps nonzero callback returns to HPE_USER/HPE_CB_*).
const _HPE_USER: c_int = 24;

// ---- limits (R-080 defaults; configurable via serve cfg) ---------------

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_header_bytes: usize,
    pub max_headers: usize,
    pub max_url: usize,
    pub max_body: Option<usize>,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_header_bytes: 64 * 1024,
            max_headers: 100,
            max_url: 8 * 1024,
            // Finite BY DEFAULT (R-086). The engine buffers a whole body
            // before dispatching the request, so an unlimited default let
            // any unauthenticated client turn one request into unbounded
            // resident memory. 16 MiB covers ordinary JSON, form and
            // multipart payloads while bounding the worst case; a larger
            // limit (or None for unlimited) is an explicit opt-in, and
            // exceeding it answers 413 rather than closing silently.
            max_body: Some(16 * 1024 * 1024),
        }
    }
}

/// Byte-offset span into [`Request::header_buf`] for one lower-cased header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeaderSpan {
    pub name_start: u32,
    pub name_end: u32,
    pub val_start: u32,
    pub val_end: u32,
}

/// One fully parsed request, ready for ASGI scope construction.
///
/// Header names and values live in a single contiguous byte arena
/// (`header_buf`) indexed by `header_spans`, eliminating 2N heap allocations
/// per request and enabling keep-alive buffer recycling via
/// [`HttpParser::recycle_request`].
#[derive(Debug)]
pub struct Request {
    pub method: &'static str,
    pub http_minor: u8,
    pub keep_alive: bool,
    /// llhttp saw `Connection: upgrade` + `Upgrade:` on this request
    /// (R-087: the engine decides whether to take the WebSocket path).
    pub upgrade: bool,
    /// Raw request-target bytes (R-081 raw_path; percent-decoding is the
    /// scope builder's job).
    pub url: Vec<u8>,
    /// Contiguous storage for all lower-cased header names and values (R-081).
    pub header_buf: Vec<u8>,
    /// Spans into `header_buf` in wire order.
    pub header_spans: Vec<HeaderSpan>,
    pub body: Vec<u8>,
}

impl Request {
    /// Iterate over `(lowercased_name, value)` byte slices without allocating.
    #[inline]
    pub fn headers_iter(&self) -> impl ExactSizeIterator<Item = (&[u8], &[u8])> + '_ {
        let buf = self.header_buf.as_slice();
        self.header_spans.iter().map(move |s| {
            (&buf[s.name_start as usize..s.name_end as usize], &buf[s.val_start as usize..s.val_end as usize])
        })
    }

    #[inline]
    pub fn headers_len(&self) -> usize {
        self.header_spans.len()
    }

    /// Materialize headers as owned `(Vec<u8>, Vec<u8>)` pairs (tests/debug).
    pub fn headers_vec(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.headers_iter().map(|(n, v)| (n.to_vec(), v.to_vec())).collect()
    }

    /// Bytes this parsed request retains, for the pipeline queue budget.
    /// Approximate by design: the point is bounding memory, not exact
    /// accounting.
    #[inline]
    pub fn queued_size(&self) -> usize {
        self.url.len() + self.body.len() + self.header_buf.len() + self.header_spans.len() * 4
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseError {
    /// Suggested response status (400 or 431/413).
    pub status: u16,
    pub reason: &'static str,
}

/// Cap on capacities retained by [`HttpParser::recycle_request`] so a single
/// unusually large request never pins megabytes on a keep-alive connection.
const RECYCLE_MAX_CAP: usize = 16 * 1024;
const RECYCLE_MAX_SPANS: usize = 64;

struct RecycledBufs {
    url: Vec<u8>,
    header_buf: Vec<u8>,
    header_spans: Vec<HeaderSpan>,
    body: Vec<u8>,
}

struct Acc {
    limits: Limits,
    url: Vec<u8>,
    header_buf: Vec<u8>,
    header_spans: Vec<HeaderSpan>,
    /// How many headers / header bytes the connection's previous request had:
    /// what the arena is sized for up front when no recycled buffer is ready.
    last_headers: usize,
    last_header_bytes: usize,
    /// Span offsets of the header currently being accumulated in `header_buf`.
    cur_name_start: u32,
    cur_name_end: u32,
    cur_val_start: u32,
    in_field: bool,
    in_value: bool,
    /// Single-pass header validation flags maintained in `commit_header`,
    /// avoiding 5 linear scans over all headers in `on_headers_complete`.
    host_count: u16,
    te_count: u16,
    te_first_chunked: bool,
    upgrade_ws: bool,
    expect_continue: bool,
    header_bytes: usize,
    body: Vec<u8>,
    completed: VecDeque<Request>,
    /// 1-slot buffer cache returned by the caller after scope construction
    /// (`HttpParser::recycle_request`), eliminating allocations on keep-alive.
    spare: Option<RecycledBufs>,
    error: Option<ParseError>,
    /// A request head (request line + headers) is mid-receipt — drives
    /// the R-080 request-line/header timeout, which anchors at head
    /// start so drip-fed bytes (slowloris) cannot extend it. Body
    /// receipt is NOT head time (it has a phase of its own, `in_body`).
    in_head: bool,
    /// The head just parsed carried `Expect: 100-continue` and the caller
    /// still owes the client an interim response (RFC 7231 5.1.1).
    owes_continue: bool,
    /// A request that expects `100 Continue` is still waiting for its
    /// body: an interim response sent now can still matter. Once the
    /// message completes it cannot (RFC 7231 5.1.1 lets a server omit it
    /// then), and one written after the final response would be read as
    /// the NEXT request's.
    expecting_body: bool,
    /// A request body is mid-receipt: the head is complete and declared a
    /// body (a positive Content-Length, or chunked), and the message has
    /// not completed. Drives its own sweep phase (the upload phase), which
    /// is neither head time nor keep-alive idle time.
    in_body: bool,
    /// Body bytes received on this connection, over every request: what
    /// the sweep measures an upload's progress by. Decoded bytes (a chunked
    /// body's framing is not counted), monotonic, never reset.
    body_received: u64,
}

impl Acc {
    fn fail(&mut self, status: u16, reason: &'static str) -> c_int {
        self.error = Some(ParseError { status, reason });
        -1
    }

    #[inline]
    fn reset_head_flags(&mut self) {
        self.cur_name_start = 0;
        self.cur_name_end = 0;
        self.cur_val_start = 0;
        self.in_field = false;
        self.in_value = false;
        self.host_count = 0;
        self.te_count = 0;
        self.te_first_chunked = false;
        self.upgrade_ws = false;
        self.expect_continue = false;
    }

    #[inline]
    fn commit_header(&mut self) {
        if !self.in_value {
            return;
        }
        self.in_value = false;
        self.in_field = false;
        // llhttp drives these same callbacks for the TRAILER section of a
        // chunked request, and `on_headers_complete` -- with it the
        // one-Host check -- has already run by then. Committing a trailer
        // as an ordinary header therefore let a client smuggle a second
        // `Host:` (verified reaching scope["headers"] as `host=attacker`
        // past a legitimate `Host: legit`), or an `Authorization:`, into
        // the very fields routing and auth are decided from. ASGI has no
        // request-trailer mechanism to deliver them through, so they are
        // dropped rather than filtered: there is no set of names for
        // which merging them here is correct.
        if !self.in_head {
            return;
        }
        let val_end = self.header_buf.len() as u32;
        let span = HeaderSpan {
            name_start: self.cur_name_start,
            name_end: self.cur_name_end,
            val_start: self.cur_val_start,
            val_end,
        };
        let name = &self.header_buf[span.name_start as usize..span.name_end as usize];
        let val = &self.header_buf[span.val_start as usize..span.val_end as usize];
        // Track the four headers `on_headers_complete` inspects while the
        // bytes are hot in L1 cache (dispatch on length first to keep the
        // common-case branch footprint tiny).
        match name.len() {
            4 if name == b"host" => {
                self.host_count = self.host_count.saturating_add(1);
            }
            6 if name == b"expect" => {
                if has_token(val, b"100-continue") {
                    self.expect_continue = true;
                }
            }
            7 if name == b"upgrade" => {
                if has_token(val, b"websocket") {
                    self.upgrade_ws = true;
                }
            }
            17 if name == b"transfer-encoding" => {
                if self.te_count == 0 {
                    self.te_first_chunked = val.trim_ascii().eq_ignore_ascii_case(b"chunked");
                }
                self.te_count = self.te_count.saturating_add(1);
            }
            _ => {}
        }
        self.header_spans.push(span);
    }
}

unsafe fn acc<'a>(p: *mut Llhttp) -> &'a mut Acc {
    unsafe { &mut *((*p).data.cast::<Acc>()) }
}

unsafe extern "C" fn on_url(p: *mut Llhttp, at: *const c_char, len: usize) -> c_int {
    let a = unsafe { acc(p) };
    if a.url.len() + len > a.limits.max_url {
        return a.fail(414, "request target too long");
    }
    a.url.extend_from_slice(unsafe { std::slice::from_raw_parts(at.cast::<u8>(), len) });
    0
}

unsafe extern "C" fn on_header_field(p: *mut Llhttp, at: *const c_char, len: usize) -> c_int {
    let a = unsafe { acc(p) };
    a.commit_header();
    a.header_bytes += len;
    if a.header_bytes > a.limits.max_header_bytes {
        return a.fail(431, "headers too large");
    }
    // A limit on what is kept: a trailer field is read, measured against
    // the byte limit above, and dropped (see `commit_header`), so it is not
    // one more header. Counting it here refused a request whose head was
    // exactly full for carrying a trailer, and no other.
    if !a.in_head {
        return 0;
    }
    if a.header_spans.len() >= a.limits.max_headers {
        return a.fail(431, "too many headers");
    }
    if a.header_buf.len() + len > u32::MAX as usize {
        return a.fail(431, "headers too large");
    }
    if !a.in_field {
        a.in_field = true;
        a.cur_name_start = a.header_buf.len() as u32;
    }
    let start = a.header_buf.len();
    a.header_buf.extend_from_slice(unsafe { std::slice::from_raw_parts(at.cast::<u8>(), len) });
    a.header_buf[start..].make_ascii_lowercase();
    0
}

unsafe extern "C" fn on_header_value(p: *mut Llhttp, at: *const c_char, len: usize) -> c_int {
    let a = unsafe { acc(p) };
    a.header_bytes += len;
    if a.header_bytes > a.limits.max_header_bytes {
        return a.fail(431, "headers too large");
    }
    if !a.in_head {
        a.in_value = true;
        return 0;
    }
    if a.header_buf.len() + len > u32::MAX as usize {
        return a.fail(431, "headers too large");
    }
    if !a.in_value {
        a.in_value = true;
        a.in_field = false;
        let end = a.header_buf.len() as u32;
        a.cur_name_end = end;
        a.cur_val_start = end;
    }
    a.header_buf.extend_from_slice(unsafe { std::slice::from_raw_parts(at.cast::<u8>(), len) });
    0
}

unsafe extern "C" fn on_message_begin(p: *mut Llhttp) -> c_int {
    let a = unsafe { acc(p) };
    a.in_head = true;
    a.reset_head_flags();
    if let Some(spare) = a.spare.take() {
        if a.url.capacity() == 0 {
            a.url = spare.url;
        }
        if a.header_buf.capacity() == 0 {
            a.header_buf = spare.header_buf;
        }
        if a.header_spans.capacity() == 0 {
            a.header_spans = spare.header_spans;
        }
        if a.body.capacity() == 0 {
            a.body = spare.body;
        }
    }
    if a.header_spans.capacity() == 0 {
        a.header_spans.reserve_exact(a.last_headers.clamp(8, 64));
    }
    if a.header_buf.capacity() == 0 {
        a.header_buf.reserve(a.last_header_bytes.clamp(256, 4096));
    }
    0
}

/// Is `token` one of the members of a comma-separated header value?
pub fn has_token(value: &[u8], token: &[u8]) -> bool {
    value.split(|&b| b == b',').any(|t| t.trim_ascii().eq_ignore_ascii_case(token))
}

unsafe extern "C" fn on_headers_complete(p: *mut Llhttp) -> c_int {
    let (major, minor, flags, remaining, upgrade, method) = unsafe {
        ((*p).http_major, (*p).http_minor, (*p).flags, (*p).content_length, (*p).upgrade, (*p).method)
    };
    let a = unsafe { acc(p) };
    a.commit_header();
    a.in_head = false;
    a.in_field = false;
    // llhttp takes HTTP/0.9 and HTTP/2.0 request lines as well as 1.x, and
    // the request was then served as HTTP/1.0 (or 1.1): an HTTP/2 client
    // that sent a prior-knowledge request line got a 1.x answer it cannot
    // read. Only HTTP/1 is spoken here (RFC 9110 15.6.6).
    if major != 1 {
        return a.fail(505, "HTTP version not supported");
    }
    // RFC 9112 6.1. Transfer codings belong to HTTP/1.1: a message of any
    // other version that carries Transfer-Encoding has faulty framing --
    // whoever relayed it as 1.0 need not have understood the coding, and
    // then read the end of the body somewhere else. llhttp decodes such a
    // body as chunked and keeps the connection, so the two disagree about
    // where the next request starts: what one took for this request's
    // body the other takes for a request. Refused.
    //
    // And of the codings only chunked is implemented. llhttp requires it
    // to be the last one; "gzip, chunked" was un-chunked and handed to the
    // application still compressed. That is a 501 (same section).
    if a.te_count > 0 {
        if major != 1 || minor == 0 {
            return a.fail(400, "Transfer-Encoding in a request that is not HTTP/1.1");
        }
        if a.te_count > 1 || !a.te_first_chunked {
            return a.fail(501, "transfer coding not implemented");
        }
    }
    // RFC 9110 7.8: a server may ignore an Upgrade it has no use for, and
    // the request is then the plain request it also is. WebSocket is the
    // one protocol upgraded to here. For anything else -- `h2c`, which
    // some HTTP clients offer on every cleartext request -- llhttp's flag
    // is cleared, so it reads the message like any other and carries on
    // with the connection instead of stopping after the head for a
    // protocol nobody is going to speak. (Such a request was answered
    // 400: those clients could not use the server at all.)
    if upgrade != 0 && !a.upgrade_ws && method != HTTP_CONNECT {
        unsafe { (*p).upgrade = 0 };
    }
    // RFC 7230 5.4: an HTTP/1.1 request MUST carry exactly one Host.
    // llhttp validates syntax only, so without this a request with none
    // (or two disagreeing ones) reaches the application and the authority
    // it routes on can differ from what an intermediary saw.
    if minor >= 1 && a.host_count != 1 {
        return a.fail(400, "HTTP/1.1 requires exactly one Host header");
    }
    // RFC 7230 3.3.2 / 7231 5.1.1. A declared length over the cap is
    // known here, before a byte of the body has been read: refusing now
    // costs one response instead of buffering an upload we have already
    // decided to reject -- and for an `Expect: 100-continue` client it is
    // the whole point of the expectation, since the client has not sent
    // the body yet and never will.
    if let Some(cap) = a.limits.max_body {
        if flags & F_CONTENT_LENGTH != 0 && remaining > cap as u64 {
            return a.fail(413, "body too large");
        }
    }
    // Otherwise the expectation is honored: the caller writes the
    // interim response, because it owns the wire.
    if minor >= 1 && a.expect_continue {
        a.owes_continue = true;
        a.expecting_body = true;
    }
    // A bodyless message completes within this same execute, so the flag
    // is never seen set for one; set by the declaration, it also stays
    // clear for an upgrade, whose bytes past the head are not a body.
    a.in_body = flags & F_CHUNKED != 0 || (flags & F_CONTENT_LENGTH != 0 && remaining > 0);
    0
}

unsafe extern "C" fn on_body(p: *mut Llhttp, at: *const c_char, len: usize) -> c_int {
    let a = unsafe { acc(p) };
    if let Some(cap) = a.limits.max_body {
        if a.body.len() + len > cap {
            return a.fail(413, "body too large");
        }
    }
    if a.body.is_empty() {
        let (flags, rem) = unsafe { ((*p).flags, (*p).content_length) };
        if flags & F_CONTENT_LENGTH != 0 && rem > len as u64 {
            // Pre-size up to 64 KiB from the declared Content-Length (capped
            // so a spoofed header without body bytes cannot pre-allocate RAM).
            let want = (rem.min(64 * 1024) as usize).max(len);
            a.body.reserve(want);
        }
    }
    a.body.extend_from_slice(unsafe { std::slice::from_raw_parts(at.cast::<u8>(), len) });
    a.body_received += len as u64;
    0
}

unsafe extern "C" fn on_message_complete(p: *mut Llhttp) -> c_int {
    let keep_alive = unsafe { llhttp_should_keep_alive(p) } != 0;
    let upgrade = unsafe { (*p).upgrade } != 0;
    let (method, minor) = unsafe { ((*p).method, (*p).http_minor) };
    let a = unsafe { acc(p) };
    let method_name = method_str(method);
    // The body arrived with (or before) any interim response could matter.
    a.owes_continue = false;
    a.expecting_body = false;
    a.in_body = false;
    a.last_headers = a.header_spans.len();
    a.last_header_bytes = a.header_buf.len();
    a.completed.push_back(Request {
        method: method_name,
        upgrade,
        http_minor: minor,
        keep_alive,
        url: std::mem::take(&mut a.url),
        header_buf: std::mem::take(&mut a.header_buf),
        header_spans: std::mem::take(&mut a.header_spans),
        body: std::mem::take(&mut a.body),
    });
    a.header_bytes = 0;
    // Clear any lingering trailer state so nothing leaks across pipelined requests.
    a.reset_head_flags();
    0
}

fn method_str(m: u8) -> &'static str {
    unsafe {
        let ptr = llhttp_method_name(m as c_int);
        std::str::from_utf8_unchecked(std::ffi::CStr::from_ptr(ptr).to_bytes())
    }
}

fn errno_str(e: c_int) -> &'static str {
    unsafe {
        let ptr = llhttp_errno_name(e);
        std::str::from_utf8_unchecked(std::ffi::CStr::from_ptr(ptr).to_bytes())
    }
}

const SETTINGS: Settings = Settings {
    on_message_begin: Some(on_message_begin),
    on_url: Some(on_url),
    on_status: None,
    on_method: None,
    on_version: None,
    on_header_field: Some(on_header_field),
    on_header_value: Some(on_header_value),
    on_chunk_extension_name: None,
    on_chunk_extension_value: None,
    on_headers_complete: Some(on_headers_complete),
    on_body: Some(on_body),
    on_message_complete: Some(on_message_complete),
    on_url_complete: None,
    on_status_complete: None,
    on_method_complete: None,
    on_version_complete: None,
    on_header_field_complete: None,
    on_header_value_complete: None,
    on_chunk_extension_name_complete: None,
    on_chunk_extension_value_complete: None,
    on_chunk_header: None,
    on_chunk_complete: None,
    on_reset: None,
};

/// Per-connection HTTP/1.1 request parser.
pub struct HttpParser {
    raw: Box<Llhttp>,
    acc: Box<Acc>,
    /// The head completed an upgrade and llhttp paused (HPE_PAUSED_UPGRADE).
    /// Every byte after that offset belongs to the upgraded protocol, not
    /// HTTP, so no further `feed` may touch llhttp again.
    upgraded: bool,
}

// SAFETY: thread-affine by loop contract; raw pointers reference the
// heap-pinned boxes moved together with the parser.
unsafe impl Send for HttpParser {}

impl HttpParser {
    pub fn new(limits: Limits) -> Self {
        let mut raw: Box<Llhttp> = Box::new(unsafe { std::mem::zeroed() });
        let mut acc = Box::new(Acc {
            limits,
            url: Vec::new(),
            header_buf: Vec::new(),
            header_spans: Vec::new(),
            last_headers: 0,
            last_header_bytes: 0,
            cur_name_start: 0,
            cur_name_end: 0,
            cur_val_start: 0,
            in_field: false,
            in_value: false,
            host_count: 0,
            te_count: 0,
            te_first_chunked: false,
            upgrade_ws: false,
            expect_continue: false,
            header_bytes: 0,
            body: Vec::new(),
            completed: VecDeque::new(),
            spare: None,
            error: None,
            in_head: false,
            owes_continue: false,
            expecting_body: false,
            in_body: false,
            body_received: 0,
        });
        unsafe {
            llhttp_init(&mut *raw, HTTP_REQUEST, &SETTINGS);
            raw.data = (&mut *acc as *mut Acc).cast();
        }
        HttpParser { raw, acc, upgraded: false }
    }

    /// Return a consumed [`Request`]'s buffers so the next request on this
    /// keep-alive connection reuses them with zero heap allocations. Buffers
    /// that grew beyond [`RECYCLE_MAX_CAP`] are dropped instead of pinned.
    #[inline]
    pub fn recycle_request(&mut self, mut req: Request) {
        if self.acc.spare.is_some() {
            return;
        }
        req.url.clear();
        req.header_buf.clear();
        req.header_spans.clear();
        req.body.clear();
        let url = if req.url.capacity() <= RECYCLE_MAX_CAP { req.url } else { Vec::new() };
        let header_buf =
            if req.header_buf.capacity() <= RECYCLE_MAX_CAP { req.header_buf } else { Vec::new() };
        let header_spans =
            if req.header_spans.capacity() <= RECYCLE_MAX_SPANS { req.header_spans } else { Vec::new() };
        let body = if req.body.capacity() <= RECYCLE_MAX_CAP { req.body } else { Vec::new() };
        self.acc.spare = Some(RecycledBufs { url, header_buf, header_spans, body });
    }

    /// Feed bytes; completed requests become available via `next_request`.
    /// Feed bytes. `Ok(Some(offset))` means the parser paused after an
    /// upgrade head (HPE_PAUSED_UPGRADE): bytes from `offset` onward are
    /// NOT HTTP — they belong to the upgraded protocol's stream (R-087).
    pub fn feed(&mut self, data: &[u8]) -> Result<Option<usize>, ParseError> {
        // Already upgraded: every byte is the upgraded protocol's. Calling
        // llhttp again would only return the lingering HPE_PAUSED_UPGRADE
        // WITHOUT refreshing `error_pos` (it short-circuits on the stored
        // error), so the old code then read `error_pos` -- a pointer into a
        // PREVIOUS feed's buffer -- and `offset_from`'d it against THIS
        // buffer: undefined behavior, and in practice a garbage split that
        // dropped or truncated the first client frame to arrive in a later
        // recv. Nothing resumes an upgraded parser (we never call
        // llhttp_resume_after_upgrade), so skip it entirely.
        if self.upgraded {
            return Ok(Some(0));
        }
        let rc = unsafe { llhttp_execute(&mut *self.raw, data.as_ptr().cast(), data.len()) };
        if rc == HPE_PAUSED_UPGRADE {
            // First (and only) valid read of `error_pos`: llhttp set it to a
            // position inside THIS buffer during this execute.
            let consumed = unsafe { (self.raw.error_pos).offset_from(data.as_ptr().cast()) };
            let consumed = consumed.clamp(0, data.len() as isize) as usize;
            self.upgraded = true;
            return Ok(Some(consumed));
        }
        if rc != HPE_OK {
            // The parser is dead: no body is coming any more.
            self.acc.in_body = false;
            if let Some(err) = self.acc.error {
                return Err(err);
            }
            let _ = errno_str(rc); // (available for logging)
            return Err(ParseError { status: 400, reason: "malformed request" });
        }
        Ok(None)
    }

    /// The HTTP version of the request being (or last) parsed, if the
    /// parser has seen one at all. Errors before the version is parsed
    /// (malformed start line, an over-long URL) resolve to None; a
    /// pipelined error early in the next request reports the previous
    /// request's version, which the same client just spoke.
    pub fn http_version(&self) -> Option<(u8, u8)> {
        match (self.raw.http_major, self.raw.http_minor) {
            (0, 0) => None,
            v => Some(v),
        }
    }

    pub fn next_request(&mut self) -> Option<Request> {
        self.acc.completed.pop_front()
    }

    pub fn has_request(&self) -> bool {
        !self.acc.completed.is_empty()
    }

    /// A request head is currently mid-receipt (R-080 timeout phase).
    pub fn in_head(&self) -> bool {
        self.acc.in_head
    }

    /// A request body is mid-receipt (see `Acc::in_body`).
    pub fn in_body(&self) -> bool {
        self.acc.in_body
    }

    /// Body bytes received on this connection so far, over every request
    /// (see `Acc::body_received`).
    pub fn body_received(&self) -> u64 {
        self.acc.body_received
    }

    /// True once, per head that carried `Expect: 100-continue`.
    ///
    /// The caller owns the write queue, so it is the caller that writes
    /// the interim response; taking the flag here makes it impossible to
    /// send twice for one request. Without this the client waits out its
    /// own continue timeout before sending the body -- a fixed stall on
    /// every upload for clients that use the expectation, and an
    /// indefinite one for the stricter clients that never give up.
    pub fn take_owes_continue(&mut self) -> bool {
        std::mem::take(&mut self.acc.owes_continue)
    }

    /// A request expecting `100 Continue` is still waiting for its body
    /// (see `Acc::expecting_body`).
    pub fn expecting_body(&self) -> bool {
        self.acc.expecting_body
    }
}

/// Unix wall seconds for the `Date` header, from the loop's monotonic
/// clock and an offset to the wall clock.
///
/// The offset is re-read whenever the monotonic second changes -- at most
/// one wall-clock read a second, and none on the second's other requests.
/// It used to be read once, at the first response, and kept: a clock
/// stepped by NTP, or time the machine spent suspended (which the
/// monotonic clock does not count), never reached the header, which then
/// disagreed with the access log (wall time, read fresh) for good.
#[derive(Debug, Default)]
pub struct WallClock {
    /// The monotonic second the offset was last read in (+1, so that zero
    /// is "never read").
    mono_secs: u64,
    /// Wall nanoseconds minus monotonic nanoseconds, as last read.
    offset_ns: i128,
}

impl WallClock {
    /// Unix seconds at monotonic `now_ns`; `wall_ns` reads the wall clock
    /// (nanoseconds since the epoch), and is called only when the
    /// monotonic second has changed since the last call.
    pub fn unix_secs(&mut self, now_ns: u64, wall_ns: impl FnOnce() -> i128) -> u64 {
        let sec = now_ns / 1_000_000_000 + 1;
        if sec != self.mono_secs {
            self.mono_secs = sec;
            self.offset_ns = wall_ns() - i128::from(now_ns);
        }
        let unix_ns = i128::from(now_ns) + self.offset_ns;
        u64::try_from(unix_ns.max(0) / 1_000_000_000).unwrap_or(u64::MAX)
    }
}

/// The system wall clock in nanoseconds since the Unix epoch (0 if it is
/// set before it).
pub fn wall_now_ns() -> i128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i128)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wall_clock_follows_a_step_within_a_second() {
        let mut c = WallClock::default();
        let reads = std::cell::Cell::new(0);
        let wall = std::cell::Cell::new(1_700_000_000_000_000_000i128);
        let at = |c: &mut WallClock, mono: u64| {
            c.unix_secs(mono, || {
                reads.set(reads.get() + 1);
                wall.get() + i128::from(mono)
            })
        };
        assert_eq!(at(&mut c, 5_000_000_000), 1_700_000_005);
        // The same monotonic second: no read, the same answer.
        assert_eq!(at(&mut c, 5_900_000_000), 1_700_000_005);
        // The wall clock is stepped an hour forward (NTP, a resume from
        // suspend): picked up at the next monotonic second.
        wall.set(wall.get() + 3_600_000_000_000);
        assert_eq!(at(&mut c, 5_950_000_000), 1_700_000_005);
        assert_eq!(at(&mut c, 6_000_000_000), 1_700_003_606);
        assert_eq!(reads.get(), 2);
    }

    #[test]
    fn wall_clock_keeps_sub_second_phase() {
        // The wall clock is half a second ahead of a whole monotonic
        // second: the answer turns over with the wall clock, not with the
        // monotonic one.
        let mut c = WallClock::default();
        let wall = |mono: u64| 1_000_500_000_000i128 + i128::from(mono);
        assert_eq!(c.unix_secs(10_000_000_000, || wall(10_000_000_000)), 1010);
        assert_eq!(c.unix_secs(10_499_000_000, || wall(10_499_000_000)), 1010);
        assert_eq!(c.unix_secs(10_500_000_000, || wall(10_500_000_000)), 1011);
    }

    fn parse_one(input: &[u8]) -> Request {
        let mut p = HttpParser::new(Limits::default());
        p.feed(input).unwrap();
        p.next_request().expect("complete request")
    }

    #[test]
    fn parses_simple_get() {
        let r = parse_one(b"GET /path?x=1 HTTP/1.1\r\nHost: h\r\nUser-Agent: t\r\n\r\n");
        assert_eq!(r.method, "GET");
        assert_eq!(r.http_minor, 1);
        assert!(r.keep_alive);
        assert_eq!(r.url, b"/path?x=1");
        assert_eq!(
            r.headers_vec(),
            vec![(b"host".to_vec(), b"h".to_vec()), (b"user-agent".to_vec(), b"t".to_vec())]
        );
        assert!(r.body.is_empty());
    }

    #[test]
    fn parses_post_body_and_pipelined_next() {
        let mut p = HttpParser::new(Limits::default());
        p.feed(b"POST /a HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhelloGET /b HTTP/1.1\r\nHost: h\r\n\r\n")
            .unwrap();
        let a = p.next_request().unwrap();
        assert_eq!((a.method, a.body.as_slice()), ("POST", b"hello".as_slice()));
        let b = p.next_request().unwrap();
        assert_eq!((b.method, b.url.as_slice()), ("GET", b"/b".as_slice()));
        assert!(p.next_request().is_none());
    }

    #[test]
    fn parses_chunked_body_decoded() {
        let r = parse_one(
            b"POST /c HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n7\r\n world!\r\n0\r\n\r\n"
                [..].as_ref(),
        );
        assert_eq!(r.body, b"hello world!"[..].to_vec());
    }

    #[test]
    fn versions_other_than_http_1_are_refused() {
        for line in [&b"GET / HTTP/2.0\r\nHost: h\r\n\r\n"[..], b"GET / HTTP/0.9\r\nHost: h\r\n\r\n"] {
            let mut p = HttpParser::new(Limits::default());
            assert_eq!(p.feed(line).unwrap_err().status, 505);
        }
        let mut p = HttpParser::new(Limits::default());
        p.feed(b"GET / HTTP/1.0\r\n\r\n").unwrap();
        assert!(p.next_request().is_some());
    }

    #[test]
    fn in_body_spans_exactly_the_body() {
        let mut p = HttpParser::new(Limits::default());
        p.feed(b"POST /a HTTP/1.1\r\nHost: h\r\nContent-Length: 5\r\n\r\nhe").unwrap();
        assert!(!p.in_head());
        assert!(p.in_body());
        assert_eq!(p.body_received(), 2);
        p.feed(b"llo").unwrap();
        assert!(!p.in_body());
        assert_eq!(p.body_received(), 5);
        // Bodyless and zero-length messages never report a body.
        p.feed(b"GET /b HTTP/1.1\r\nHost: h\r\n\r\nPOST /c HTTP/1.1\r\nHost: h\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        assert!(!p.in_body());
        // Chunked: in the body until the terminating chunk.
        p.feed(b"POST /d HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n").unwrap();
        assert!(p.in_body());
        assert_eq!(p.body_received(), 8);
        p.feed(b"0\r\n\r\n").unwrap();
        assert!(!p.in_body());
        assert_eq!(p.next_request().unwrap().body, b"hello");
    }

    #[test]
    fn in_body_clears_when_the_parse_fails() {
        let mut p = HttpParser::new(Limits { max_body: Some(4), ..Limits::default() });
        p.feed(b"POST /a HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n").unwrap();
        assert!(p.in_body());
        assert!(p.feed(b"5\r\nhello\r\n").is_err());
        assert!(!p.in_body());
    }

    #[test]
    fn split_feeds_accumulate() {
        let mut p = HttpParser::new(Limits::default());
        for chunk in [b"GE".as_ref(), b"T / HT", b"TP/1.1\r\nHos", b"t: h\r\n", b"\r\n"] {
            p.feed(chunk).unwrap();
        }
        let r = p.next_request().unwrap();
        assert_eq!(r.method, "GET");
    }

    #[test]
    fn http10_defaults_to_close() {
        let r = parse_one(b"GET / HTTP/1.0\r\nHost: h\r\n\r\n");
        assert_eq!(r.http_minor, 0);
        assert!(!r.keep_alive);
    }

    #[test]
    fn malformed_is_a_400() {
        let mut p = HttpParser::new(Limits::default());
        let err = p.feed(b"NOT A REQUEST\r\n\r\n").unwrap_err();
        assert_eq!(err.status, 400);
    }

    #[test]
    fn url_limit_is_414() {
        let mut p = HttpParser::new(Limits { max_url: 16, ..Default::default() });
        let err = p.feed(b"GET /aaaaaaaaaaaaaaaaaaaaaaaaaaaaa HTTP/1.1\r\n\r\n").unwrap_err();
        assert_eq!(err.status, 414);
    }

    #[test]
    fn header_count_limit_is_431() {
        let mut p = HttpParser::new(Limits { max_headers: 2, ..Default::default() });
        let err = p.feed(b"GET / HTTP/1.1\r\nHost: h\r\nA: 1\r\nB: 2\r\n\r\n").unwrap_err();
        assert_eq!(err.status, 431);
    }

    #[test]
    fn body_limit_is_413() {
        let mut p = HttpParser::new(Limits { max_body: Some(4), ..Default::default() });
        let err = p.feed(b"POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 10\r\n\r\n0123456789").unwrap_err();
        assert_eq!(err.status, 413);
    }

    #[test]
    fn transfer_encoding_is_http_1_1s_and_only_chunked() {
        // RFC 9112 6.1: in an HTTP/1.0 message it is faulty framing. This
        // one was read as a POST whose body was the "request" inside the
        // chunk, with the connection kept for the next -- where a relay
        // that speaks 1.0 sees a POST without a body and then that request.
        let smuggle = b"POST /a HTTP/1.0\r\nConnection: keep-alive\r\nTransfer-Encoding: chunked\r\n\r\n\
                        1c\r\nGET /smuggled HTTP/1.1\r\n\r\n\r\n0\r\n\r\n";
        let mut p = HttpParser::new(Limits::default());
        let err = p.feed(smuggle).unwrap_err();
        assert_eq!(err.status, 400);
        assert!(p.next_request().is_none());
        // Codings other than chunked are not implemented: the body would
        // reach the application still encoded. (llhttp itself refuses
        // anything after chunked, a second chunked included.)
        for (coding, status) in [
            ("gzip, chunked", 501),
            ("gzip\r\nTransfer-Encoding: chunked", 501),
            ("chunked, gzip", 400),
            ("chunked\r\nTransfer-Encoding: chunked", 400),
        ] {
            let head = format!("POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: {coding}\r\n\r\n0\r\n\r\n");
            let mut p = HttpParser::new(Limits::default());
            assert_eq!(p.feed(head.as_bytes()).unwrap_err().status, status, "{coding}");
        }
        // The token is case-insensitive.
        let r = parse_one(
            b"POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: Chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n",
        );
        assert_eq!(r.body, b"ok");
    }

    #[test]
    fn an_upgrade_to_anything_but_websocket_is_ignored() {
        // What an HTTP client that would rather speak HTTP/2 sends on a
        // cleartext connection. The request is served as HTTP/1.1, and so
        // is the one after it: the parser does not stop for a protocol
        // nobody is going to switch to.
        let mut p = HttpParser::new(Limits::default());
        let fed = p
            .feed(
                b"GET /one HTTP/1.1\r\nHost: h\r\nConnection: Upgrade, HTTP2-Settings\r\n\
                  Upgrade: h2c\r\nHTTP2-Settings: AAMAAABkAAQAAP__\r\n\r\n\
                  GET /two HTTP/1.1\r\nHost: h\r\n\r\n",
            )
            .unwrap();
        assert_eq!(fed, None, "the parser stopped as if for an upgrade");
        let one = p.next_request().unwrap();
        assert_eq!((one.url.as_slice(), one.upgrade, one.keep_alive), (b"/one".as_slice(), false, true));
        assert_eq!(p.next_request().unwrap().url, b"/two");
        // One with a body is read to the end of it.
        let mut p = HttpParser::new(Limits::default());
        p.feed(
            b"POST /up HTTP/1.1\r\nHost: h\r\nConnection: upgrade\r\nUpgrade: h2c\r\n\
              Content-Length: 4\r\n\r\nbodyGET /next HTTP/1.1\r\nHost: h\r\n\r\n",
        )
        .unwrap();
        let up = p.next_request().unwrap();
        assert_eq!((up.body.as_slice(), up.upgrade), (b"body".as_slice(), false));
        assert_eq!(p.next_request().unwrap().url, b"/next");
        // WebSocket, alone or among others, still hands the stream over.
        for offer in ["websocket", "h2c, WebSocket"] {
            let head =
                format!("GET /ws HTTP/1.1\r\nHost: h\r\nConnection: Upgrade\r\nUpgrade: {offer}\r\n\r\n");
            let mut input = head.clone().into_bytes();
            input.extend_from_slice(b"\x81\x80frames");
            let mut p = HttpParser::new(Limits::default());
            assert_eq!(p.feed(&input).unwrap(), Some(head.len()), "{offer}");
            assert!(p.next_request().unwrap().upgrade);
        }
    }

    #[test]
    fn a_trailer_is_not_one_more_header() {
        let limits = Limits { max_headers: 2, ..Limits::default() };
        // A head exactly as full as allowed, and a trailer section behind
        // the body: the trailers are dropped, so there is nothing over.
        let mut p = HttpParser::new(limits);
        p.feed(
            b"POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n\
              1\r\nx\r\n0\r\nX-Sum: 1\r\nX-More: 2\r\n\r\n",
        )
        .unwrap();
        let r = p.next_request().unwrap();
        assert_eq!(r.headers_len(), 2);
        assert_eq!(r.body, b"x");
        // A third header in the head is still one too many.
        let mut p = HttpParser::new(limits);
        let err = p.feed(b"GET / HTTP/1.1\r\nHost: h\r\nA: 1\r\nB: 2\r\n\r\n").unwrap_err();
        assert_eq!((err.status, err.reason), (431, "too many headers"));
        // And trailers still count toward the bytes a request's fields may take.
        let mut p = HttpParser::new(Limits { max_header_bytes: 40, ..limits });
        let err = p
            .feed(
                b"POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n\
                  0\r\nX-Long: 0123456789012345678901234567890123456789\r\n\r\n",
            )
            .unwrap_err();
        assert_eq!((err.status, err.reason), (431, "headers too large"));
    }

    /// Properties, over generated input. The parser is fed by the network,
    /// which cuts a request wherever it likes, and by clients, which write
    /// whatever they like: what holds for the fixed cases above has to
    /// hold for all of it.
    mod props {
        use super::*;
        use proptest::collection::vec;
        use proptest::prelude::*;

        /// A request as a client would write it.
        #[derive(Debug, Clone)]
        struct Written {
            method: &'static str,
            target: String,
            minor: u8,
            /// The application's own headers, as written (any letter case).
            headers: Vec<(String, String)>,
            connection: Option<&'static str>,
            body: Option<Vec<u8>>,
            /// Chunked transfer coding: where the body is cut into chunks.
            /// None sends it under a Content-Length.
            chunks: Option<Vec<prop::sample::Index>>,
            /// A trailer section after a chunked body. Never delivered.
            trailers: Vec<(String, String)>,
            /// `Name:value` and `Name: value` are the same header.
            space: bool,
        }

        impl Written {
            fn chunked(&self) -> bool {
                self.body.is_some() && self.chunks.is_some() && self.minor == 1
            }

            fn keep_alive(&self) -> bool {
                match (self.minor, self.connection) {
                    (1, Some(c)) => !c.eq_ignore_ascii_case("close"),
                    (1, None) => true,
                    (_, c) => c.is_some_and(|c| c.eq_ignore_ascii_case("keep-alive")),
                }
            }

            /// Every header of the head, in the order it goes on the wire.
            fn head(&self) -> Vec<(String, String)> {
                let mut all = Vec::new();
                if self.minor == 1 {
                    all.push(("Host".to_string(), "example.test".to_string()));
                }
                all.extend(self.headers.iter().cloned());
                if let Some(c) = self.connection {
                    all.push(("Connection".to_string(), c.to_string()));
                }
                if let Some(body) = &self.body {
                    if self.chunked() {
                        all.push(("Transfer-Encoding".to_string(), "chunked".to_string()));
                    } else {
                        all.push(("Content-Length".to_string(), body.len().to_string()));
                    }
                }
                all
            }

            fn wire(&self) -> Vec<u8> {
                let sep = if self.space { ": " } else { ":" };
                let mut out =
                    format!("{} {} HTTP/1.{}\r\n", self.method, self.target, self.minor).into_bytes();
                for (name, value) in self.head() {
                    out.extend_from_slice(format!("{name}{sep}{value}\r\n").as_bytes());
                }
                out.extend_from_slice(b"\r\n");
                let Some(body) = &self.body else { return out };
                if !self.chunked() {
                    out.extend_from_slice(body);
                    return out;
                }
                let mut ends: Vec<usize> =
                    self.chunks.iter().flatten().map(|c| c.index(body.len() + 1)).collect();
                ends.push(body.len());
                ends.sort_unstable();
                let mut start = 0;
                for (i, end) in ends.into_iter().enumerate() {
                    if end == start {
                        continue; // an empty chunk would end the body
                    }
                    // Sizes are hexadecimal in either case, and a chunk may carry an extension.
                    let size =
                        if i % 2 == 0 { format!("{:x}", end - start) } else { format!("{:X}", end - start) };
                    let ext = if i % 3 == 2 { ";note=1" } else { "" };
                    out.extend_from_slice(format!("{size}{ext}\r\n").as_bytes());
                    out.extend_from_slice(&body[start..end]);
                    out.extend_from_slice(b"\r\n");
                    start = end;
                }
                out.extend_from_slice(b"0\r\n");
                for (name, value) in &self.trailers {
                    out.extend_from_slice(format!("{name}{sep}{value}\r\n").as_bytes());
                }
                out.extend_from_slice(b"\r\n");
                out
            }

            /// What the application must be shown for it.
            fn parsed(&self) -> Seen {
                Seen {
                    method: self.method,
                    minor: self.minor,
                    keep_alive: self.keep_alive(),
                    upgrade: false,
                    url: self.target.clone().into_bytes(),
                    headers: self
                        .head()
                        .into_iter()
                        .map(|(n, v)| (n.to_ascii_lowercase().into_bytes(), v.into_bytes()))
                        .collect(),
                    body: self.body.clone().unwrap_or_default(),
                }
            }
        }

        #[derive(Debug, PartialEq, Clone)]
        struct Seen {
            method: &'static str,
            minor: u8,
            keep_alive: bool,
            upgrade: bool,
            url: Vec<u8>,
            headers: Vec<(Vec<u8>, Vec<u8>)>,
            body: Vec<u8>,
        }

        /// How a connection's HTTP ended, as far as it was fed.
        #[derive(Debug, PartialEq, Clone, Copy)]
        enum End {
            Open,
            /// Refused, with this status. (The reason text is not part of
            /// the verdict: a request over two limits at once is refused
            /// for whichever the parser comes to first, and inside one
            /// header that depends on where a read ended.)
            Refused(u16),
            /// The offset, in the whole stream, where the upgraded
            /// protocol's bytes start.
            Upgraded(usize),
        }

        /// Feed `wire` in the pieces `cuts` make of it, as the server
        /// does: requests are taken after every read, and nothing is fed
        /// after a refusal or an upgrade.
        fn run(wire: &[u8], cuts: &[usize], limits: Limits) -> (Vec<Seen>, End) {
            let mut parser = HttpParser::new(limits);
            let mut seen = Vec::new();
            let mut end = End::Open;
            let mut at = 0;
            for &stop in cuts.iter().chain([&wire.len()]) {
                let fed = parser.feed(&wire[at..stop]);
                while let Some(r) = parser.next_request() {
                    let headers = r.headers_vec();
                    seen.push(Seen {
                        method: r.method,
                        minor: r.http_minor,
                        keep_alive: r.keep_alive,
                        upgrade: r.upgrade,
                        url: r.url,
                        headers,
                        body: r.body,
                    });
                }
                match fed {
                    Ok(None) => {}
                    Ok(Some(offset)) => {
                        end = End::Upgraded(at + offset);
                        break;
                    }
                    Err(e) => {
                        end = End::Refused(e.status);
                        break;
                    }
                }
                at = stop;
            }
            (seen, end)
        }

        fn sorted_cuts(cuts: &[prop::sample::Index], len: usize) -> Vec<usize> {
            let mut cuts: Vec<usize> = cuts.iter().map(|c| c.index(len + 1)).collect();
            cuts.sort_unstable();
            cuts
        }

        fn header() -> impl Strategy<Value = (String, String)> {
            // Names no parser gives a meaning to; values with no space at
            // either end (which is not part of a value), empty included.
            (
                "[Xx]-[A-Za-z0-9-]{0,12}",
                prop_oneof![1 => Just(String::new()), 6 => "[!-~]([ -~]{0,30}[!-~])?"],
            )
        }

        fn written() -> impl Strategy<Value = Written> {
            (
                prop::sample::select(vec!["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"]),
                "/[A-Za-z0-9._~%/-]{0,40}(\\?[A-Za-z0-9=&%+-]{0,20})?",
                prop_oneof![5 => Just(1u8), 1 => Just(0u8)],
                vec(header(), 0..6),
                proptest::option::weighted(
                    0.3,
                    prop::sample::select(vec!["close", "Close", "keep-alive", "Keep-Alive"]),
                ),
                proptest::option::of(
                    prop_oneof![4 => vec(any::<u8>(), 0..200), 1 => vec(any::<u8>(), 4000..5000)],
                ),
                proptest::option::of(vec(any::<prop::sample::Index>(), 0..4)),
                vec(header(), 0..3),
                any::<bool>(),
            )
                .prop_map(
                    |(method, target, minor, headers, connection, body, chunks, trailers, space)| Written {
                        method,
                        target,
                        minor,
                        headers,
                        connection,
                        body,
                        chunks,
                        trailers,
                        space,
                    },
                )
        }

        /// Requests one after another on one connection. Only the last may
        /// ask for the connection to close: nothing may follow one that
        /// does.
        fn pipeline() -> impl Strategy<Value = Vec<Written>> {
            vec(written(), 1..5).prop_map(|mut all| {
                let last = all.len() - 1;
                for w in &mut all[..last] {
                    if !w.keep_alive() {
                        w.connection = Some("keep-alive");
                    }
                }
                all
            })
        }

        /// What the limits make of one request: the refusal, if any, in
        /// the order a parser reading front to back comes to it.
        fn refusal(w: &Written, limits: Limits) -> Option<u16> {
            if w.target.len() > limits.max_url {
                return Some(414);
            }
            let head = w.head();
            let mut bytes: usize = head.iter().map(|(n, v)| n.len() + v.len()).sum();
            if head.len() > limits.max_headers || bytes > limits.max_header_bytes {
                return Some(431);
            }
            let body = w.body.as_ref()?;
            if limits.max_body.is_some_and(|cap| body.len() > cap) {
                return Some(413);
            }
            if w.chunked() {
                // Trailers are read, measured, and dropped: they count
                // toward the bytes a request's fields may take, and are not
                // headers.
                bytes += w.trailers.iter().map(|(n, v)| n.len() + v.len()).sum::<usize>();
                if bytes > limits.max_header_bytes {
                    return Some(431);
                }
            }
            None
        }

        proptest! {
            /// Every request written is the request delivered -- method,
            /// target, headers in order, body, and whether the connection
            /// stays open -- wherever the reads fall: one read, any reads,
            /// or a byte at a time. Trailers never arrive, and never leak
            /// into the request behind them.
            #[test]
            fn a_pipeline_parses_to_what_was_written_however_it_is_cut(
                requests in pipeline(),
                cuts in vec(any::<prop::sample::Index>(), 0..10),
            ) {
                let wire: Vec<u8> = requests.iter().flat_map(Written::wire).collect();
                let expected: Vec<Seen> = requests.iter().map(Written::parsed).collect();
                let (seen, end) = run(&wire, &[], Limits::default());
                prop_assert_eq!(end, End::Open);
                prop_assert_eq!(&seen, &expected);
                prop_assert_eq!(&run(&wire, &sorted_cuts(&cuts, wire.len()), Limits::default()).0, &expected);
                if wire.len() <= 20_000 {
                    let each: Vec<usize> = (1..wire.len()).collect();
                    prop_assert_eq!(run(&wire, &each, Limits::default()), (expected, End::Open));
                }
            }

            /// An upgrade ends HTTP at the end of its head, to the byte:
            /// what follows is the new protocol's, and the offset where it
            /// starts is the same however the stream was cut (a frame the
            /// client sent on the heels of its handshake is not lost, and
            /// not parsed as a request).
            #[test]
            fn an_upgrade_hands_over_at_the_same_byte_however_it_is_cut(
                before in vec(written(), 0..3),
                target in "/[a-z0-9/]{0,20}",
                headers in vec(header(), 0..4),
                after in vec(any::<u8>(), 0..200),
                cuts in vec(any::<prop::sample::Index>(), 0..10),
            ) {
                let mut wire = Vec::new();
                let mut expected = Vec::new();
                for mut w in before {
                    if !w.keep_alive() {
                        w.connection = Some("keep-alive");
                    }
                    wire.extend(w.wire());
                    expected.push(w.parsed());
                }
                let mut head = vec![
                    ("host".to_string(), "example.test".to_string()),
                    ("upgrade".to_string(), "websocket".to_string()),
                    ("connection".to_string(), "Upgrade".to_string()),
                ];
                head.extend(headers.into_iter().map(|(n, v)| (n.to_ascii_lowercase(), v)));
                wire.extend_from_slice(format!("GET {target} HTTP/1.1\r\n").as_bytes());
                for (name, value) in &head {
                    wire.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
                }
                wire.extend_from_slice(b"\r\n");
                let handover = wire.len();
                wire.extend_from_slice(&after);
                expected.push(Seen {
                    method: "GET",
                    minor: 1,
                    keep_alive: true,
                    upgrade: true,
                    url: target.into_bytes(),
                    headers: head.into_iter().map(|(n, v)| (n.into_bytes(), v.into_bytes())).collect(),
                    body: Vec::new(),
                });
                let whole = run(&wire, &[], Limits::default());
                prop_assert_eq!(&whole, &(expected, End::Upgraded(handover)));
                prop_assert_eq!(&whole, &run(&wire, &sorted_cuts(&cuts, wire.len()), Limits::default()));
                let each: Vec<usize> = (1..wire.len()).collect();
                prop_assert_eq!(&whole, &run(&wire, &each, Limits::default()));
            }

            /// The limits refuse exactly what exceeds them, with the status
            /// that says which, and nothing that fits -- again wherever the
            /// reads fall (a limit counted per read instead of per request
            /// would pass every fixed test and fail here).
            #[test]
            fn limits_refuse_exactly_what_exceeds_them(
                w in written(),
                max_url in 1usize..64,
                max_headers in 0usize..10,
                max_header_bytes in 8usize..300,
                max_body in proptest::option::of(0usize..300),
                cuts in vec(any::<prop::sample::Index>(), 0..10),
            ) {
                let limits = Limits { max_url, max_headers, max_header_bytes, max_body };
                let wire = w.wire();
                let expected = match refusal(&w, limits) {
                    Some(status) => (Vec::new(), End::Refused(status)),
                    None => (vec![w.parsed()], End::Open),
                };
                prop_assert_eq!(&run(&wire, &[], limits), &expected);
                prop_assert_eq!(&run(&wire, &sorted_cuts(&cuts, wire.len()), limits), &expected);
                let each: Vec<usize> = (1..wire.len()).collect();
                prop_assert_eq!(&run(&wire, &each, limits), &expected);
            }

            /// Damaged and hostile input: a real pipeline with bytes
            /// changed, or no request at all. Nothing panics, nothing
            /// delivered is over a limit, and the verdict -- the requests
            /// let through, and whether the connection then stays open, is
            /// refused, or is handed over at which byte -- does not depend
            /// on where the reads fell. (The status of a refusal can: a
            /// request both malformed and too long is 400 or 414 by which
            /// the parser meets first, and it is told about a long target
            /// when the read holding it ends.)
            #[test]
            fn damaged_input_gets_one_verdict_however_it_is_cut(
                requests in vec(written(), 0..4),
                damage in vec((any::<prop::sample::Index>(), any::<u8>()), 0..4),
                junk in prop_oneof![3 => Just(Vec::new()), 1 => vec(any::<u8>(), 0..120)],
                cuts in vec(any::<prop::sample::Index>(), 0..10),
                small in any::<bool>(),
            ) {
                let limits = if small {
                    Limits { max_url: 24, max_headers: 4, max_header_bytes: 96, max_body: Some(64) }
                } else {
                    Limits::default()
                };
                let mut wire: Vec<u8> = requests.iter().flat_map(Written::wire).collect();
                if !wire.is_empty() {
                    for (at, byte) in &damage {
                        let at = at.index(wire.len());
                        wire[at] = *byte;
                    }
                }
                wire.extend_from_slice(&junk);
                let verdict = |cuts: &[usize]| {
                    let (seen, end) = run(&wire, cuts, limits);
                    (seen, if let End::Refused(_) = end { End::Refused(0) } else { end })
                };
                let whole = verdict(&[]);
                prop_assert_eq!(&whole, &verdict(&sorted_cuts(&cuts, wire.len())));
                if wire.len() <= 20_000 {
                    let each: Vec<usize> = (1..wire.len()).collect();
                    prop_assert_eq!(&whole, &verdict(&each));
                }
                for r in &whole.0 {
                    prop_assert!(r.url.len() <= limits.max_url);
                    prop_assert!(r.headers.len() <= limits.max_headers);
                    prop_assert!(r.headers.iter().map(|(n, v)| n.len() + v.len()).sum::<usize>() <= limits.max_header_bytes);
                    prop_assert!(limits.max_body.is_none_or(|cap| r.body.len() <= cap));
                    prop_assert!(r.headers.iter().all(|(n, _)| !n.iter().any(u8::is_ascii_uppercase)));
                    if r.minor >= 1 {
                        prop_assert_eq!(r.headers.iter().filter(|(n, _)| n == b"host").count(), 1);
                    }
                }
            }
        }
    }

    #[test]
    fn flat_header_arena_and_request_recycling() {
        let mut p = HttpParser::new(Limits::default());
        p.feed(
            b"POST /items?a=1&b=2 HTTP/1.1\r\nHost: example.com\r\nX-Empty:\r\nX-Multi: one\r\n\
              X-Multi: two\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\nX-Trailer: ok\r\n\r\n",
        )
        .unwrap();
        let req = p.next_request().unwrap();
        assert_eq!(req.headers_len(), 5);
        assert_eq!(
            req.headers_vec(),
            vec![
                (b"host".to_vec(), b"example.com".to_vec()),
                (b"x-empty".to_vec(), b"".to_vec()),
                (b"x-multi".to_vec(), b"one".to_vec()),
                (b"x-multi".to_vec(), b"two".to_vec()),
                (b"transfer-encoding".to_vec(), b"chunked".to_vec()),
            ]
        );
        let expected_size = req.url.len()
            + req.body.len()
            + req.headers_iter().map(|(n, v)| n.len() + v.len()).sum::<usize>()
            + req.headers_len() * 4;
        assert_eq!(req.queued_size(), expected_size);

        // Small request is recycled and reused for the next parse.
        let url_cap = req.url.capacity();
        let hdr_cap = req.header_buf.capacity();
        p.recycle_request(req);
        p.feed(b"GET /next HTTP/1.1\r\nHost: h\r\n\r\n").unwrap();
        let req2 = p.next_request().unwrap();
        assert_eq!(req2.url, b"/next");
        assert!(req2.url.capacity() >= url_cap);
        assert!(req2.header_buf.capacity() >= hdr_cap);
        assert_eq!(req2.headers_vec(), vec![(b"host".to_vec(), b"h".to_vec())]);

        // Oversized request is NOT retained in the recycle slot (bounded memory).
        let big = Request {
            method: "GET",
            http_minor: 1,
            keep_alive: true,
            upgrade: false,
            url: vec![b'a'; 32 * 1024],
            header_buf: Vec::new(),
            header_spans: Vec::new(),
            body: Vec::new(),
        };
        p.recycle_request(big);
        p.feed(b"GET /small HTTP/1.1\r\nHost: h\r\n\r\n").unwrap();
        let req3 = p.next_request().unwrap();
        assert!(req3.url.capacity() < 32 * 1024, "oversized url buffer must not be recycled");
    }
}
