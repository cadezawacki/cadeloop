//! The native access log (R-140).
//!
//! The logging-module access log costs a Python call per request on the
//! loop thread and a `LogRecord`, a format and a handler call per request
//! on a writer thread that needs the GIL to do any of it -- measured on
//! the plain-text benchmark, 37 us a request, five times the request
//! itself (139k requests/s without the log, 25k with it). This one never
//! runs Python on the request path:
//!
//! * A finished request is formatted, in the state cell, straight into a
//!   byte buffer: one line of text or one JSON object.
//! * Once a tick, the buffer is handed to a writer thread that owns the
//!   file. That thread never touches the interpreter, so a slow disk or a
//!   full pipe blocks it and nothing else -- neither the loop nor, through
//!   the GIL, the application.
//! * What the writer has not written yet is bounded ([`QUEUE_LIMIT`]).
//!   Past the bound, records are dropped and counted, and the count goes
//!   into the log itself when the writer catches up: a gap that says so
//!   beats a log that is quietly incomplete, and both beat unbounded
//!   memory.
//!
//! This module is the Python-free half: the formats, the buffer and the
//! writer. The binding layer adds the *tap* that hands the same records
//! to Python code in batches.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Bytes handed to the writer and not yet written, past which new records
/// are dropped (and counted).
pub const QUEUE_LIMIT: usize = 8 << 20;
/// How often the writer checks that the path still names the file it has
/// open (log rotation by rename).
const REOPEN_CHECK: Duration = Duration::from_secs(1);
/// How long `close` waits for the writer to finish what it was handed.
const CLOSE_WAIT: Duration = Duration::from_secs(2);

/// Capacity the staging buffer keeps between ticks. One busy tick can grow
/// it to the backlog bound; holding that for the process's life is the
/// peak, kept for nothing.
const LINES_RETAIN: usize = 64 << 10;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Format {
    /// `2026-11-27T15:38:01.123Z 127.0.0.1:41692 "GET /path" 200 0.12ms`
    Text,
    /// `{"ts":"...","client":"127.0.0.1:41692","method":"GET","target":"/path","status":200,"duration_ms":0.12}`
    Json,
}

impl Format {
    pub fn parse(name: &str) -> Option<Format> {
        match name {
            "text" => Some(Format::Text),
            "json" => Some(Format::Json),
            _ => None,
        }
    }
}

/// Formatted records on their way to a file.
pub struct LineLog {
    format: Format,
    /// Formatted records not yet handed to the writer.
    lines: Vec<u8>,
    /// How many records `lines` holds.
    pending: u64,
    writer: Option<Writer>,
    /// The date and time of `stamp_sec`, formatted once per second.
    stamp_sec: u64,
    stamp: [u8; 19],
    /// Records dropped since the log last said so.
    dropped: u64,
    /// Records not enqueued (backlog or disconnected writer).
    pub total_dropped: u64,
    /// Records in batches whose write/flush failed. Separate because the
    /// OS may have accepted a partial batch before reporting an error.
    write_failed_records: Arc<AtomicU64>,
    /// Times the writer found the file rotated away and could not open a
    /// new one under its name (it carries on in the old file).
    reopen_failures: Arc<AtomicU64>,
}

struct Chunk {
    bytes: Vec<u8>,
    records: u64,
}

struct Writer {
    tx: Option<Sender<Chunk>>,
    recycle: Receiver<Vec<u8>>,
    queued: Arc<AtomicUsize>,
    done: Receiver<()>,
}

impl LineLog {
    /// `path`: a file to append to, `-` for standard output, or None for
    /// a log nobody writes (its records are formatted nowhere).
    pub fn open(path: Option<&str>, format: Format) -> std::io::Result<LineLog> {
        let write_failed_records = Arc::new(AtomicU64::new(0));
        let reopen_failures = Arc::new(AtomicU64::new(0));
        let writer = match path {
            None => None,
            Some(path) => {
                let target = Target::open(path)?;
                let (tx, rx) = mpsc::channel::<Chunk>();
                let (recycle_tx, recycle) = mpsc::sync_channel::<Vec<u8>>(4);
                let (done_tx, done) = mpsc::channel::<()>();
                let queued = Arc::new(AtomicUsize::new(0));
                let counter = queued.clone();
                let failed = write_failed_records.clone();
                let reopen = reopen_failures.clone();
                std::thread::Builder::new()
                    .name("cadeloop-access-log".into())
                    .spawn(move || write_loop(rx, recycle_tx, target, counter, failed, reopen, done_tx))?;
                Some(Writer { tx: Some(tx), recycle, queued, done })
            }
        };
        Ok(LineLog {
            format,
            lines: Vec::with_capacity(4096),
            pending: 0,
            writer,
            stamp_sec: u64::MAX,
            stamp: [0; 19],
            dropped: 0,
            total_dropped: 0,
            write_failed_records,
            reopen_failures,
        })
    }

    pub fn write_failed_records(&self) -> u64 {
        self.write_failed_records.load(Ordering::Relaxed)
    }

    pub fn reopen_failures(&self) -> u64 {
        self.reopen_failures.load(Ordering::Relaxed)
    }

    /// Format one finished request, stamped with the current time. Does
    /// nothing without a writer.
    ///
    /// The backlog bound is applied here, a record at a time: applied at
    /// the hand-off, a tick that formatted more than the bound -- a few
    /// hundred long, escaped targets finishing together will do it --
    /// lost every one of its records, other clients' included, with the
    /// writer idle. Only this thread adds to `queued`, so a batch that
    /// passed here still fits when it is handed off.
    #[inline]
    pub fn record(&mut self, client: &str, method: &str, target: &[u8], status: u16, dur_ms: f64) {
        let Some(writer) = &self.writer else { return };
        let queued = writer.queued.load(Ordering::Relaxed);
        let mark = self.lines.len();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        self.format_line(now, client, method, target, status, dur_ms);
        if queued + self.lines.len() > QUEUE_LIMIT {
            self.lines.truncate(mark);
            self.dropped += 1;
            self.total_dropped += 1;
        } else {
            self.pending += 1;
        }
    }

    fn format_line(
        &mut self,
        now: Duration,
        client: &str,
        method: &str,
        target: &[u8],
        status: u16,
        dur_ms: f64,
    ) {
        let secs = now.as_secs();
        if secs != self.stamp_sec {
            self.stamp_sec = secs;
            self.stamp = date_time(secs);
        }
        let millis = now.subsec_millis();
        let out = &mut self.lines;
        // Reserve enough for the common unescaped line in one shot.
        out.reserve(client.len() + method.len() + target.len() + 96);
        match self.format {
            Format::Text => {
                out.extend_from_slice(&self.stamp);
                out.push(b'.');
                push_3digits(out, millis);
                out.extend_from_slice(b"Z ");
                out.extend_from_slice(client.as_bytes());
                out.extend_from_slice(b" \"");
                out.extend_from_slice(method.as_bytes());
                out.push(b' ');
                escape_text(out, target);
                out.extend_from_slice(b"\" ");
                push_u64(out, u64::from(status));
                out.push(b' ');
                push_fixed2(out, dur_ms);
                out.extend_from_slice(b"ms\n");
            }
            Format::Json => {
                out.extend_from_slice(b"{\"ts\":\"");
                out.extend_from_slice(&self.stamp);
                out.push(b'.');
                push_3digits(out, millis);
                out.extend_from_slice(b"Z\",\"client\":\"");
                out.extend_from_slice(client.as_bytes());
                out.extend_from_slice(b"\",\"method\":\"");
                out.extend_from_slice(method.as_bytes());
                out.extend_from_slice(b"\",\"target\":\"");
                escape_json(out, target);
                out.extend_from_slice(b"\",\"status\":");
                push_u64(out, u64::from(status));
                out.extend_from_slice(b",\"duration_ms\":");
                push_fixed2(out, dur_ms);
                out.extend_from_slice(b"}\n");
            }
        }
    }

    /// Anything to hand to the writer? One comparison, for the tick.
    #[inline]
    pub fn has_lines(&self) -> bool {
        !self.lines.is_empty()
    }

    /// Hand the records formatted so far to the writer. Never blocks.
    pub fn hand_off(&mut self) {
        if self.lines.is_empty() {
            return;
        }
        let Some(writer) = &self.writer else {
            self.lines.clear();
            self.pending = 0;
            return;
        };
        if writer.queued.load(Ordering::Relaxed) + self.lines.len() > QUEUE_LIMIT {
            self.dropped += self.pending;
            self.total_dropped += self.pending;
            self.lines.clear();
            self.pending = 0;
            return;
        }
        // Take a recycled buffer from the writer thread if available so steady
        // state swaps buffers with zero memcpy and zero heap allocation.
        let mut spare = match writer.recycle.try_recv() {
            Ok(mut b) => {
                b.clear();
                b
            }
            Err(_) => Vec::with_capacity(4096),
        };
        let missed = self.dropped;
        let chunk = if self.dropped > 0 {
            spare.reserve(self.lines.len() + 64);
            drop_note(self.format, self.dropped, &mut spare);
            self.dropped = 0;
            spare.extend_from_slice(&self.lines);
            self.lines.clear();
            if self.lines.capacity() > LINES_RETAIN * 16 {
                self.lines.shrink_to(LINES_RETAIN);
            }
            spare
        } else {
            std::mem::replace(&mut self.lines, spare)
        };
        let records = std::mem::take(&mut self.pending);
        let size = chunk.len();
        writer.queued.fetch_add(size, Ordering::Relaxed);
        let sent = writer.tx.as_ref().is_some_and(|tx| tx.send(Chunk { bytes: chunk, records }).is_ok());
        if !sent {
            // Receiver exited: no thread will release this byte charge.
            writer.queued.fetch_sub(size, Ordering::Relaxed);
            self.dropped = missed + records;
            self.total_dropped += records;
        }
    }

    /// Stop the writer once it has written everything handed to it, or
    /// after [`CLOSE_WAIT`] if it is stuck. Blocking. Returns false if the
    /// writer did not finish.
    pub fn finish(&mut self) -> bool {
        self.hand_off();
        // Drops are reported in the next chunk, and after this there is
        // none: the count of the last ones went unsaid. A line, sent past
        // the backlog bound -- the writer is about to drain and stop.
        if self.dropped > 0 {
            if let Some(writer) = &self.writer {
                let mut note = Vec::with_capacity(64);
                drop_note(self.format, self.dropped, &mut note);
                let size = note.len();
                writer.queued.fetch_add(size, Ordering::Relaxed);
                let sent =
                    writer.tx.as_ref().is_some_and(|tx| tx.send(Chunk { bytes: note, records: 0 }).is_ok());
                if sent {
                    self.dropped = 0;
                } else {
                    writer.queued.fetch_sub(size, Ordering::Relaxed);
                }
            }
        }
        match self.writer.take() {
            Some(mut writer) => {
                drop(writer.tx.take()); // the writer drains its queue and exits
                writer.done.recv_timeout(CLOSE_WAIT).is_ok()
            }
            None => true,
        }
    }
}

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

#[inline]
fn push_3digits(out: &mut Vec<u8>, n: u32) {
    out.extend_from_slice(&[
        b'0' + ((n / 100) % 10) as u8,
        b'0' + ((n / 10) % 10) as u8,
        b'0' + (n % 10) as u8,
    ]);
}

#[inline]
fn push_u64(out: &mut Vec<u8>, mut n: u64) {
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

/// Fast `{v:.2}` matching Rust's IEEE 754 round-half-to-even formatting for
/// finite non-negative request durations; falls back to `std::fmt` for
/// unusual values (negative, NaN, Inf, huge).
#[inline]
fn push_fixed2(out: &mut Vec<u8>, v: f64) {
    if v.is_sign_positive() && v < 1e14 {
        let scaled = (v * 100.0).round_ties_even() as u64;
        push_u64(out, scaled / 100);
        let frac = (scaled % 100) as u8;
        out.extend_from_slice(&[b'.', b'0' + frac / 10, b'0' + frac % 10]);
    } else {
        let _ = write!(out, "{v:.2}");
    }
}

/// The line that says `dropped` records were lost before the ones after it.
fn drop_note(format: Format, dropped: u64, out: &mut Vec<u8>) {
    match format {
        Format::Text => {
            let _ = writeln!(out, "# access log fell behind: {dropped} record(s) dropped");
        }
        Format::Json => {
            let _ = writeln!(out, "{{\"dropped\":{dropped}}}");
        }
    }
}

/// `ip:port`, `[ipv6]:port`, or `-` for anything without one.
pub fn client_text(addr: Option<std::net::SocketAddr>) -> Box<str> {
    match addr {
        Some(a) => a.to_string().into_boxed_str(),
        None => "-".into(),
    }
}

/// A request target for the text format: printable ASCII as it is,
/// everything else -- and the two characters that would end or bend the
/// quoted field -- as `\xNN`. A target cannot forge a second line or a
/// status this way.
#[inline]
fn escape_text(out: &mut Vec<u8>, target: &[u8]) {
    let mut start = 0;
    for (i, &b) in target.iter().enumerate() {
        if !((0x20..0x7f).contains(&b) && b != b'"' && b != b'\\') {
            if start < i {
                out.extend_from_slice(&target[start..i]);
            }
            out.extend_from_slice(&[
                b'\\',
                b'x',
                HEX_LOWER[(b >> 4) as usize],
                HEX_LOWER[(b & 0x0f) as usize],
            ]);
            start = i + 1;
        }
    }
    if start < target.len() {
        out.extend_from_slice(&target[start..]);
    }
}

/// A request target as the inside of a JSON string, read as Latin-1 (the
/// same reading the logging path gives it).
#[inline]
fn escape_json(out: &mut Vec<u8>, target: &[u8]) {
    let mut start = 0;
    for (i, &b) in target.iter().enumerate() {
        if !(0x20..=0x7e).contains(&b) || b == b'"' || b == b'\\' {
            if start < i {
                out.extend_from_slice(&target[start..i]);
            }
            match b {
                b'"' => out.extend_from_slice(b"\\\""),
                b'\\' => out.extend_from_slice(b"\\\\"),
                _ => out.extend_from_slice(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX_LOWER[(b >> 4) as usize],
                    HEX_LOWER[(b & 0x0f) as usize],
                ]),
            }
            start = i + 1;
        }
    }
    if start < target.len() {
        out.extend_from_slice(&target[start..]);
    }
}

/// `YYYY-MM-DDTHH:MM:SS` (UTC) for a Unix time.
fn date_time(secs: u64) -> [u8; 19] {
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Days to a civil date (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let mut out = [0u8; 19];
    let mut cursor = &mut out[..];
    let _ = write!(
        cursor,
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        year.clamp(0, 9999),
        month,
        day,
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    );
    out
}

// ---------------------------------------------------------------------------
// the writer thread
// ---------------------------------------------------------------------------

enum Target {
    Stdout,
    File { path: PathBuf, file: File, checked: Instant },
}

impl Target {
    fn open(path: &str) -> std::io::Result<Target> {
        if path == "-" {
            return Ok(Target::Stdout);
        }
        let path = PathBuf::from(path);
        let file = append_to(&path)?;
        Ok(Target::File { path, file, checked: Instant::now() })
    }

    fn write(&mut self, chunk: &[u8], reopen_failures: &AtomicU64) -> std::io::Result<()> {
        match self {
            Target::Stdout => {
                let mut out = std::io::stdout().lock();
                out.write_all(chunk)?;
                out.flush()
            }
            Target::File { path, file, checked } => {
                if checked.elapsed() >= REOPEN_CHECK {
                    *checked = Instant::now();
                    if moved_away(path, file) {
                        // Rotated out from under us: whatever tool renamed
                        // or removed the file expects the next line in a
                        // new one of the same name. If that cannot be
                        // opened (a rotation that recreates it with an
                        // owner this process cannot write as), the lines
                        // keep going to the old file -- counted, since
                        // nothing else would ever say so.
                        match append_to(path) {
                            Ok(new) => *file = new,
                            Err(_) => {
                                reopen_failures.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
                // The writer counts a failed batch; the loop's stats do
                // not depend on this file being writable to report it.
                file.write_all(chunk)
            }
        }
    }
}

/// Open for appending. Each chunk is whole records written in one call,
/// and an append is atomic, so several workers can share a file without
/// their lines running into each other.
fn append_to(path: &PathBuf) -> std::io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}

/// Does `path` no longer name the file we have open?
#[cfg(unix)]
fn moved_away(path: &PathBuf, file: &File) -> bool {
    use std::os::unix::fs::MetadataExt;
    match (std::fs::metadata(path), file.metadata()) {
        (Ok(on_disk), Ok(open)) => on_disk.dev() != open.dev() || on_disk.ino() != open.ino(),
        (Err(_), _) => true,
        _ => false,
    }
}

/// Does `path` no longer name the file we have open? By file identity
/// (volume serial and file index), as on Unix by device and inode.
/// "Is the name gone" missed the usual Windows rotation: rename, then
/// create the new file at once. The name was never gone when the writer
/// looked, so it appended to the rotated file for good.
#[cfg(windows)]
fn moved_away(path: &PathBuf, file: &File) -> bool {
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION};

    fn identity(f: &File) -> Option<(u32, u32, u32)> {
        // SAFETY: plain data, filled in by the call below.
        let mut info: BY_HANDLE_FILE_INFORMATION = unsafe { std::mem::zeroed() };
        // SAFETY: a handle `f` owns for the duration of the call.
        let ok = unsafe { GetFileInformationByHandle(f.as_raw_handle() as _, &mut info) };
        (ok != 0).then_some((info.dwVolumeSerialNumber, info.nFileIndexHigh, info.nFileIndexLow))
    }

    // Opened for its identity alone -- no access, shared every way -- so
    // a rotation tool renaming or deleting it meanwhile is not refused.
    let Ok(on_disk) = OpenOptions::new().access_mode(0).share_mode(7).open(path) else {
        return true;
    };
    match (identity(&on_disk), identity(file)) {
        (Some(named), Some(open)) => named != open,
        _ => false,
    }
}

/// Does `path` no longer name the file we have open? Without a way to
/// compare file identities here, "the name is gone" is the test.
#[cfg(not(any(unix, windows)))]
fn moved_away(path: &PathBuf, _file: &File) -> bool {
    std::fs::metadata(path).is_err()
}

fn write_loop(
    rx: Receiver<Chunk>,
    recycle_tx: mpsc::SyncSender<Vec<u8>>,
    mut target: Target,
    queued: Arc<AtomicUsize>,
    failed: Arc<AtomicU64>,
    reopen_failures: Arc<AtomicU64>,
    done: Sender<()>,
) {
    while let Ok(chunk) = rx.recv() {
        let len = chunk.bytes.len();
        if target.write(&chunk.bytes, &reopen_failures).is_err() {
            failed.fetch_add(chunk.records, Ordering::Relaxed);
        }
        queued.fetch_sub(len, Ordering::Relaxed);
        if chunk.bytes.capacity() <= LINES_RETAIN {
            let _ = recycle_tx.try_send(chunk.bytes);
        }
    }
    let _ = done.send(());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(format: Format, target: &[u8]) -> String {
        let mut log = LineLog::open(None, format).unwrap();
        log.format_line(
            Duration::new(1_795_793_881, 123_000_000),
            "127.0.0.1:41692",
            "GET",
            target,
            200,
            0.125,
        );
        String::from_utf8(log.lines).unwrap()
    }

    #[test]
    fn dates() {
        assert_eq!(&date_time(0), b"1970-01-01T00:00:00");
        assert_eq!(&date_time(951_782_400), b"2000-02-29T00:00:00");
        assert_eq!(&date_time(1_795_793_881), b"2026-11-27T15:38:01");
        assert_eq!(&date_time(4_102_444_799), b"2099-12-31T23:59:59");
    }

    #[test]
    fn text_line() {
        assert_eq!(
            text(Format::Text, b"/a?b=1"),
            "2026-11-27T15:38:01.123Z 127.0.0.1:41692 \"GET /a?b=1\" 200 0.12ms\n"
        );
    }

    #[test]
    fn text_line_cannot_be_forged() {
        let line = text(Format::Text, b"/x\" 200 0.00ms\r\n1.2.3.4 \"GET /\xff\\");
        assert_eq!(line.matches('\n').count(), 1);
        assert!(line.contains(r#"/x\x22 200 0.00ms\x0d\x0a1.2.3.4 \x22GET /\xff\x5c" 200"#), "{line}");
    }

    #[test]
    fn json_line() {
        assert_eq!(
            text(Format::Json, b"/a\"\\\x01\xe9"),
            "{\"ts\":\"2026-11-27T15:38:01.123Z\",\"client\":\"127.0.0.1:41692\",\"method\":\"GET\",\
             \"target\":\"/a\\\"\\\\\\u0001\\u00e9\",\"status\":200,\"duration_ms\":0.12}\n"
        );
    }

    #[test]
    fn writer_appends_and_follows_rotation() {
        let dir = std::env::temp_dir().join(format!("cadeloop-accesslog-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("access.log");
        let _ = std::fs::remove_file(&path);
        let mut log = LineLog::open(path.to_str(), Format::Text).unwrap();
        log.format_line(Duration::new(0, 0), "-", "GET", b"/one", 200, 1.0);
        log.pending = 1;
        log.hand_off();
        // Rotate: the writer must notice within its check interval.
        let rotated = dir.join("access.log.1");
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::fs::read_to_string(&path).map(|s| s.is_empty()).unwrap_or(true) {
            assert!(Instant::now() < deadline, "first record never written");
            std::thread::sleep(Duration::from_millis(5));
        }
        std::fs::rename(&path, &rotated).unwrap();
        std::thread::sleep(REOPEN_CHECK + Duration::from_millis(100));
        log.format_line(Duration::new(0, 0), "-", "GET", b"/two", 200, 1.0);
        log.pending = 1;
        assert!(log.finish(), "the writer did not finish");
        assert!(std::fs::read_to_string(&rotated).unwrap().contains("/one"));
        let fresh = std::fs::read_to_string(&path).unwrap();
        assert!(fresh.contains("/two") && !fresh.contains("/one"), "{fresh}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_writer_that_falls_behind_drops_and_says_so() {
        let mut log = LineLog::open(None, Format::Text).unwrap();
        // A writer whose queue is already full, with nobody reading it.
        let (tx, _rx) = mpsc::channel::<Chunk>();
        let (_recycle_tx, recycle) = mpsc::sync_channel::<Vec<u8>>(4);
        let (_done_tx, done) = mpsc::channel::<()>();
        let queued = Arc::new(AtomicUsize::new(QUEUE_LIMIT));
        log.writer = Some(Writer { tx: Some(tx), recycle, queued: queued.clone(), done });
        for _ in 0..3 {
            log.format_line(Duration::new(0, 0), "-", "GET", b"/", 200, 1.0);
            log.pending += 1;
        }
        log.hand_off();
        assert_eq!((log.dropped, log.total_dropped, log.lines.len()), (3, 3, 0));
        // It catches up: the next hand-off leads with the count.
        queued.store(0, Ordering::Relaxed);
        log.format_line(Duration::new(0, 0), "-", "GET", b"/later", 200, 1.0);
        log.pending += 1;
        log.hand_off();
        let chunk = String::from_utf8(_rx.try_recv().unwrap().bytes).unwrap();
        assert!(chunk.starts_with("# access log fell behind: 3 record(s) dropped\n"), "{chunk}");
        assert!(chunk.contains("/later"));
        assert_eq!(log.dropped, 0);
    }

    // Not under Miri: this escapes 13 MiB a byte at a time through safe
    // code, which the interpreter takes close to two hours over (it was
    // nine tenths of the slow workflow's Miri job) and has nothing to check
    // in. The bound it tests is tested natively.
    #[test]
    #[cfg_attr(miri, ignore = "13 MiB of safe byte-by-byte escaping: hours under Miri")]
    fn an_oversized_tick_keeps_what_fits() {
        let mut log = LineLog::open(None, Format::Text).unwrap();
        let (tx, rx) = mpsc::channel::<Chunk>();
        let (_recycle_tx, recycle) = mpsc::sync_channel::<Vec<u8>>(4);
        let (_done_tx, done) = mpsc::channel::<()>();
        log.writer = Some(Writer { tx: Some(tx), recycle, queued: Arc::new(AtomicUsize::new(0)), done });
        // 8 KiB targets of bytes the text format escapes 4:1: ~32 KiB a
        // record, so 400 of them are more than the backlog bound.
        let target = vec![0xffu8; 8 << 10];
        for _ in 0..400 {
            log.record("-", "GET", &target, 200, 1.0);
        }
        assert!(log.lines.len() <= QUEUE_LIMIT);
        assert!(log.pending > 0 && log.total_dropped > 0);
        assert_eq!(log.pending + log.total_dropped, 400);
        let kept = log.pending;
        log.hand_off();
        let chunk = rx.try_recv().expect("the records that fit were handed off");
        assert_eq!(chunk.records, kept);
    }

    #[test]
    fn finish_reports_the_last_drops() {
        let mut log = LineLog::open(None, Format::Text).unwrap();
        let (tx, rx) = mpsc::channel::<Chunk>();
        let (_recycle_tx, recycle) = mpsc::sync_channel::<Vec<u8>>(4);
        let (done_tx, done) = mpsc::channel::<()>();
        drop(done_tx);
        let queued = Arc::new(AtomicUsize::new(QUEUE_LIMIT));
        log.writer = Some(Writer { tx: Some(tx), recycle, queued, done });
        for _ in 0..3 {
            log.record("-", "GET", b"/late", 200, 1.0);
        }
        assert_eq!(log.total_dropped, 3);
        log.finish();
        let note = String::from_utf8(rx.try_recv().expect("a note was sent").bytes).unwrap();
        assert_eq!(note, "# access log fell behind: 3 record(s) dropped\n");
    }

    #[test]
    fn writer_follows_a_rotation_that_recreates_the_file_at_once() {
        let dir = std::env::temp_dir().join(format!("cadeloop-accesslog-recreate-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("access.log");
        let _ = std::fs::remove_file(&path);
        let mut log = LineLog::open(path.to_str(), Format::Text).unwrap();
        log.record("-", "GET", b"/one", 200, 1.0);
        log.hand_off();
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::fs::read_to_string(&path).map(|s| s.is_empty()).unwrap_or(true) {
            assert!(Instant::now() < deadline, "first record never written");
            std::thread::sleep(Duration::from_millis(5));
        }
        // Rename and recreate in one step, as rotation tools on Windows do:
        // the name is never missing when the writer looks.
        let rotated = dir.join("access.log.1");
        std::fs::rename(&path, &rotated).unwrap();
        std::fs::write(&path, b"").unwrap();
        std::thread::sleep(REOPEN_CHECK + Duration::from_millis(100));
        log.record("-", "GET", b"/two", 200, 1.0);
        assert!(log.finish(), "the writer did not finish");
        let fresh = std::fs::read_to_string(&path).unwrap();
        assert!(fresh.contains("/two"), "{fresh:?}");
        assert!(!std::fs::read_to_string(&rotated).unwrap().contains("/two"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn writer_counts_a_rotation_it_cannot_follow() {
        let dir = std::env::temp_dir().join(format!("cadeloop-accesslog-noreopen-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("access.log");
        let _ = std::fs::remove_file(&path);
        let mut log = LineLog::open(path.to_str(), Format::Text).unwrap();
        log.record("-", "GET", b"/one", 200, 1.0);
        log.hand_off();
        let deadline = Instant::now() + Duration::from_secs(5);
        while std::fs::read_to_string(&path).map(|s| s.is_empty()).unwrap_or(true) {
            assert!(Instant::now() < deadline, "first record never written");
            std::thread::sleep(Duration::from_millis(5));
        }
        let rotated = dir.join("access.log.1");
        std::fs::rename(&path, &rotated).unwrap();
        // Something no one can append to, under the log's name.
        std::fs::create_dir(&path).unwrap();
        std::thread::sleep(REOPEN_CHECK + Duration::from_millis(100));
        log.record("-", "GET", b"/two", 200, 1.0);
        assert!(log.finish(), "the writer did not finish");
        assert!(log.reopen_failures() >= 1);
        // Still written, to the file it had.
        assert!(std::fs::read_to_string(&rotated).unwrap().contains("/two"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn disconnected_writer_releases_charge_and_counts_records() {
        let mut log = LineLog::open(None, Format::Text).unwrap();
        let (tx, rx) = mpsc::channel::<Chunk>();
        drop(rx);
        let (_recycle_tx, recycle) = mpsc::sync_channel::<Vec<u8>>(4);
        let (_done_tx, done) = mpsc::channel::<()>();
        let queued = Arc::new(AtomicUsize::new(0));
        log.writer = Some(Writer { tx: Some(tx), recycle, queued: queued.clone(), done });
        log.record("-", "GET", b"/", 200, 1.0);
        log.hand_off();
        assert_eq!(queued.load(Ordering::Relaxed), 0);
        assert_eq!(log.total_dropped, 1);
    }

    #[test]
    fn writer_counts_a_failed_batch_and_releases_charge() {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
        let dir =
            std::env::temp_dir().join(format!("cadeloop-accesslog-failed-{}-{stamp}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("access.log");
        std::fs::write(&path, b"").unwrap();
        // A read-only handle is an ordinary injected write failure, with
        // no dependency on a full disk or a platform-specific device.
        let target =
            Target::File { path: path.clone(), file: File::open(&path).unwrap(), checked: Instant::now() };
        let (tx, rx) = mpsc::channel::<Chunk>();
        let (recycle_tx, _recycle_rx) = mpsc::sync_channel::<Vec<u8>>(4);
        let (done_tx, done) = mpsc::channel::<()>();
        let queued = Arc::new(AtomicUsize::new(3));
        let failed = Arc::new(AtomicU64::new(0));
        tx.send(Chunk { bytes: b"ok\n".to_vec(), records: 1 }).unwrap();
        drop(tx);
        write_loop(
            rx,
            recycle_tx,
            target,
            queued.clone(),
            failed.clone(),
            Arc::new(AtomicU64::new(0)),
            done_tx,
        );
        assert!(done.try_recv().is_ok());
        assert_eq!(queued.load(Ordering::Relaxed), 0);
        assert_eq!(failed.load(Ordering::Relaxed), 1);
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(dir).unwrap();
    }

    /// Properties, over generated input: the target is the one field of a
    /// record a client writes, byte for byte.
    mod props {
        use super::*;
        use proptest::collection::vec;
        use proptest::prelude::*;

        fn line(format: Format, target: &[u8]) -> Vec<u8> {
            let mut log = LineLog::open(None, format).unwrap();
            log.format_line(
                Duration::new(1_795_793_881, 123_000_000),
                "127.0.0.1:41692",
                "GET",
                target,
                200,
                0.125,
            );
            log.lines
        }

        /// Targets as an attacker would write them: any bytes, with the
        /// ones that mean something to a log line well represented.
        fn target() -> impl Strategy<Value = Vec<u8>> {
            vec(
                prop_oneof![
                    4 => any::<u8>(),
                    2 => prop::sample::select(b"\"\\\r\n\t\x00\x1b\x7f {}:,/xu".to_vec()),
                    2 => 0x20u8..0x7f,
                ],
                0..200,
            )
        }

        /// Undo the text format's `\xNN`. None for anything it would not
        /// have written.
        fn unescape_text(field: &[u8]) -> Option<Vec<u8>> {
            let mut out = Vec::new();
            let mut rest = field;
            while let [b, tail @ ..] = rest {
                match (b, tail) {
                    (b'\\', [b'x', hi, lo, tail @ ..]) => {
                        out.push(u8::from_str_radix(std::str::from_utf8(&[*hi, *lo]).ok()?, 16).ok()?);
                        rest = tail;
                    }
                    (b'\\' | b'"', _) => return None,
                    _ => {
                        out.push(*b);
                        rest = tail;
                    }
                }
            }
            Some(out)
        }

        /// Read the inside of a JSON string back to the bytes it stands
        /// for (code points up to U+00FF, one byte each). None if it is
        /// not the inside of a JSON string.
        fn unescape_json(field: &[u8]) -> Option<Vec<u8>> {
            let mut out = Vec::new();
            let mut rest = field;
            while let [b, tail @ ..] = rest {
                match (b, tail) {
                    (b'\\', [c @ (b'"' | b'\\'), tail @ ..]) => {
                        out.push(*c);
                        rest = tail;
                    }
                    (b'\\', [b'u', b'0', b'0', hi, lo, tail @ ..]) => {
                        out.push(u8::from_str_radix(std::str::from_utf8(&[*hi, *lo]).ok()?, 16).ok()?);
                        rest = tail;
                    }
                    (b'\\' | b'"', _) => return None,
                    _ => {
                        out.push(*b);
                        rest = tail;
                    }
                }
            }
            Some(out)
        }

        proptest! {
            /// A text record is one line of printable ASCII whatever the
            /// target holds; its fixed fields are where they always are;
            /// and the quoted field reads back to exactly the bytes sent.
            /// A request cannot write a second record, or a status.
            #[test]
            fn a_text_record_is_one_line_and_loses_nothing(target in target()) {
                let line = line(Format::Text, &target);
                let before = b"2026-11-27T15:38:01.123Z 127.0.0.1:41692 \"GET ";
                let after = b"\" 200 0.12ms\n";
                prop_assert!(line.starts_with(before) && line.ends_with(after));
                prop_assert!(line[..line.len() - 1].iter().all(|b| (0x20..0x7f).contains(b)));
                let field = &line[before.len()..line.len() - after.len()];
                prop_assert_eq!(unescape_text(field), Some(target));
            }

            /// A JSON record is one line holding one object, in printable
            /// ASCII, whatever the target holds; the target string reads
            /// back to exactly the bytes sent, and cannot close itself to
            /// add a key.
            #[test]
            fn a_json_record_is_one_object_and_loses_nothing(target in target()) {
                let line = line(Format::Json, &target);
                let before =
                    b"{\"ts\":\"2026-11-27T15:38:01.123Z\",\"client\":\"127.0.0.1:41692\",\"method\":\"GET\",\"target\":\"";
                let after = b"\",\"status\":200,\"duration_ms\":0.12}\n";
                prop_assert!(line.starts_with(before) && line.ends_with(after));
                prop_assert!(line[..line.len() - 1].iter().all(|b| (0x20..0x7f).contains(b)));
                let field = &line[before.len()..line.len() - after.len()];
                prop_assert_eq!(unescape_json(field), Some(target));
            }

            /// Any second of the next few thousand years is a real date:
            /// the fields are in range, and counting the days back gives
            /// the second it came from.
            #[test]
            fn every_second_is_a_real_date(secs in 0u64..200_000_000_000) {
                let stamp = date_time(secs);
                let text = std::str::from_utf8(&stamp).unwrap();
                let num = |range: std::ops::Range<usize>| text[range].parse::<u64>().unwrap();
                let (year, month, day) = (num(0..4), num(5..7), num(8..10));
                let (hour, minute, second) = (num(11..13), num(14..16), num(17..19));
                prop_assert_eq!(&text[4..5], "-");
                prop_assert_eq!(&text[10..11], "T");
                let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
                let lengths = [31, if leap { 29 } else { 28 }, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
                prop_assert!((1..=12).contains(&month));
                prop_assert!(day >= 1 && day <= lengths[month as usize - 1]);
                prop_assert!(hour < 24 && minute < 60 && second < 60);
                // Days since 1970, counted the slow way.
                let mut days = (1970..year).map(|y| {
                    if y % 4 == 0 && (y % 100 != 0 || y % 400 == 0) { 366 } else { 365 }
                }).sum::<u64>();
                days += lengths[..month as usize - 1].iter().sum::<u64>() + day - 1;
                prop_assert_eq!(days * 86_400 + hour * 3600 + minute * 60 + second, secs);
            }
        }
    }

    #[test]
    fn push_fixed2_matches_std_format_across_edge_values() {
        let exact_cases = [
            0.0_f64,
            -0.0,
            0.001,
            0.004,
            0.125,
            0.25,
            0.5,
            0.999,
            1.234,
            9.999,
            12345.678,
            999_999_999.99,
            1e15,
            -1.25,
            f64::NAN,
            f64::INFINITY,
        ];
        for v in exact_cases {
            let mut got = Vec::new();
            push_fixed2(&mut got, v);
            let expected = format!("{v:.2}");
            assert_eq!(String::from_utf8(got).unwrap(), expected, "v={v:?}");
        }
        // Decimal midpoints where binary64 differs from exact decimal by ~1e-19
        // must still round cleanly within 0.01ms of std::fmt.
        for v in [0.005_f64, 0.015, 0.025, 0.995, 1.005, 100.005] {
            let mut got = Vec::new();
            push_fixed2(&mut got, v);
            let s = String::from_utf8(got).unwrap();
            let parsed: f64 = s.parse().unwrap();
            assert!((parsed - v).abs() <= 0.0051, "v={v} got={s}");
        }
    }

    #[test]
    fn hand_off_recycles_buffers_across_batches() {
        let dir = std::env::temp_dir();
        let path = dir.join(format!("cadeloop_accesslog_recycle_{}.log", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut log = LineLog::open(Some(path.to_str().unwrap()), Format::Text).unwrap();
        for i in 0..8 {
            log.format_line(
                Duration::new(1_795_793_881 + i, 500_000_000),
                "127.0.0.1:8000",
                "GET",
                b"/clean/ascii/path/with/\"quote\"/and/\n/ctrl",
                200,
                0.25,
            );
            log.hand_off();
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(log.finish());
        let content = std::fs::read_to_string(&path).unwrap();
        assert_eq!(content.lines().count(), 8);
        assert!(content.contains("\\x22quote\\x22"));
        assert!(content.contains("\\x0a"));
        let _ = std::fs::remove_file(&path);
    }
}
