//! Byte-source IO for 3D Tiles content.
//!
//! Adapts the basemap fetch layer's discipline to tile streaming:
//!
//! * **Never block the executor** — every wasm operation `.await`s a JS future
//!   inside a `spawn_local` task (a task that awaits forever starves bevy's own
//!   asset futures on the single wasm thread). Results drain into the ECS per
//!   frame over a crossbeam channel.
//! * **Range requests against a single blob URL** — the `.3tz` reader
//!   ([`super::archive`]) issues byte-range reads ([`ByteSource::read`]);
//!   exploded tilesets fetch whole entries ([`ByteSource::read_all_abortable`] /
//!   [`TilesetSource::Exploded`]).
//! * Native gets a real implementation (filesystem + blocking reqwest on a
//!   worker thread) instead of basemap's fail-fast stub, because the fixture
//!   must render natively too.
//!
//! On top of that:
//! * **Cache-Storage CAS** for whole-entry reads ([`TilesetSource::read_entry_cached`]):
//!   keyed by the SAS-stripped archive/base URL + entry path (asset blobs are
//!   hash-named and immutable, mirroring the host's whole-file asset cache).
//!   The ranged *open* path (index/suffix reads) is never cached — only
//!   complete entries are.
//! * **Abort plumbing** ([`AbortHandle`] + the generation-keyed registry): the
//!   scheduler cancels the actual network transfer of a request that fell out
//!   of the cut, not just its slot state. wasm wires a real `AbortController`
//!   into every fetch; native checks a flag between range requests (blocking
//!   reqwest can't be interrupted mid-transfer — tiles are MBs, good enough).

use std::path::PathBuf;
use std::sync::Arc;

/// IO failure for a tile/tileset byte source.
#[derive(Debug, Clone, thiserror::Error)]
pub enum FetchError {
    #[error("http error: {0}")]
    Http(String),
    #[error("io error: {0}")]
    Io(String),
    #[error("range out of bounds: {start}+{len} > {size}")]
    OutOfRange { start: u64, len: u64, size: u64 },
    #[error("request aborted (fell out of the cut)")]
    Aborted,
    #[error("daily request cap reached ({0}) — live tile streaming halted")]
    BudgetExhausted(u32),
}

impl FetchError {
    /// Whether a bounded retry is worth attempting: transport-level failures
    /// (connection reset, DNS, CDN hiccup — an `Http` error with no HTTP
    /// status) and 5xx / 408 / 429 responses. A 404 (or any other 4xx) is a
    /// real answer from the server and stays terminal — the scheduler marks
    /// the tile `Failed` for the tileset's lifetime, which is correct for
    /// content that genuinely isn't there and disastrous for a one-frame
    /// origin blip (the BASEMAP-TILING "any failed fetch is terminal" risk).
    /// The HTTP status of a failed request, when it got an answer.
    pub fn status(&self) -> Option<u16> {
        match self {
            FetchError::Http(msg) => parse_status_code(msg),
            _ => None,
        }
    }

    pub fn is_transient(&self) -> bool {
        match self {
            // Both HTTP backends format status failures as "status {n} …"
            // (this file owns every construction site), so classify off that;
            // no status marker means the request never got an HTTP answer.
            FetchError::Http(msg) => match parse_status_code(msg) {
                Some(code) => matches!(code, 500..=599 | 408 | 429),
                None => true,
            },
            _ => false,
        }
    }
}

/// Extract `NNN` from this file's own `"status NNN …"` error strings.
fn parse_status_code(msg: &str) -> Option<u16> {
    let rest = msg.split("status ").nth(1)?;
    rest.split(|c: char| !c.is_ascii_digit())
        .next()
        .filter(|s| !s.is_empty())?
        .parse()
        .ok()
}

/// Async backoff between retry attempts. wasm must yield to the event loop
/// (`TimeoutFuture`); native fetch tasks each own a `spawn_io` worker thread
/// where blocking is already the platform idiom (blocking reqwest).
async fn backoff_sleep(ms: u32) {
    #[cfg(target_arch = "wasm32")]
    gloo_timers::future::TimeoutFuture::new(ms).await;
    #[cfg(not(target_arch = "wasm32"))]
    std::thread::sleep(std::time::Duration::from_millis(ms as u64));
}

// ── Cancellation ─────────────────────────────────────────────────────────────

/// Cross-platform cancellation token for one tile request. Cheap to clone —
/// clones share the same underlying controller/flag.
#[derive(Debug, Clone)]
pub struct AbortHandle {
    #[cfg(target_arch = "wasm32")]
    controller: web_sys::AbortController,
    #[cfg(not(target_arch = "wasm32"))]
    flag: Arc<std::sync::atomic::AtomicBool>,
}

impl AbortHandle {
    pub fn new() -> Self {
        #[cfg(target_arch = "wasm32")]
        {
            // AbortController::new only fails in pathological environments;
            // degrade to a dummy that can never be constructed — unwrap is the
            // pragmatic choice (the basemap fetch layer makes the same call).
            Self {
                controller: web_sys::AbortController::new().expect("AbortController"),
            }
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            Self {
                flag: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            }
        }
    }

    pub fn trigger(&self) {
        #[cfg(target_arch = "wasm32")]
        self.controller.abort();
        #[cfg(not(target_arch = "wasm32"))]
        self.flag.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn is_triggered(&self) -> bool {
        #[cfg(target_arch = "wasm32")]
        {
            self.controller.signal().aborted()
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.flag.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    #[cfg(target_arch = "wasm32")]
    fn signal(&self) -> web_sys::AbortSignal {
        self.controller.signal()
    }
}

impl Default for AbortHandle {
    fn default() -> Self {
        Self::new()
    }
}

/// Bail out early when the request was cancelled.
fn check_abort(abort: Option<&AbortHandle>) -> Result<(), FetchError> {
    match abort {
        Some(a) if a.is_triggered() => Err(FetchError::Aborted),
        _ => Ok(()),
    }
}

// Generation-keyed abort registry. Lives OUTSIDE the ECS: on wasm an
// `AbortController` is a JS object (not `Send`), so it can't sit in a
// `Resource` slot — the scheduler talks to in-flight tasks through this map
// instead. wasm is single-threaded (`thread_local` suffices); native tasks run
// on worker threads (mutexed map).
#[cfg(target_arch = "wasm32")]
thread_local! {
    static ABORTS: std::cell::RefCell<std::collections::HashMap<u64, AbortHandle>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}
#[cfg(not(target_arch = "wasm32"))]
static ABORTS: std::sync::Mutex<Option<std::collections::HashMap<u64, AbortHandle>>> =
    std::sync::Mutex::new(None);

/// Create + register the abort handle for a request generation.
pub fn register_abort(generation: u64) -> AbortHandle {
    let handle = AbortHandle::new();
    #[cfg(target_arch = "wasm32")]
    ABORTS.with(|m| m.borrow_mut().insert(generation, handle.clone()));
    #[cfg(not(target_arch = "wasm32"))]
    ABORTS
        .lock()
        .unwrap()
        .get_or_insert_with(Default::default)
        .insert(generation, handle.clone());
    handle
}

/// Abort the in-flight request of `generation` (no-op when already finished).
pub fn trigger_abort(generation: u64) {
    #[cfg(target_arch = "wasm32")]
    ABORTS.with(|m| {
        if let Some(h) = m.borrow().get(&generation) {
            h.trigger();
        }
    });
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(map) = ABORTS.lock().unwrap().as_ref()
        && let Some(h) = map.get(&generation)
    {
        h.trigger();
    }
}

/// Drop a finished request's registry entry (called by the task on completion).
pub fn unregister_abort(generation: u64) {
    #[cfg(target_arch = "wasm32")]
    ABORTS.with(|m| {
        m.borrow_mut().remove(&generation);
    });
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(map) = ABORTS.lock().unwrap().as_mut() {
        map.remove(&generation);
    }
}

/// A random-access byte source: an in-memory buffer (tests), a local file
/// (native dev + unit tests over the committed fixture), or an HTTP URL
/// (range-GETs on wasm via `gloo-net`, blocking reqwest on native).
#[derive(Debug, Clone)]
pub enum ByteSource {
    Mem(Arc<Vec<u8>>),
    File(PathBuf),
    Http(String),
    /// Test-only: `Mem` plus a request counter, for asserting round-trip
    /// budgets (the `.3tz` fast-open contract in `archive.rs`).
    #[cfg(test)]
    Counting(Arc<Vec<u8>>, Arc<std::sync::atomic::AtomicUsize>),
}

impl ByteSource {
    /// Total size in bytes. For HTTP this costs one HEAD (or suffix-range)
    /// request; callers should prefer [`ByteSource::read_suffix`] when they
    /// want the tail anyway.
    pub async fn size(&self) -> Result<u64, FetchError> {
        match self {
            ByteSource::Mem(buf) => Ok(buf.len() as u64),
            ByteSource::File(path) => std::fs::metadata(path)
                .map(|m| m.len())
                .map_err(|e| FetchError::Io(format!("{}: {e}", path.display()))),
            ByteSource::Http(url) => http_size(url).await,
            #[cfg(test)]
            ByteSource::Counting(inner, _) => Ok(inner.len() as u64),
        }
    }

    /// Read exactly `len` bytes at absolute offset `start`.
    pub async fn read(&self, start: u64, len: u64) -> Result<Vec<u8>, FetchError> {
        self.read_abortable(start, len, None).await
    }

    /// [`Self::read`] with an optional cancellation token.
    pub async fn read_abortable(
        &self,
        start: u64,
        len: u64,
        abort: Option<&AbortHandle>,
    ) -> Result<Vec<u8>, FetchError> {
        check_abort(abort)?;
        match self {
            ByteSource::Mem(buf) => {
                let size = buf.len() as u64;
                let end = start
                    .checked_add(len)
                    .filter(|&e| e <= size)
                    .ok_or(FetchError::OutOfRange { start, len, size })?;
                Ok(buf[start as usize..end as usize].to_vec())
            }
            ByteSource::File(path) => {
                use std::io::{Read, Seek, SeekFrom};
                let mut f = std::fs::File::open(path)
                    .map_err(|e| FetchError::Io(format!("{}: {e}", path.display())))?;
                f.seek(SeekFrom::Start(start))
                    .map_err(|e| FetchError::Io(e.to_string()))?;
                let mut out = vec![0u8; len as usize];
                f.read_exact(&mut out)
                    .map_err(|e| FetchError::Io(format!("short read at {start}+{len}: {e}")))?;
                Ok(out)
            }
            ByteSource::Http(url) => http_range(url, start, len, abort).await,
            #[cfg(test)]
            ByteSource::Counting(inner, hits) => {
                hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let size = inner.len() as u64;
                let end = start
                    .checked_add(len)
                    .filter(|&e| e <= size)
                    .ok_or(FetchError::OutOfRange { start, len, size })?;
                Ok(inner[start as usize..end as usize].to_vec())
            }
        }
    }

    /// Read the FIRST `n` bytes, clamped to the source size — the speculative
    /// half of the two-request `.3tz` open (see [`super::archive::Archive3tz`]).
    /// One request on HTTP; a short read is expected, not an error, when the
    /// source is smaller than `n` (Azure/S3 answer an explicit range past EOF
    /// with `206` + the available bytes).
    pub async fn read_prefix(&self, n: u64) -> Result<Vec<u8>, FetchError> {
        match self {
            ByteSource::Mem(buf) => Ok(buf[..buf.len().min(n as usize)].to_vec()),
            ByteSource::File(path) => {
                use std::io::Read;
                let f = std::fs::File::open(path)
                    .map_err(|e| FetchError::Io(format!("{}: {e}", path.display())))?;
                let mut out = Vec::new();
                f.take(n)
                    .read_to_end(&mut out)
                    .map_err(|e| FetchError::Io(e.to_string()))?;
                Ok(out)
            }
            ByteSource::Http(url) => match http_range(url, 0, n, None).await {
                // A range-less dev server 200s the whole body and the strict
                // slice in http_range rejects short files — take ≤ n instead.
                Err(FetchError::OutOfRange { .. }) => {
                    let mut all = self.read_all_abortable(None).await?;
                    all.truncate(n as usize);
                    Ok(all)
                }
                other => other.map(|mut b| {
                    b.truncate(n as usize);
                    b
                }),
            },
            #[cfg(test)]
            ByteSource::Counting(inner, hits) => {
                hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(inner[..inner.len().min(n as usize)].to_vec())
            }
        }
    }

    /// Read the last `n` bytes, returning `(tail_bytes, total_size)`. One
    /// request on HTTP (suffix range); the tail may be shorter than `n` when
    /// the source itself is.
    pub async fn read_suffix(&self, n: u64) -> Result<(Vec<u8>, u64), FetchError> {
        match self {
            ByteSource::Http(url) => http_suffix(url, n).await,
            #[cfg(test)]
            ByteSource::Counting(inner, hits) => {
                hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let size = inner.len() as u64;
                let n = n.min(size) as usize;
                Ok((inner[inner.len() - n..].to_vec(), size))
            }
            _ => {
                let size = self.size().await?;
                let n = n.min(size);
                let bytes = self.read(size - n, n).await?;
                Ok((bytes, size))
            }
        }
    }

    /// Read the whole source (exploded-tileset entries; plain GET on HTTP),
    /// with an optional cancellation token.
    pub async fn read_all_abortable(
        &self,
        abort: Option<&AbortHandle>,
    ) -> Result<Vec<u8>, FetchError> {
        check_abort(abort)?;
        match self {
            #[cfg(test)]
            ByteSource::Counting(inner, hits) => {
                hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(inner.as_ref().clone())
            }
            ByteSource::Mem(buf) => Ok(buf.as_ref().clone()),
            ByteSource::File(path) => {
                std::fs::read(path).map_err(|e| FetchError::Io(format!("{}: {e}", path.display())))
            }
            ByteSource::Http(url) => http_get_all(url, abort).await,
        }
    }
}

// ── Live sessioned sources (Google P3DT) ─────────────────────────────────────

/// Per-day budget of **billable session-opening (root) requests** for a live
/// source. Google meters Photorealistic 3D Tiles on root tileset requests
/// only — requests carrying a `session` token are free and unmetered — so
/// that is the unit counted here (charging every fetch tripped a 2000 cap in
/// one world load). The denormalized `daily_request_cap` from the layer row is
/// a HARD client-side stop (a guard against runaway API cost); `cap == 0`
/// means no client-side limit. On wasm the count persists across reloads in
/// `localStorage` under a UTC-date key, so "daily" survives a refresh.
#[derive(Debug)]
pub struct BudgetCounter {
    used: std::sync::atomic::AtomicU32,
    cap: u32,
    #[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
    persist_key: Option<String>,
}

impl BudgetCounter {
    pub fn new(cap: u32, persist_label: Option<&str>) -> Self {
        let persist_key = persist_label.map(|l| format!("tt-p3dt-budget:{l}:{}", utc_date()));
        let used = persist_key
            .as_deref()
            .and_then(local_storage_get_u32)
            .unwrap_or(0);
        Self {
            used: std::sync::atomic::AtomicU32::new(used),
            cap,
            persist_key,
        }
    }

    /// Count one request. `Err(cap)` when the budget is exhausted — the
    /// request must not be issued.
    pub fn try_acquire(&self) -> Result<u32, u32> {
        use std::sync::atomic::Ordering;
        if self.cap > 0 && self.used.load(Ordering::Relaxed) >= self.cap {
            return Err(self.cap);
        }
        let now = self.used.fetch_add(1, Ordering::Relaxed) + 1;
        #[cfg(target_arch = "wasm32")]
        if let Some(key) = &self.persist_key {
            local_storage_set_u32(key, now);
        }
        Ok(now)
    }

    pub fn used(&self) -> u32 {
        self.used.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn exhausted(&self) -> bool {
        self.cap > 0 && self.used() >= self.cap
    }

    pub fn cap(&self) -> u32 {
        self.cap
    }
}

/// Today's UTC date as `YYYY-MM-DD` (browser clock on wasm, system on native).
fn utc_date() -> String {
    #[cfg(target_arch = "wasm32")]
    {
        let iso: String = js_sys::Date::new_0().to_iso_string().into();
        iso.chars().take(10).collect()
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        // Days-since-epoch → civil date (Howard Hinnant's algorithm) — no
        // chrono dependency for a log label.
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let z = secs as i64 / 86_400 + 719_468;
        let era = z.div_euclid(146_097);
        let doe = z.rem_euclid(146_097);
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let y = yoe + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        let y = if m <= 2 { y + 1 } else { y };
        format!("{y:04}-{m:02}-{d:02}")
    }
}

#[cfg(target_arch = "wasm32")]
fn local_storage_get_u32(key: &str) -> Option<u32> {
    web_sys::window()?
        .local_storage()
        .ok()??
        .get_item(key)
        .ok()?
        .and_then(|v| v.parse().ok())
}

#[cfg(not(target_arch = "wasm32"))]
fn local_storage_get_u32(_key: &str) -> Option<u32> {
    None
}

#[cfg(target_arch = "wasm32")]
fn local_storage_set_u32(key: &str, value: u32) {
    if let Some(storage) = web_sys::window().and_then(|w| w.local_storage().ok().flatten()) {
        let _ = storage.set_item(key, &value.to_string());
    }
}

/// A live, sessioned, budget-capped tileset endpoint — Google Photorealistic
/// 3D Tiles. Every entry request carries the org's API key (unless a
/// forwarder adds it) and the session token (extracted from the first
/// content URI the root tileset returns; all subsequent requests must echo
/// it). Content is **never** CAS-cached and never stored — the ToS forbids
/// persistence; the renderer honours per-fetch in-memory use only.
///
/// Google expires a session after some hours and answers every request
/// under it with `400 INVALID_ARGUMENT`. A sessioned request that gets a 400
/// renews the session once — one root request, shared by every request that
/// failed under the same session — and retries under the new one.
#[derive(Debug)]
pub struct LiveSession {
    /// The root tileset's URL, requested again to renew the session.
    root: String,
    /// Where absolute-path entry URIs resolve: the root URL's scheme + host
    /// (e.g. `https://tile.googleapis.com`), or a forwarder's mount.
    base: String,
    /// `None` when the endpoint is a forwarder that adds the key itself.
    key: Option<String>,
    session: std::sync::Mutex<SessionState>,
    budget: BudgetCounter,
}

#[derive(Debug, Default)]
struct SessionState {
    token: Option<String>,
    /// Bumped by every renewal: a request that failed under an older
    /// session retries under the current one without renewing again.
    generation: u64,
    /// A renewal is in flight; other failed requests wait for it.
    renewing: bool,
    /// Renewal attempts finished, successful or not.
    attempts: u64,
}

impl LiveSession {
    /// `root_url` = the full root-tileset URL; the key, when the client holds
    /// one, is appended per request (never stored inside entry URIs).
    /// `base_url` overrides where absolute-path URIs resolve (a forwarder
    /// mounted under a path); `None` = the root URL's scheme and host.
    pub fn new(
        root_url: &str,
        key: Option<String>,
        base_url: Option<&str>,
        budget: BudgetCounter,
    ) -> Self {
        let base = match base_url {
            Some(base) => base.trim_end_matches('/').to_string(),
            None => root_url
                .find("://")
                .and_then(|at| {
                    root_url[at + 3..]
                        .find('/')
                        .map(|slash| &root_url[..at + 3 + slash])
                })
                .unwrap_or(root_url)
                .to_string(),
        };
        Self {
            root: root_url.to_string(),
            base,
            key,
            session: std::sync::Mutex::new(SessionState::default()),
            budget,
        }
    }

    pub fn budget(&self) -> &BudgetCounter {
        &self.budget
    }

    /// Adopt the session token discovered in a tileset's content URIs.
    pub fn set_session(&self, token: String) {
        self.session.lock().unwrap().token = Some(token);
    }

    pub fn has_session(&self) -> bool {
        self.session.lock().unwrap().token.is_some()
    }

    /// Resolve an entry URI to the full request URL: absolute URLs pass
    /// through, absolute paths join the base; `key` (when the client holds
    /// one) is appended unless the URI carries it, and the current session
    /// (once known) replaces any session the URI carries — the root's child
    /// URIs embed the session they were issued under, which a renewal ends.
    #[cfg(test)]
    fn entry_url(&self, uri: &str) -> String {
        self.resolve(uri).0
    }

    /// [`Self::entry_url`] and the session generation it was built under.
    fn resolve(&self, uri: &str) -> (String, u64) {
        let state = self.session.lock().unwrap();
        let url = self.url(uri, state.token.as_deref());
        (url, state.generation)
    }

    fn url(&self, uri: &str, session: Option<&str>) -> String {
        let mut url = if uri.starts_with("http://") || uri.starts_with("https://") {
            uri.to_string()
        } else {
            format!("{}/{}", self.base, uri.trim_start_matches('/'))
        };
        if session.is_some()
            && let Some((path, query)) = url.split_once('?')
        {
            let kept: Vec<&str> = query
                .split('&')
                .filter(|p| !p.starts_with("session=") && !p.is_empty())
                .collect();
            url = if kept.is_empty() {
                path.to_string()
            } else {
                format!("{path}?{}", kept.join("&"))
            };
        }
        let mut append = |k: &str, v: &str| {
            let marker = format!("{k}=");
            let has = url
                .split_once('?')
                .map(|(_, q)| q.split('&').any(|p| p.starts_with(&marker)))
                .unwrap_or(false);
            if !has {
                url.push(if url.contains('?') { '&' } else { '?' });
                url.push_str(&marker);
                url.push_str(v);
            }
        };
        if let Some(key) = &self.key {
            append("key", key);
        }
        if let Some(session) = session {
            append("session", session);
        }
        url
    }

    /// Fetch one entry, renewing an expired session once.
    async fn read(&self, uri: &str, abort: Option<&AbortHandle>) -> Result<Vec<u8>, FetchError> {
        let (url, generation) = self.resolve(uri);
        match self.get(url.clone(), abort).await {
            Err(error) if error.status() == Some(400) && has_session_param(&url) => {
                match self.renew(generation, abort).await {
                    Ok(()) => {}
                    // Cancelled while waiting: the tile fell out of the cut.
                    Err(FetchError::Aborted) => return Err(FetchError::Aborted),
                    Err(renewal) => {
                        bevy::log::warn!("tiles3d: P3DT session renewal failed: {renewal}");
                        return Err(error);
                    }
                }
                self.get(self.resolve(uri).0, abort).await
            }
            other => other,
        }
    }

    /// One request. Google meters P3DT on root tileset requests only; a
    /// request carrying a `session` token is served free within that root
    /// request's session. Charge the daily budget for session-opening
    /// requests alone, so the cap is denominated in the billable unit.
    async fn get(&self, url: String, abort: Option<&AbortHandle>) -> Result<Vec<u8>, FetchError> {
        if !has_session_param(&url) {
            self.budget
                .try_acquire()
                .map_err(FetchError::BudgetExhausted)?;
        }
        ByteSource::Http(url).read_all_abortable(abort).await
    }

    /// Replace the session `seen` failed under: one root request at a time,
    /// and none when another request already replaced it.
    async fn renew(&self, seen: u64, abort: Option<&AbortHandle>) -> Result<(), FetchError> {
        let mut waited_on = None;
        loop {
            {
                let mut state = self.session.lock().unwrap();
                if state.generation != seen {
                    return Ok(());
                }
                if state.renewing {
                    waited_on.get_or_insert(state.attempts);
                } else if waited_on.is_some_and(|attempt| state.attempts > attempt) {
                    return Err(FetchError::Io(
                        "the renewal this request waited on failed".into(),
                    ));
                } else {
                    state.renewing = true;
                    break;
                }
            }
            backoff_sleep(50).await;
            check_abort(abort)?;
        }
        // Not abortable: the waiting requests share this one.
        let renewed = self.open_session().await;
        let mut state = self.session.lock().unwrap();
        state.renewing = false;
        state.attempts += 1;
        let token = renewed?;
        state.token = Some(token);
        state.generation += 1;
        bevy::log::info!("tiles3d: P3DT session renewed");
        Ok(())
    }

    /// A root request, the billed opening of a new session; its token.
    async fn open_session(&self) -> Result<String, FetchError> {
        let bytes = self.get(self.url(&self.root, None), None).await?;
        let tileset = crate::schema::parse_tileset(&bytes)
            .map_err(|e| FetchError::Io(format!("parse P3DT root: {e}")))?;
        session_of(&tileset).ok_or_else(|| FetchError::Io("the P3DT root names no session".into()))
    }
}

/// The first `session` a tileset's content URIs carry (the P3DT protocol:
/// the root response embeds the token in its child URIs).
pub fn session_of(tileset: &crate::schema::Tileset) -> Option<String> {
    fn find(tile: &crate::schema::Tile) -> Option<String> {
        if let Some(content) = &tile.content
            && let Some(session) = extract_session_param(&content.uri)
        {
            return Some(session);
        }
        tile.children.iter().find_map(find)
    }
    find(&tileset.root)
}

/// Whether a resolved request URL carries a `session` query parameter — the
/// marker that Google serves it unmetered inside a root request's session.
fn has_session_param(url: &str) -> bool {
    url.split_once('?')
        .map(|(_, q)| q.split('&').any(|p| p.starts_with("session=")))
        .unwrap_or(false)
}

/// Extract the `session` query parameter from a (relative or absolute) URI.
pub fn extract_session_param(uri: &str) -> Option<String> {
    let (_, query) = uri.split_once('?')?;
    let query = query.split('#').next().unwrap_or(query);
    query
        .split('&')
        .find_map(|p| p.strip_prefix("session="))
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Where a tileset's entries come from: a directory/base-URL of loose files
/// (`tileset.json` + relative content URIs), a packed `.3tz` archive
/// (range-streamed; see [`super::archive::Archive3tz`]), or a live sessioned
/// endpoint (Google P3DT — keyed, budget-capped, never cached).
#[derive(Debug, Clone)]
pub enum TilesetSource {
    /// Base location; entry `uri`s resolve relative to it.
    Exploded(ExplodedBase),
    Archive(Arc<super::archive::Archive3tz>),
    Live(Arc<LiveSession>),
}

/// Base for an exploded tileset: a native directory or an HTTP base URL.
#[derive(Debug, Clone)]
pub enum ExplodedBase {
    Dir(PathBuf),
    /// Kept WITHOUT a trailing slash; `join` inserts it.
    Url(String),
}

impl ExplodedBase {
    fn join(&self, rel: &str) -> ByteSource {
        let rel = rel.trim_start_matches('/');
        match self {
            ExplodedBase::Dir(dir) => ByteSource::File(dir.join(rel)),
            ExplodedBase::Url(base) => {
                ByteSource::Http(format!("{}/{rel}", base.trim_end_matches('/')))
            }
        }
    }
}

impl TilesetSource {
    /// Fetch one entry (e.g. `"tileset.json"`, `"content/3/2/1.glb"`) by its
    /// tileset-relative URI.
    pub async fn read_entry(&self, uri: &str) -> Result<Vec<u8>, FetchError> {
        self.read_entry_raw(uri, None).await
    }

    async fn read_entry_raw(
        &self,
        uri: &str,
        abort: Option<&AbortHandle>,
    ) -> Result<Vec<u8>, FetchError> {
        match self {
            TilesetSource::Exploded(base) => base.join(uri).read_all_abortable(abort).await,
            TilesetSource::Archive(ar) => {
                ar.read_entry_abortable(uri, abort)
                    .await
                    .map_err(|e| match e {
                        super::archive::ArchiveError::Fetch(FetchError::Aborted) => {
                            FetchError::Aborted
                        }
                        e => FetchError::Io(format!("3tz entry {uri}: {e}")),
                    })
            }
            TilesetSource::Live(live) => live.read(uri, abort).await,
        }
    }

    /// [`Self::read_entry`] through the content-addressed Cache Storage layer
    /// (wasm; a pass-through elsewhere), with optional cancellation.
    ///
    /// Cache key = SAS-stripped source URL + `/` + entry path. Asset blobs are
    /// hash-named (`…/whole/<hash>.3tz`) and mirror prefixes are
    /// version-scoped, so the key is content-addressed and survives SAS
    /// rotation — same scheme as the host's whole-file asset cache.
    pub async fn read_entry_cached(
        &self,
        uri: &str,
        abort: Option<&AbortHandle>,
    ) -> Result<Vec<u8>, FetchError> {
        // Live sources (Google P3DT) BYPASS the CAS entirely: the ToS forbids
        // persisting tile content — a test pins this, don't "optimize".
        if matches!(self, TilesetSource::Live(_)) {
            return self.read_entry_raw(uri, abort).await;
        }
        let key = self.entry_cache_key(uri);
        #[cfg(target_arch = "wasm32")]
        if let Some(key) = &key
            && let Some(bytes) = cache_get(key).await
        {
            return Ok(bytes);
        }
        // Bounded transient-fault retry. Every runtime tile fetch (root open,
        // external-tileset graft, content) funnels through here, and a failure
        // that escapes marks the tile terminally `Failed` — so a CDN 502 or a
        // dropped connection must get a second chance before that verdict.
        // Terminal-by-design stays terminal: non-transient errors (404 …),
        // aborts, and Live sources (each attempt would double-count the
        // daily budget; Google's infra isn't the flaky origin this guards).
        const BACKOFF_MS: [u32; 2] = [300, 1200];
        let mut attempt = 0;
        let bytes = loop {
            match self.read_entry_raw(uri, abort).await {
                Ok(bytes) => break bytes,
                Err(e) => {
                    let retry = !matches!(self, TilesetSource::Live(_))
                        && e.is_transient()
                        && attempt < BACKOFF_MS.len();
                    if !retry {
                        return Err(e);
                    }
                    bevy::log::warn!(
                        "tiles3d: transient fetch failure for {uri} \
                         (attempt {}/{}): {e} — retrying",
                        attempt + 1,
                        BACKOFF_MS.len() + 1,
                    );
                    backoff_sleep(BACKOFF_MS[attempt]).await;
                    check_abort(abort)?;
                    attempt += 1;
                }
            }
        };
        #[cfg(target_arch = "wasm32")]
        if let Some(key) = key {
            cache_store_bytes(key, &bytes);
        }
        #[cfg(not(target_arch = "wasm32"))]
        let _ = key;
        Ok(bytes)
    }

    /// Stable cache key for one entry, or `None` when the source isn't an
    /// absolute HTTP URL (the Cache Storage API requires URL keys; local
    /// fixtures and `Mem` sources don't need caching).
    fn entry_cache_key(&self, uri: &str) -> Option<String> {
        let base = match self {
            TilesetSource::Archive(ar) => match ar.source() {
                ByteSource::Http(url) => url.as_str(),
                _ => return None,
            },
            TilesetSource::Exploded(ExplodedBase::Url(base)) => base.as_str(),
            TilesetSource::Exploded(ExplodedBase::Dir(_)) => return None,
            // Live content must never get a cache key (ToS — see above).
            TilesetSource::Live(_) => return None,
        };
        if !(base.starts_with("https://") || base.starts_with("http://")) {
            return None;
        }
        let stripped = base.split('?').next().unwrap_or(base).trim_end_matches('/');
        Some(format!("{stripped}/{}", uri.trim_start_matches('/')))
    }
}

/// Cache Storage bucket shared with the host's whole-file asset path — one
/// CAS, one invalidation knob.
#[cfg(target_arch = "wasm32")]
const CONTENT_CACHE: &str = "tt-asset-cas-v1";

/// Look up `key` in the CAS bucket; `None` on miss or unavailable storage.
#[cfg(target_arch = "wasm32")]
async fn cache_get(key: &str) -> Option<Vec<u8>> {
    use js_sys::Uint8Array;
    use wasm_bindgen::JsCast;
    use wasm_bindgen_futures::JsFuture;

    let caches = web_sys::window()?.caches().ok()?;
    let cache: web_sys::Cache = JsFuture::from(caches.open(CONTENT_CACHE))
        .await
        .ok()?
        .dyn_into()
        .ok()?;
    let matched = JsFuture::from(cache.match_with_str(key)).await.ok()?;
    if matched.is_undefined() {
        return None;
    }
    let resp: web_sys::Response = matched.dyn_into().ok()?;
    let buf = JsFuture::from(resp.array_buffer().ok()?).await.ok()?;
    Some(Uint8Array::new(&buf).to_vec())
}

/// Persist decoded entry bytes under `key`, fire-and-forget (best-effort —
/// quota/denied storage only costs future-session speed).
#[cfg(target_arch = "wasm32")]
fn cache_store_bytes(key: String, bytes: &[u8]) {
    use wasm_bindgen::JsCast;
    use wasm_bindgen_futures::{JsFuture, spawn_local};

    let mut owned = bytes.to_vec();
    spawn_local(async move {
        let Some(caches) = web_sys::window().and_then(|w| w.caches().ok()) else {
            return;
        };
        let Ok(opened) = JsFuture::from(caches.open(CONTENT_CACHE)).await else {
            return;
        };
        let Ok(cache) = opened.dyn_into::<web_sys::Cache>() else {
            return;
        };
        // The constructor copies into the JS heap; `owned` frees at task end.
        let Ok(response) = web_sys::Response::new_with_opt_u8_array(Some(owned.as_mut_slice()))
        else {
            return;
        };
        if JsFuture::from(cache.put_with_str(&key, &response))
            .await
            .is_err()
        {
            bevy::log::debug!("tiles3d: cache store failed for {key} (non-fatal)");
        }
    });
}

/// Spawn a fire-and-forget IO task. wasm: `spawn_local` on the single-threaded
/// executor (the future yields at every `.await` — never blocks). Native: a
/// worker thread driving the future to completion, so file/HTTP IO stays off
/// the frame loop just like on wasm.
#[cfg(target_arch = "wasm32")]
pub fn spawn_io<F: std::future::Future<Output = ()> + 'static>(fut: F) {
    wasm_bindgen_futures::spawn_local(fut);
}

#[cfg(not(target_arch = "wasm32"))]
pub fn spawn_io<F: std::future::Future<Output = ()> + Send + 'static>(fut: F) {
    std::thread::spawn(move || bevy::tasks::block_on(fut));
}

// ── HTTP backends ────────────────────────────────────────────────────────────

/// Parse the total from a `Content-Range: bytes <start>-<end>/<total>` header.
fn parse_content_range_total(value: &str) -> Option<u64> {
    value
        .trim()
        .strip_prefix("bytes")?
        .trim()
        .rsplit_once('/')?
        .1
        .trim()
        .parse()
        .ok()
}

/// Total size from an **explicit** 1-byte range (`bytes=0-0` → `206` with
/// `Content-Range: bytes 0-0/TOTAL`).
///
/// 🔴 Not HEAD, and no longer a suffix probe. HEAD is out because some CDN/CORS
/// configs omit `Content-Length` on it while still sending `Content-Range` on a
/// 206. The suffix probe is out because a suffix range is the ONE range form an
/// origin may legally decline, and how it declines is not portable:
///
/// * Azure Blob answers `200` + the FULL body, immediately — recoverable, and
///   what [`http_suffix`]'s cancel-and-re-ask was built for.
/// * Azure **Front Door** in front of that same blob answers **nothing at all**
///   — no status, no headers, the request just hangs (measured 2026-08-11:
///   `bytes=-1024` hung >30 s with zero bytes, while `bytes=0-0` on the same
///   URL returned 206 in 0.5 s). There is no status to react to, so the
///   fallback never fires and `.send().await` waits forever.
///
/// An explicit range is answered correctly by every origin and CDN we have
/// measured, so asking only ever in that form removes the whole class.
#[cfg(target_arch = "wasm32")]
async fn http_size(url: &str) -> Result<u64, FetchError> {
    let resp = gloo_net::http::Request::get(url)
        .header("Range", "bytes=0-0")
        .send()
        .await
        .map_err(|e| FetchError::Http(e.to_string()))?;
    match resp.status() {
        206 => resp
            .headers()
            .get("content-range")
            .as_deref()
            .and_then(parse_content_range_total)
            .ok_or_else(|| {
                FetchError::Http(format!(
                    "206 without a parseable Content-Range for {url} — \
                     is Content-Range in the CORS ExposedHeaders?"
                ))
            }),
        // A server that ignores ranges entirely (dev fixtures) hands back the
        // whole body; its length IS the total.
        200 => Ok(resp
            .binary()
            .await
            .map_err(|e| FetchError::Http(e.to_string()))?
            .len() as u64),
        s => Err(FetchError::Http(format!("status {s} for size probe {url}"))),
    }
}

/// Map a gloo fetch error, recognizing user-triggered aborts.
#[cfg(target_arch = "wasm32")]
fn map_gloo_error(e: gloo_net::Error, abort: Option<&AbortHandle>) -> FetchError {
    if abort.is_some_and(|a| a.is_triggered()) {
        FetchError::Aborted
    } else {
        FetchError::Http(e.to_string())
    }
}

#[cfg(target_arch = "wasm32")]
async fn http_range(
    url: &str,
    start: u64,
    len: u64,
    abort: Option<&AbortHandle>,
) -> Result<Vec<u8>, FetchError> {
    let end = start + len - 1;
    let resp = gloo_net::http::Request::get(url)
        .header("Range", &format!("bytes={start}-{end}"))
        .abort_signal(abort.map(|a| a.signal()).as_ref())
        .send()
        .await
        .map_err(|e| map_gloo_error(e, abort))?;
    match resp.status() {
        206 => resp
            .binary()
            .await
            .map_err(|e| FetchError::Http(e.to_string())),
        // Server ignored the Range header (no range support): take the whole
        // body and slice. Degraded but correct — matters only for dev servers.
        200 => {
            let body = resp
                .binary()
                .await
                .map_err(|e| FetchError::Http(e.to_string()))?;
            let size = body.len() as u64;
            let end = start
                .checked_add(len)
                .filter(|&e| e <= size)
                .ok_or(FetchError::OutOfRange { start, len, size })?;
            Ok(body[start as usize..end as usize].to_vec())
        }
        s => Err(FetchError::Http(format!("status {s} for ranged GET {url}"))),
    }
}

/// The last `n` bytes, and the total size.
///
/// 🔴 Asks with an EXPLICIT range only, never `bytes=-n`. A suffix range is the
/// one form an origin may decline, and Azure Front Door declines it by never
/// answering at all — no status, no headers (measured 2026-08-11: >30 s, zero
/// bytes, while `bytes=0-0` on the same URL returned 206 in 0.5 s). The old
/// cancel-and-re-ask fallback only triggers on a `200`, so a silent origin left
/// `.send().await` hanging and every `.3tz` open stalled before its first tile.
///
/// Costs one extra small request against origins that DO honour suffix ranges.
/// That is the right trade: Azure never honoured them anyway (it answers 200 +
/// full body), so this path already cost two requests everywhere we deploy.
#[cfg(target_arch = "wasm32")]
async fn http_suffix(url: &str, n: u64) -> Result<(Vec<u8>, u64), FetchError> {
    let total = http_size(url).await?;
    if total == 0 {
        return Ok((Vec::new(), 0));
    }
    let n = n.min(total);
    let bytes = http_range(url, total - n, n, None).await?;
    Ok((bytes, total))
}

#[cfg(target_arch = "wasm32")]
async fn http_get_all(url: &str, abort: Option<&AbortHandle>) -> Result<Vec<u8>, FetchError> {
    let resp = gloo_net::http::Request::get(url)
        .abort_signal(abort.map(|a| a.signal()).as_ref())
        .send()
        .await
        .map_err(|e| map_gloo_error(e, abort))?;
    if !resp.ok() {
        return Err(FetchError::Http(format!(
            "status {} for GET {url}",
            resp.status()
        )));
    }
    resp.binary().await.map_err(|e| map_gloo_error(e, abort))
}

// Native HTTP: blocking reqwest on the worker thread `spawn_io` already runs
// us on (dev/test convenience — production tile streaming is the wasm path).
/// Native twin of the wasm [`http_size`] — explicit 1-byte range, never a
/// suffix probe. See the wasm one for why.
#[cfg(not(target_arch = "wasm32"))]
async fn http_size(url: &str) -> Result<u64, FetchError> {
    let resp = reqwest::blocking::Client::new()
        .get(url)
        .header("Range", "bytes=0-0")
        .send()
        .map_err(|e| FetchError::Http(e.to_string()))?;
    let status = resp.status().as_u16();
    let content_range = resp
        .headers()
        .get("content-range")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    match status {
        206 => content_range
            .as_deref()
            .and_then(parse_content_range_total)
            .ok_or_else(|| FetchError::Http(format!("206 without Content-Range for {url}"))),
        200 => Ok(resp
            .bytes()
            .map_err(|e| FetchError::Http(e.to_string()))?
            .len() as u64),
        s => Err(FetchError::Http(format!("status {s} for size probe {url}"))),
    }
}

#[cfg(not(target_arch = "wasm32"))]
async fn http_range(
    url: &str,
    start: u64,
    len: u64,
    abort: Option<&AbortHandle>,
) -> Result<Vec<u8>, FetchError> {
    check_abort(abort)?;
    let end = start + len - 1;
    let resp = reqwest::blocking::Client::new()
        .get(url)
        .header("Range", format!("bytes={start}-{end}"))
        .send()
        .map_err(|e| FetchError::Http(e.to_string()))?;
    let status = resp.status().as_u16();
    let body = resp.bytes().map_err(|e| FetchError::Http(e.to_string()))?;
    match status {
        206 => Ok(body.to_vec()),
        200 => {
            let size = body.len() as u64;
            let end = start
                .checked_add(len)
                .filter(|&e| e <= size)
                .ok_or(FetchError::OutOfRange { start, len, size })?;
            Ok(body[start as usize..end as usize].to_vec())
        }
        s => Err(FetchError::Http(format!("status {s} for ranged GET {url}"))),
    }
}

/// The last `n` bytes, and the total size.
///
/// 🔴 Asks with an EXPLICIT range only, never `bytes=-n`. A suffix range is the
/// one form an origin may decline, and Azure Front Door declines it by never
/// answering at all — no status, no headers (measured 2026-08-11: >30 s, zero
/// bytes, while `bytes=0-0` on the same URL returned 206 in 0.5 s). The old
/// cancel-and-re-ask fallback only triggers on a `200`, so a silent origin left
/// `.send().await` hanging and every `.3tz` open stalled before its first tile.
///
/// Costs one extra small request against origins that DO honour suffix ranges.
/// That is the right trade: Azure never honoured them anyway (it answers 200 +
/// full body), so this path already cost two requests everywhere we deploy.
#[cfg(not(target_arch = "wasm32"))]
async fn http_suffix(url: &str, n: u64) -> Result<(Vec<u8>, u64), FetchError> {
    let total = http_size(url).await?;
    if total == 0 {
        return Ok((Vec::new(), 0));
    }
    let n = n.min(total);
    let bytes = http_range(url, total - n, n, None).await?;
    Ok((bytes, total))
}

#[cfg(not(target_arch = "wasm32"))]
async fn http_get_all(url: &str, abort: Option<&AbortHandle>) -> Result<Vec<u8>, FetchError> {
    check_abort(abort)?;
    let resp = reqwest::blocking::get(url).map_err(|e| FetchError::Http(e.to_string()))?;
    if !resp.status().is_success() {
        return Err(FetchError::Http(format!(
            "status {} for GET {url}",
            resp.status()
        )));
    }
    resp.bytes()
        .map(|b| b.to_vec())
        .map_err(|e| FetchError::Http(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Retry classification: transport + 5xx/408/429 retry; 4xx (a real
    /// server answer) and every non-HTTP variant stay terminal.
    #[test]
    fn transient_classification() {
        let http = |m: &str| FetchError::Http(m.to_string());
        // This file's own error formats:
        assert!(http("status 502 for GET https://x/t.glb").is_transient());
        assert!(http("status 503 for ranged GET https://x").is_transient());
        assert!(http("status 429 for GET x").is_transient());
        assert!(http("status 408 for suffix GET x").is_transient());
        assert!(!http("status 404 for GET https://x/t.glb").is_transient());
        assert!(!http("status 403 for GET x").is_transient());
        // No status marker = the request never got an HTTP answer (DNS,
        // connection reset, gloo transport error) = transient.
        assert!(http("error sending request for url (https://x)").is_transient());
        // Non-HTTP variants never retry.
        assert!(!FetchError::Aborted.is_transient());
        assert!(!FetchError::Io("corrupt".into()).is_transient());
        assert!(!FetchError::BudgetExhausted(5).is_transient());
        assert!(
            !FetchError::OutOfRange {
                start: 0,
                len: 1,
                size: 0
            }
            .is_transient()
        );
    }

    #[test]
    fn status_code_parsing() {
        assert_eq!(parse_status_code("status 502 for GET x"), Some(502));
        assert_eq!(parse_status_code("prefix: status 200"), Some(200));
        assert_eq!(parse_status_code("no code here"), None);
        assert_eq!(parse_status_code("status "), None);
    }

    #[test]
    fn content_range_total_parses() {
        assert_eq!(parse_content_range_total("bytes 100-199/4096"), Some(4096));
        assert_eq!(parse_content_range_total(" bytes 0-0/12"), Some(12));
        assert_eq!(parse_content_range_total("bytes */512"), Some(512));
        assert_eq!(parse_content_range_total("garbage"), None);
    }

    #[test]
    fn session_param_extraction() {
        assert_eq!(
            extract_session_param("/v1/3dtiles/datasets/abc/files/x.json?session=TOK-123"),
            Some("TOK-123".to_string())
        );
        assert_eq!(
            extract_session_param("https://tile.googleapis.com/x.glb?a=1&session=Z&b=2"),
            Some("Z".to_string())
        );
        assert_eq!(extract_session_param("content/0.glb"), None);
        assert_eq!(extract_session_param("x.json?session="), None);
    }

    #[test]
    fn live_session_url_building() {
        let live = LiveSession::new(
            "https://tile.googleapis.com/v1/3dtiles/root.json",
            Some("KEY1".into()),
            None,
            BudgetCounter::new(0, None),
        );
        // Before a session exists: key only; absolute paths join the host.
        assert_eq!(
            live.entry_url("/v1/3dtiles/datasets/a/files/b.json"),
            "https://tile.googleapis.com/v1/3dtiles/datasets/a/files/b.json?key=KEY1"
        );
        // The full root URL passes through.
        assert_eq!(
            live.entry_url("https://tile.googleapis.com/v1/3dtiles/root.json"),
            "https://tile.googleapis.com/v1/3dtiles/root.json?key=KEY1"
        );
        live.set_session("SESH".into());
        // Session appended once known; it replaces a session the URI
        // carries (the root's child URIs embed the one they were issued under).
        assert_eq!(
            live.entry_url("/x.glb"),
            "https://tile.googleapis.com/x.glb?key=KEY1&session=SESH"
        );
        assert_eq!(
            live.entry_url("/x.glb?session=OTHER"),
            "https://tile.googleapis.com/x.glb?key=KEY1&session=SESH"
        );
        assert_eq!(
            live.entry_url("/x.glb?a=1&session=OTHER&b=2"),
            "https://tile.googleapis.com/x.glb?a=1&b=2&key=KEY1&session=SESH"
        );
    }

    /// A stand-in for Google P3DT over plain HTTP: every root request opens a
    /// new session and ends the previous one; a file answers 200 under the
    /// live session and Google's `400 INVALID_ARGUMENT` under any other.
    struct FakeP3dt {
        url: String,
        roots: Arc<std::sync::atomic::AtomicUsize>,
        live: Arc<std::sync::Mutex<String>>,
        root_status: Arc<std::sync::atomic::AtomicU16>,
        refused: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl FakeP3dt {
        fn start() -> Self {
            use std::io::{BufRead, BufReader, Write};
            use std::sync::atomic::Ordering;
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let roots = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let live = Arc::new(std::sync::Mutex::new(String::new()));
            let root_status = Arc::new(std::sync::atomic::AtomicU16::new(200));
            let refused = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (r, l, st, rf) = (
                roots.clone(),
                live.clone(),
                root_status.clone(),
                refused.clone(),
            );
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { continue };
                    let (r, l, st, rf) = (r.clone(), l.clone(), st.clone(), rf.clone());
                    std::thread::spawn(move || {
                        let mut line = String::new();
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        reader.read_line(&mut line).unwrap();
                        loop {
                            let mut header = String::new();
                            reader.read_line(&mut header).unwrap();
                            if header == "\r\n" || header.is_empty() {
                                break;
                            }
                        }
                        let target = line.split(' ').nth(1).unwrap_or("/").to_string();
                        let session = extract_session_param(&target);
                        let (status, body) = if target.starts_with("/tiles/v1/3dtiles/root.json") {
                            let status = st.load(Ordering::SeqCst);
                            if status == 200 {
                                let n = r.fetch_add(1, Ordering::SeqCst) + 1;
                                let token = format!("S{n}");
                                *l.lock().unwrap() = token.clone();
                                (
                                    200,
                                    format!(
                                        r#"{{"asset":{{"version":"1.0"}},"geometricError":1e4,"root":{{"boundingVolume":{{"sphere":[0,0,0,1]}},"geometricError":1e4,"children":[{{"boundingVolume":{{"sphere":[0,0,0,1]}},"geometricError":1e3,"content":{{"uri":"/v1/3dtiles/datasets/D/files/a.json?session={token}"}}}}]}}}}"#
                                    ),
                                )
                            } else {
                                (status, String::new())
                            }
                        } else if !target.starts_with("/tiles/v1/3dtiles/datasets/") {
                            (404, String::new())
                        } else if session.as_deref() == Some(l.lock().unwrap().as_str()) {
                            (200, "TILE".to_string())
                        } else {
                            rf.fetch_add(1, Ordering::SeqCst);
                            (
                                400,
                                r#"{"error":{"code":400,"status":"INVALID_ARGUMENT"}}"#.to_string(),
                            )
                        };
                        let _ = write!(
                            stream,
                            "HTTP/1.1 {status} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        );
                    });
                }
            });
            Self {
                url,
                roots,
                live,
                root_status,
                refused,
            }
        }

        fn files_answered_400(&self) -> usize {
            self.refused.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn roots(&self) -> usize {
            self.roots.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// Google ends the session (its lifetime ran out).
        fn expire(&self) {
            *self.live.lock().unwrap() = "expired".into();
        }

        /// A keyless live source mounted under `/tiles`, its session opened.
        fn open(&self) -> (Arc<LiveSession>, TilesetSource) {
            let live = Arc::new(LiveSession::new(
                &format!("{}/tiles/v1/3dtiles/root.json", self.url),
                None,
                Some(&format!("{}/tiles", self.url)),
                BudgetCounter::new(0, None),
            ));
            let source = TilesetSource::Live(live.clone());
            let root = bevy::tasks::block_on(source.read_entry(&live.root)).unwrap();
            let tileset = crate::schema::parse_tileset(&root).unwrap();
            live.set_session(session_of(&tileset).unwrap());
            (live, source)
        }
    }

    /// An expired session renews once and the request retries under the new
    /// one — including a URI that embeds the expired session.
    #[test]
    fn an_expired_session_renews_and_the_request_retries() {
        let google = FakeP3dt::start();
        let (live, source) = google.open();
        let embedded = "/v1/3dtiles/datasets/D/files/a.json?session=S1";
        assert_eq!(
            bevy::tasks::block_on(source.read_entry(embedded)).unwrap(),
            b"TILE"
        );
        assert_eq!(google.roots(), 1);

        google.expire();
        assert_eq!(
            bevy::tasks::block_on(source.read_entry(embedded)).unwrap(),
            b"TILE"
        );
        assert_eq!(google.roots(), 2, "one renewal");
        assert_eq!(
            live.budget().used(),
            2,
            "the renewal is a billed root request"
        );
        assert!(live.entry_url(embedded).ends_with("session=S2"));
        // Under the renewed session: no further root request.
        let plain = "/v1/3dtiles/datasets/D/files/b.glb";
        assert_eq!(
            bevy::tasks::block_on(source.read_entry(plain)).unwrap(),
            b"TILE"
        );
        assert_eq!(google.roots(), 2);
    }

    /// Requests that fail together under one expired session share one renewal.
    #[test]
    fn concurrent_failures_share_one_renewal() {
        let google = FakeP3dt::start();
        let (_live, source) = google.open();
        let source = Arc::new(source);
        google.expire();
        let threads: Vec<_> = (0..12)
            .map(|i| {
                let source = source.clone();
                std::thread::spawn(move || {
                    bevy::tasks::block_on(
                        source.read_entry(&format!("/v1/3dtiles/datasets/D/files/{i}.glb")),
                    )
                })
            })
            .collect();
        for thread in threads {
            assert_eq!(thread.join().unwrap().unwrap(), b"TILE");
        }
        assert_eq!(google.roots(), 2, "one renewal for all twelve");
    }

    /// A request cancelled while it waits for another request's renewal
    /// reports the cancellation, not the 400 it got before.
    #[test]
    fn a_request_cancelled_while_waiting_reports_the_cancellation() {
        let google = FakeP3dt::start();
        let (live, source) = google.open();
        google.expire();
        live.session.lock().unwrap().renewing = true; // another request is renewing
        let abort = AbortHandle::new();
        // Cancel after the request has had its 400 and is waiting.
        let later = abort.clone();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(300));
            later.trigger();
        });
        let res = bevy::tasks::block_on(
            source.read_entry_cached("/v1/3dtiles/datasets/D/files/a.glb", Some(&abort)),
        );
        assert!(matches!(res, Err(FetchError::Aborted)), "{res:?}");
        assert_eq!(google.roots(), 1, "no renewal of its own");
        assert_eq!(google.files_answered_400(), 1, "it got the 400 first");
    }

    /// A failed renewal returns the request's own 400, and a 404 or a request
    /// with no session never renews.
    #[test]
    fn renewal_is_bounded() {
        let google = FakeP3dt::start();
        let (_live, source) = google.open();
        google.expire();
        google
            .root_status
            .store(503, std::sync::atomic::Ordering::SeqCst);
        let res = bevy::tasks::block_on(source.read_entry("/v1/3dtiles/datasets/D/files/a.glb"));
        assert_eq!(res.unwrap_err().status(), Some(400));
        assert_eq!(google.roots(), 1);

        google
            .root_status
            .store(200, std::sync::atomic::Ordering::SeqCst);
        let res = bevy::tasks::block_on(source.read_entry("/v1/3dtiles/elsewhere"));
        assert_eq!(res.unwrap_err().status(), Some(404));
        assert_eq!(google.roots(), 1);

        let sessionless = LiveSession::new(
            &format!("{}/tiles/v1/3dtiles/root.json", google.url),
            None,
            Some(&format!("{}/tiles", google.url)),
            BudgetCounter::new(0, None),
        );
        let res = bevy::tasks::block_on(
            TilesetSource::Live(Arc::new(sessionless))
                .read_entry("/v1/3dtiles/datasets/D/files/a.glb"),
        );
        assert_eq!(res.unwrap_err().status(), Some(400));
        assert_eq!(google.roots(), 1);
    }

    /// A forwarder that holds the key: no `key` param leaves the client, and
    /// absolute-path URIs resolve under the forwarder's mount, not its host.
    #[test]
    fn keyless_session_resolves_under_the_forwarder_mount() {
        let live = LiveSession::new(
            "https://content.example/earth/tiles/v1/3dtiles/root.json",
            None,
            Some("https://content.example/earth/tiles/"),
            BudgetCounter::new(0, None),
        );
        assert_eq!(
            live.entry_url("https://content.example/earth/tiles/v1/3dtiles/root.json"),
            "https://content.example/earth/tiles/v1/3dtiles/root.json"
        );
        assert_eq!(
            live.entry_url("/v1/3dtiles/datasets/a/files/b.json"),
            "https://content.example/earth/tiles/v1/3dtiles/datasets/a/files/b.json"
        );
        live.set_session("SESH".into());
        assert_eq!(
            live.entry_url("/v1/3dtiles/datasets/a/files/c.glb"),
            "https://content.example/earth/tiles/v1/3dtiles/datasets/a/files/c.glb?session=SESH"
        );
    }

    #[test]
    fn budget_counter_hard_stops_at_cap() {
        let b = BudgetCounter::new(3, None);
        assert_eq!(b.try_acquire(), Ok(1));
        assert_eq!(b.try_acquire(), Ok(2));
        assert_eq!(b.try_acquire(), Ok(3));
        assert!(b.exhausted());
        assert_eq!(b.try_acquire(), Err(3));
        assert_eq!(b.used(), 3);
        // cap 0 = unlimited (provider default), never exhausts.
        let unlimited = BudgetCounter::new(0, None);
        for _ in 0..100 {
            assert!(unlimited.try_acquire().is_ok());
        }
        assert!(!unlimited.exhausted());
    }

    /// The CAS-bypass guard (Google ToS): a Live source never produces a cache
    /// key, and a budget-exhausted source refuses a session-OPENING request
    /// outright (no session adopted yet ⇒ the request would be billable).
    #[test]
    fn live_source_bypasses_cas_and_enforces_budget() {
        let live = Arc::new(LiveSession::new(
            "https://tile.googleapis.com/v1/3dtiles/root.json",
            Some("K".into()),
            None,
            BudgetCounter::new(1, None),
        ));
        let source = TilesetSource::Live(live.clone());
        assert!(source.entry_cache_key("anything.glb").is_none());
        live.budget().try_acquire().unwrap(); // burn the budget
        let res = bevy::tasks::block_on(source.read_entry("x.glb"));
        assert!(
            matches!(res, Err(FetchError::BudgetExhausted(1))),
            "{res:?}"
        );
    }

    /// The budget charges the billable unit only: a URL that carries a
    /// `session` token is unmetered by Google, so an exhausted budget must
    /// not block it. The charge decision is `has_session_param(entry_url)`.
    #[test]
    fn exhausted_budget_spares_sessioned_requests() {
        assert!(!has_session_param(
            "https://tile.googleapis.com/v1/3dtiles/root.json?key=K"
        ));
        assert!(has_session_param(
            "https://tile.googleapis.com/x.glb?key=K&session=S"
        ));
        assert!(has_session_param("https://t/x.json?session=S&key=K"));
        // `session=` in the path is not a token.
        assert!(!has_session_param("https://t/session=fake/x.glb"));

        let live = Arc::new(LiveSession::new(
            "https://tile.googleapis.com/v1/3dtiles/root.json",
            Some("K".into()),
            None,
            BudgetCounter::new(1, None),
        ));
        live.budget().try_acquire().unwrap(); // burn the budget
        assert!(live.budget().exhausted());
        live.set_session("S".into());
        // Every entry now resolves sessioned ⇒ exempt from the charge.
        assert!(has_session_param(&live.entry_url("x.glb")));
        assert!(has_session_param(&live.entry_url("/v1/3dtiles/sub.json")));
    }

    #[test]
    fn utc_date_is_iso_shaped() {
        let d = utc_date();
        assert_eq!(d.len(), 10, "{d}");
        assert_eq!(d.as_bytes()[4], b'-');
        assert_eq!(d.as_bytes()[7], b'-');
        assert!(d.starts_with("20"), "{d}");
    }

    #[test]
    fn mem_source_range_and_suffix() {
        let src = ByteSource::Mem(Arc::new((0u8..=99).collect()));
        let bytes = bevy::tasks::block_on(src.read(10, 5)).unwrap();
        assert_eq!(bytes, vec![10, 11, 12, 13, 14]);
        let (tail, total) = bevy::tasks::block_on(src.read_suffix(3)).unwrap();
        assert_eq!(total, 100);
        assert_eq!(tail, vec![97, 98, 99]);
        assert!(bevy::tasks::block_on(src.read(99, 2)).is_err());
    }
}
