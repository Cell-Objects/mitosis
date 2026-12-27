use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Debug;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt as _;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use cellobjects_engine_wire::conn::Error;
use cellobjects_engine_wire::conn::Owner;
use cellobjects_engine_wire::v1;
use cellobjects_engine_wire::v1::from_engine::Msg as FromMsg;
use cellobjects_engine_wire::v1::stream_data::Payload;
use cellobjects_engine_wire::v1::stream_frame::Frame;
use cellobjects_engine_wire::v1::to_engine::Msg as ToMsg;
use prost::Message as _;
use tracing::field::Field;
use tracing::field::Visit;
use tracing::Subscriber;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::Context;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::Layer;

const CATEGORIES: &[&str] = &[
    "engine", "actor", "core", "ingress", "peer", "egress", "bucket", "replica", "nodelog",
    "fleet", "capture", "cell", "js", "ws", "node",
];

const TARGET: &str = "cotrace";

const MAX_STRING: usize = 1024;
const MAX_ITEMS: usize = 32;
const MAX_DEPTH: usize = 12;
const BYTES_HEAD: usize = 256;

#[derive(Debug, PartialEq)]
pub struct Settings {
    pub categories: Vec<&'static str>,
    pub unknown: Vec<String>,
    pub file: Option<String>,
    pub process: String,
    pub max_bytes: u64,
    pub asked: Vec<&'static str>,
}

const DEFAULT_MAX_MB: u64 = 256;
const KEEP: u32 = 4;
const QUEUE_LINES: usize = 16 << 10;

pub fn settings(get: impl Fn(&str) -> Option<String>) -> Option<Settings> {
    let mut categories: Vec<&'static str> = Vec::new();
    let mut unknown = Vec::new();
    let file = get("CELLOBJECTS_TRACE_FILE").filter(|file| !file.trim().is_empty());
    let mut list = get("CELLOBJECTS_TRACE").unwrap_or_default();
    if list.trim().is_empty() && file.is_some()
        || matches!(list.trim().to_ascii_lowercase().as_str(), "steps" | "on")
    {
        categories = CATEGORIES.to_vec();
        list.clear();
    }
    for name in list
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        match name.to_ascii_lowercase().as_str() {
            "0" | "off" | "false" | "no" => {}
            "1" | "all" | "true" | "yes" => categories = CATEGORIES.to_vec(),
            lower => match CATEGORIES.iter().find(|known| **known == lower) {
                Some(known) if !categories.contains(known) => categories.push(known),
                Some(_) => {}
                None => unknown.push(name.to_string()),
            },
        }
    }
    if categories.is_empty() {
        return None;
    }
    let asked = if list.trim().is_empty() {
        Vec::new()
    } else {
        categories.clone()
    };
    let process = get("CELLOBJECTS_TRACE_PROCESS")
        .filter(|process| !process.trim().is_empty())
        .unwrap_or_else(|| format!("engine:pid-{}", std::process::id()));
    let max_mb = get("CELLOBJECTS_TRACE_MAX_MB")
        .and_then(|mb| mb.trim().parse::<u64>().ok())
        .filter(|mb| *mb > 0)
        .unwrap_or(DEFAULT_MAX_MB);
    Some(Settings {
        categories,
        unknown,
        file,
        process,
        max_bytes: max_mb << 20,
        asked,
    })
}

static ASKED: OnceLock<Vec<&'static str>> = OnceLock::new();

fn asked(category: &str) -> bool {
    ASKED.get().is_some_and(|asked| asked.contains(&category))
}

struct Sink {
    queue: std::sync::mpsc::SyncSender<String>,
    pending: Mutex<Option<(std::sync::mpsc::Receiver<String>, Out)>>,
    writing: std::sync::atomic::AtomicBool,
    dropped: std::sync::atomic::AtomicU64,
    process: String,
    started: Instant,
}

enum Out {
    Stderr,
    File(Rotating),
}

struct Rotating {
    path: String,
    limit: u64,
    file: Option<std::io::BufWriter<std::fs::File>>,
    size: u64,
    lost: u64,
}

impl Rotating {
    fn open(&mut self) -> bool {
        if self.file.is_some() {
            return true;
        }
        if let Some(dir) = std::path::Path::new(&self.path).parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        let Ok(file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&self.path)
        else {
            return false;
        };
        self.size = file.metadata().map(|meta| meta.len()).unwrap_or(0);
        self.file = Some(std::io::BufWriter::with_capacity(64 << 10, file));
        true
    }

    fn rotate(&mut self) {
        if let Some(mut file) = self.file.take() {
            let _ = file.flush();
        }
        let _ = std::fs::remove_file(format!("{}.{}", self.path, KEEP - 1));
        for i in (1..KEEP - 1).rev() {
            let _ = std::fs::rename(format!("{}.{i}", self.path), format!("{}.{}", self.path, i + 1));
        }
        let _ = std::fs::rename(&self.path, format!("{}.1", self.path));
    }

    fn write(&mut self, line: &str) {
        let len = line.len() as u64;
        if self.file.is_some() && self.size > 0 && self.size + len > self.limit {
            self.rotate();
        }
        if !self.open() {
            self.lost += len;
            return;
        }
        let file = self.file.as_mut().expect("opened");
        if file.write_all(line.as_bytes()).is_err() {
            self.lost += len;
            self.file = None;
            return;
        }
        self.size += len;
    }

    fn flush(&mut self) {
        if let Some(file) = self.file.as_mut() {
            if file.flush().is_err() {
                self.file = None;
            }
        }
    }
}

impl Out {
    fn write(&mut self, line: &str) {
        match self {
            Out::Stderr => {
                let _ = std::io::stderr().write_all(line.as_bytes());
            }
            Out::File(file) => file.write(line),
        }
    }

    fn flush(&mut self) {
        if let Out::File(file) = self {
            file.flush();
        }
    }

    fn take_lost(&mut self) -> u64 {
        match self {
            Out::File(file) => std::mem::take(&mut file.lost),
            Out::Stderr => 0,
        }
    }
}

fn writer(receiver: std::sync::mpsc::Receiver<String>, mut out: Out) {
    use std::sync::atomic::Ordering;
    while let Ok(line) = receiver.recv() {
        out.write(&line);
        while let Ok(line) = receiver.try_recv() {
            out.write(&line);
        }
        let dropped = SINK.get().map_or(0, |sink| sink.dropped.swap(0, Ordering::Relaxed));
        let lost = out.take_lost();
        if dropped > 0 || lost > 0 {
            if let Some(line) = build_line(
                "trace",
                "trace.dropped",
                &[
                    ("dropped".to_string(), J::Num(dropped.to_string())),
                    ("lost_bytes".to_string(), J::Num(lost.to_string())),
                ],
            ) {
                out.write(&line);
            }
        }
        out.flush();
    }
}

static SINK: OnceLock<Sink> = OnceLock::new();

struct OneLine<W>(W);

impl<W: Write> Write for OneLine<W> {
    fn write(&mut self, record: &[u8]) -> std::io::Result<usize> {
        let text = record.strip_suffix(b"\n").unwrap_or(record);
        let mut line = text.split(|byte| *byte == b'\n').collect::<Vec<_>>().join(&br"\n"[..]);
        line.push(b'\n');
        self.0.write_all(&line)?;
        Ok(record.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

pub fn init() {
    let log = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"))
        .add_directive(format!("{TARGET}=off").parse().expect("a valid directive"));
    let fmt = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(|| OneLine(std::io::stderr()))
        .with_filter(log);
    let traced = settings(|name| std::env::var(name).ok()).map(|settings| {
        let mut targets = Targets::new();
        for category in &settings.categories {
            targets = targets.with_target(format!("{TARGET}::{category}"), LevelFilter::TRACE);
        }
        let sink = open(&settings);
        let _ = SINK.set(sink);
        let _ = ASKED.set(settings.asked.clone());
        start_line(&settings);
        if settings.categories.contains(&"engine") {
            cellobjects_engine_wire::conn::set_tracer(wire);
        }
        TraceLayer.with_filter(targets)
    });
    tracing_subscriber::registry().with(fmt).with(traced).init();
}

fn open(settings: &Settings) -> Sink {
    let out = match &settings.file {
        Some(path) => Out::File(Rotating {
            path: path.clone(),
            limit: (settings.max_bytes / u64::from(KEEP)).max(64 << 10),
            file: None,
            size: 0,
            lost: 0,
        }),
        None => Out::Stderr,
    };
    let (queue, receiver) = std::sync::mpsc::sync_channel(QUEUE_LINES);
    Sink {
        queue,
        pending: Mutex::new(Some((receiver, out))),
        writing: std::sync::atomic::AtomicBool::new(false),
        dropped: std::sync::atomic::AtomicU64::new(0),
        process: settings.process.clone(),
        started: Instant::now(),
    }
}

fn start_writer(sink: &Sink) {
    use std::sync::atomic::Ordering;
    if sink.writing.load(Ordering::Relaxed) || std::thread::current().name() == Some("main") {
        return;
    }
    let Some((receiver, out)) = sink
        .pending
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take()
    else {
        return;
    };
    sink.writing.store(true, Ordering::Relaxed);
    let _ = std::thread::Builder::new()
        .name("cotrace-writer".to_string())
        .spawn(move || writer(receiver, out));
}

fn start_line(settings: &Settings) {
    let categories = J::Arr(
        settings
            .categories
            .iter()
            .map(|c| J::Str(c.to_string()))
            .collect(),
    );
    let unknown = J::Arr(settings.unknown.iter().map(|c| J::Str(c.clone())).collect());
    let mut fields = vec![("categories".to_string(), categories)];
    if !settings.unknown.is_empty() {
        fields.push(("unknown".to_string(), unknown));
    }
    write_line("trace", "trace.start", fields);
}

fn write_line(category: &str, event: &str, fields: Vec<(String, J)>) {
    let Some(sink) = SINK.get() else { return };
    let Some(line) = build_line(category, event, &fields) else {
        return;
    };
    if let Err(std::sync::mpsc::TrySendError::Full(_)) = sink.queue.try_send(line) {
        sink.dropped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    start_writer(sink);
}

fn build_line(category: &str, event: &str, fields: &[(String, J)]) -> Option<String> {
    let sink = SINK.get()?;
    let mut line = String::with_capacity(256);
    line.push('{');
    let mut first = true;
    let mut key = |line: &mut String, name: &str| {
        if !std::mem::take(&mut first) {
            line.push(',');
        }
        escape(line, name);
        line.push(':');
    };
    key(&mut line, "t");
    escape(&mut line, &wall(SystemTime::now()));
    key(&mut line, "mono_ns");
    line.push_str(&sink.started.elapsed().as_nanos().to_string());
    key(&mut line, "proc");
    escape(&mut line, &sink.process);
    key(&mut line, "cat");
    escape(&mut line, category);
    key(&mut line, "ev");
    escape(&mut line, event);
    for (name, value) in fields {
        key(&mut line, name);
        value.write(&mut line);
    }
    line.push_str("}\n");
    Some(line)
}

struct TraceLayer;

impl<S: Subscriber> Layer<S> for TraceLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let target = event.metadata().target();
        let category = target
            .strip_prefix(TARGET)
            .and_then(|rest| rest.strip_prefix("::"))
            .unwrap_or("engine");
        let mut fields = Fields(Vec::new(), !asked(category));
        event.record(&mut fields);
        let (event, fields) = shape(fields.0);
        #[cfg(target_os = "linux")]
        let fields = match event.as_str() {
            "sql.slow_call"
            | "sql.transaction.executed"
            | "sql.transaction_stack"
            | "sql.cursor_start_stack"
            | "sql.selected_cursor_start"
            | "console.emitted"
            | "isolate.turn.completed"
            | "capture.timing" => {
                let tid = unsafe { libc::gettid() };
                let mut fields = fields;
                fields.push(("tid".to_owned(), J::Num(tid.to_string())));
                fields
            }
            _ => fields,
        };
        write_line(category, &event, fields);
    }
}

enum Raw {
    U(u64),
    I(i64),
    F(f64),
    B(bool),
    S(String),
    D(String),
}

#[derive(Default)]
struct Fields(Vec<(&'static str, Raw)>, bool);

impl Fields {
    fn skipped(&self, field: &Field) -> bool {
        self.1 && matches!(field.name(), "input" | "output" | "msg" | "in" | "out")
    }
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if !self.skipped(field) {
            self.0.push((field.name(), Raw::D(format!("{value:?}"))));
        }
    }
    fn record_str(&mut self, field: &Field, value: &str) {
        if !self.skipped(field) {
            self.0.push((field.name(), Raw::S(value.to_string())));
        }
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.0.push((field.name(), Raw::U(value)));
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.0.push((field.name(), Raw::I(value)));
    }
    fn record_u128(&mut self, field: &Field, value: u128) {
        match u64::try_from(value) {
            Ok(value) => self.0.push((field.name(), Raw::U(value))),
            Err(_) => self.0.push((field.name(), Raw::D(value.to_string()))),
        }
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.0.push((field.name(), Raw::F(value)));
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.0.push((field.name(), Raw::B(value)));
    }
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.0.push((field.name(), Raw::S(value.to_string())));
    }
}

const CORRELATION: &[&str] = &[
    "span",
    "parent",
    "cell",
    "epoch",
    "req_id",
    "op",
    "stream",
    "peer",
    "generation",
];
const TEXT_KEYS: &[&str] = &["span", "parent", "cell", "peer", "outcome", "err"];

fn shape(raw: Vec<(&'static str, Raw)>) -> (String, Vec<(String, J)>) {
    let mut event = String::new();
    let mut by_name: HashMap<&str, J> = HashMap::new();
    let mut rest = Vec::new();
    let (mut input, mut output) = (None, None);
    for (name, value) in raw {
        if name == "ev" {
            event = match value {
                Raw::S(text) | Raw::D(text) => text,
                _ => String::new(),
            };
            continue;
        }
        if name == "message" {
            if let Raw::S(text) | Raw::D(text) = &value {
                if !text.is_empty() {
                    rest.push(("message".to_string(), J::Str(cut(&redact_text(text)))));
                }
            }
            continue;
        }
        let value = convert(name, value);
        match name {
            "input" | "in" => input = Some(value),
            "output" | "out" => output = Some(value),
            "dur_ms" => {
                by_name.insert(name, value);
            }
            name if CORRELATION.contains(&name) || TEXT_KEYS.contains(&name) => {
                if !value.is_empty() {
                    by_name.insert(name, value);
                }
            }
            name => rest.push((name.to_string(), value)),
        }
    }
    let mut fields = Vec::with_capacity(by_name.len() + rest.len() + 2);
    for name in CORRELATION.iter().chain(&["dur_ms", "outcome", "err"]) {
        if let Some(value) = by_name.remove(name) {
            fields.push((name.to_string(), value));
        }
    }
    fields.extend(rest);
    fields.extend(input.map(|value| ("in".to_string(), value)));
    fields.extend(output.map(|value| ("out".to_string(), value)));
    (event, fields)
}

fn convert(name: &str, value: Raw) -> J {
    if secret_name(name) {
        return match value {
            Raw::S(text) | Raw::D(text) => redacted_len(text.len()),
            _ => J::Str("[redacted]".to_string()),
        };
    }
    let numeric = matches!(name, "epoch" | "req_id" | "op" | "stream" | "generation");
    match value {
        Raw::U(n) => J::Num(n.to_string()),
        Raw::I(n) => J::Num(n.to_string()),
        Raw::B(b) => J::Bool(b),
        Raw::F(f) if name == "dur_ms" => number((f * 1000.0).round() / 1000.0),
        Raw::F(f) => number(f),
        Raw::S(text) | Raw::D(text) if numeric => match text.parse::<u64>() {
            Ok(n) => J::Num(n.to_string()),
            Err(_) => J::Str(cut(&text)),
        },
        Raw::S(text) | Raw::D(text) if TEXT_KEYS.contains(&name) => {
            J::Str(cut(&redact_text(&text)))
        }
        Raw::S(text) if !matches!(name, "msg" | "input" | "output" | "in" | "out") => {
            J::Str(cut(&redact_text(&text)))
        }
        Raw::S(text) | Raw::D(text) => structured(&text),
    }
}

fn number(f: f64) -> J {
    if f.is_finite() {
        J::Num(format!("{f}"))
    } else {
        J::Str(format!("{f}"))
    }
}

fn structured(text: &str) -> J {
    let mut parser = Parser {
        s: text.as_bytes(),
        at: 0,
    };
    let parsed = parser.value(0).and_then(|value| {
        parser.space();
        (parser.at == parser.s.len()).then_some(value)
    });
    match parsed {
        Some(mut value) => {
            redact(&mut value);
            finish(value, 0)
        }
        None => J::Str(cut(&redact_text(text))),
    }
}

#[derive(Clone, Debug, PartialEq)]
enum J {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<J>),
    Obj(Vec<(String, J)>),
    OneOf(String, Box<J>),
}

impl J {
    fn is_empty(&self) -> bool {
        match self {
            J::Null => true,
            J::Str(text) => text.is_empty(),
            J::Num(text) => text == "0",
            _ => false,
        }
    }

    fn write(&self, out: &mut String) {
        match self {
            J::Null => out.push_str("null"),
            J::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            J::Num(n) => out.push_str(n),
            J::Str(s) => escape(out, s),
            J::Arr(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write(out);
                }
                out.push(']');
            }
            J::Obj(fields) => {
                out.push('{');
                for (i, (key, value)) in fields.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    escape(out, key);
                    out.push(':');
                    value.write(out);
                }
                out.push('}');
            }
            J::OneOf(name, value) => {
                out.push('{');
                escape(out, name);
                out.push(':');
                value.write(out);
                out.push('}');
            }
        }
    }
}

fn escape(out: &mut String, text: &str) {
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 || c == '\u{7f}' => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn cut(text: &str) -> String {
    if text.len() <= MAX_STRING {
        return text.to_string();
    }
    let mut end = MAX_STRING;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…(+{} bytes)", &text[..end], text.len() - end)
}

fn bytes_value(bytes: &[u8]) -> J {
    let mut fields = vec![("len".to_string(), J::Num(bytes.len().to_string()))];
    if bytes.is_empty() {
        return J::Obj(fields);
    }
    let head = &bytes[..bytes.len().min(BYTES_HEAD)];
    let text = match std::str::from_utf8(head) {
        Ok(text) => text.to_string(),
        Err(error) if error.error_len().is_none() => {
            String::from_utf8_lossy(&head[..error.valid_up_to()]).into_owned()
        }
        Err(_) => head.escape_ascii().to_string(),
    };
    fields.push(("head".to_string(), J::Str(text)));
    if bytes.len() > BYTES_HEAD {
        let digest = sha256(bytes);
        let hex: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
        fields.push(("sha256".to_string(), J::Str(hex)));
    }
    J::Obj(fields)
}

fn finish(value: J, depth: usize) -> J {
    if depth >= MAX_DEPTH && matches!(value, J::Arr(_) | J::Obj(_) | J::OneOf(..)) {
        return J::Str("…".to_string());
    }
    match value {
        J::Str(text) => J::Str(cut(&redact_text(&text))),
        J::Arr(items) => {
            let more = items.len().saturating_sub(MAX_ITEMS);
            let mut kept: Vec<J> = items
                .into_iter()
                .take(MAX_ITEMS)
                .map(|item| finish(item, depth + 1))
                .collect();
            if more > 0 {
                kept.push(J::Str(format!("…(+{more} more)")));
            }
            J::Arr(kept)
        }
        J::Obj(fields) => J::Obj(
            fields
                .into_iter()
                .map(|(key, value)| {
                    let key = match key.strip_prefix('\u{1}') {
                        Some(name) => name.to_string(),
                        None => key,
                    };
                    (key, finish(value, depth + 1))
                })
                .collect(),
        ),
        J::OneOf(name, value) => J::OneOf(name, Box::new(finish(*value, depth + 1))),
        other => other,
    }
}

const SECRET_WORDS: &[&str] = &[
    "secret",
    "token",
    "password",
    "passwd",
    "authorization",
    "cookie",
    "signature",
    "credential",
    "hmac",
    "apikey",
    "accesskey",
    "privatekey",
    "signingkey",
    "sessionkey",
    "keyid",
    "peerkey",
    "fleetkey",
    "masterkey",
    "encryptionkey",
    "clientkey",
    "peerauth",
];

const SECRET_TYPES: &[(&str, &[&str])] = &[("R2RemoteBucket", &["endpoint", "bucket", "region"])];

fn normalized(name: &str) -> String {
    name.chars()
        .filter(|c| !matches!(c, '_' | '-' | '.' | ' '))
        .flat_map(char::to_lowercase)
        .collect()
}

fn secret_name(name: &str) -> bool {
    let name = normalized(name);
    SECRET_WORDS.iter().any(|word| name.contains(word))
}

fn redacted_len(len: usize) -> J {
    J::Str(format!("[redacted {len} bytes]"))
}

fn redacted(value: &J) -> J {
    match value {
        J::Str(text) if text.starts_with("[redacted") => value.clone(),
        J::Str(text) => redacted_len(text.len()),
        J::Obj(fields) if fields.first().is_some_and(|(key, _)| key == "len") => {
            match &fields[0].1 {
                J::Num(len) => J::Str(format!("[redacted {len} bytes]")),
                _ => J::Str("[redacted]".to_string()),
            }
        }
        J::Null => J::Null,
        _ => J::Str("[redacted]".to_string()),
    }
}

fn redact(value: &mut J) {
    match value {
        J::Obj(fields) => {
            let pair = fields.iter().any(|(key, value)| {
                key == "name" && matches!(value, J::Str(name) if secret_name(name))
            });
            for (key, value) in fields.iter_mut() {
                if secret_name(key) || (pair && key == "value") {
                    *value = redacted(value);
                } else if key == "vars" {
                    redact_all(value);
                } else {
                    redact(value);
                }
            }
        }
        J::OneOf(name, inner) => {
            if secret_name(name) {
                **inner = redacted(inner);
            } else {
                redact(inner);
            }
        }
        J::Arr(items) => {
            if items.len() == 2 && matches!(&items[0], J::Str(name) if secret_name(name)) {
                items[1] = redacted(&items[1]);
            }
            for item in items.iter_mut() {
                redact(item);
            }
        }
        _ => {}
    }
}

fn redact_all(value: &mut J) {
    match value {
        J::Arr(items) => {
            for item in items {
                match item {
                    J::Obj(fields) => {
                        for (key, value) in fields.iter_mut() {
                            if key != "name" {
                                *value = redacted(value);
                            }
                        }
                    }
                    J::Arr(pair) if pair.len() == 2 => pair[1] = redacted(&pair[1]),
                    other => *other = redacted(other),
                }
            }
        }
        J::Obj(fields) => {
            for (_, value) in fields.iter_mut() {
                *value = redacted(value);
            }
        }
        other => *other = redacted(other),
    }
}

fn sites_only(text: &str) -> Cow<'_, str> {
    let plain = with_plain_slashes(text);
    let text = &*plain;
    if !text.contains("//") && !text.contains(['?', '#']) {
        return plain;
    }
    let bytes = text.as_bytes();
    let one = !text.contains(char::is_whitespace)
        && (text.starts_with('/') || text.find([':', '"']).is_some_and(|at| text[at..].starts_with("://")));
    let ends = |at: usize| match bytes[at] {
        b'<' | b'>' => !one,
        b'"' => !one && (at == 0 || bytes[at - 1] != b'\\'),
        byte => byte.is_ascii_whitespace(),
    };
    let mut out = String::with_capacity(text.len());
    let mut from = 0;
    while from < text.len() {
        let end = (from..text.len()).find(|at| ends(*at)).unwrap_or(text.len());
        site(&text[from..end], &mut out);
        from = (end + 1).min(text.len());
        out.push_str(&text[end..from]);
    }
    Cow::Owned(out)
}

fn with_plain_slashes(text: &str) -> Cow<'_, str> {
    let Some((before, last)) = text.rsplit_once('/').filter(|_| text.contains(":\\")) else {
        return Cow::Borrowed(text);
    };
    let mut out = String::with_capacity(text.len());
    for part in before.split('/') {
        out.push_str(part.trim_end_matches('\\'));
        out.push('/');
    }
    out.push_str(last);
    Cow::Owned(out)
}

const BEHIND_AN_ADDRESS: &[char] = &[')', '}', '|', ',', '.', ';', ':', '!', '"', '\'', '`', '\\', '…'];

fn site(word: &str, out: &mut String) {
    let query = word.find('?').unwrap_or(word.len());
    let path = path_start(word);
    let slashes = path
        .filter(|at| word[*at..].starts_with("//"))
        .or_else(|| word[..query].find("://").map(|at| at + 1));
    let Some(from) = slashes.map(|at| at + "//".len()) else {
        return without_site(word, path.is_some(), out);
    };
    out.push_str(&word[..from]);
    if word[..from].ends_with("file://") && word[from..].starts_with('/') {
        return without_site(&word[from..], true, out);
    }
    let address = word[from..].trim_end_matches(BEHIND_AN_ADDRESS);
    let host = &address[..address.find(['/', '?', '#']).unwrap_or(address.len())];
    let port_is_number = |at: usize| host[at + 1..].parse::<u16>().is_ok();
    let (hidden, shown) = match host.rfind('@') {
        Some(at) => ("[redacted]", &host[at..]),
        None if host.ends_with(']') || host.rfind(':').is_none_or(port_is_number) => ("", host),
        None => ("[redacted]", ""),
    };
    out.push_str(hidden);
    out.push_str(shown);
    out.push_str(&word[from + address.len()..]);
}

fn path_start(word: &str) -> Option<usize> {
    let at = word.find(['/', '?', '#']).filter(|at| word[*at..].starts_with('/'))?;
    let before = ['\'', '"', '`', '(', '[', '{', '=', ',', ':'];
    (at == 0 || word[..at].ends_with(before)).then_some(at)
}

fn without_site(word: &str, is_path: bool, out: &mut String) {
    let from = if is_path {
        word.find(['?', '#'])
    } else {
        word.find('?').filter(|at| word[*at..].contains('=') && !stands_for_a_value(word, *at))
    };
    let from = from.map_or(word.len(), |at| at + 1);
    let mut hidden = word[from..].trim_end_matches(BEHIND_AN_ADDRESS);
    for _ in 0..2 {
        let digits = hidden.trim_end_matches(|c: char| c.is_ascii_digit());
        hidden = digits.strip_suffix(':').filter(|_| digits.len() < hidden.len()).unwrap_or(hidden);
    }
    out.push_str(&word[..from]);
    out.push_str(if hidden.is_empty() { "" } else { "[redacted]" });
    out.push_str(&word[from + hidden.len()..]);
}

fn stands_for_a_value(word: &str, at: usize) -> bool {
    let behind = word[at + 1..].trim_start_matches(|c: char| c.is_ascii_digit());
    word[..at].ends_with('=') && (behind.is_empty() || behind.starts_with([',', ')', ';']))
}

fn redact_text(text: &str) -> String {
    let text = &*sites_only(text);
    let flat = normalized(text);
    if !SECRET_WORDS.iter().chain(&["bearer", "basic"]).any(|word| flat.contains(word)) {
        return text.to_string();
    }
    let s = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut copied = 0;
    let mut i = 0;
    let token = |c: u8| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.');
    while i < s.len() {
        if !token(s[i]) || (i > 0 && token(s[i - 1])) {
            i += 1;
            continue;
        }
        let start = i;
        while i < s.len() && token(s[i]) {
            i += 1;
        }
        let mut name = &text[start..i];
        if ["bearer", "basic"].iter().any(|scheme| name.eq_ignore_ascii_case(scheme)) {
            let from = i + s[i..].iter().take_while(|c| c.is_ascii_whitespace()).count();
            let credential = |c: &&u8| token(**c) || matches!(c, b'~' | b'+' | b'/' | b'=');
            let end = from + s[from..].iter().take_while(credential).count();
            if from == i || end == from {
                continue;
            }
            out.push_str(&text[copied..from]);
            out.push_str("[redacted]");
            name = &text[from..end];
            copied = end;
            i = end;
        }
        if !secret_name(name) {
            continue;
        }
        let quoted_name = start > 0 && s[start - 1] == b'"' && s.get(i) == Some(&b'"');
        let mut j = i;
        while j < s.len() && matches!(s[j], b'"' | b'\\' | b'\'' | b' ') {
            j += 1;
        }
        let separated =
            j < s.len() && (s[j] == b':' || s[j] == b'=' || (quoted_name && s[j] == b','));
        if !separated {
            continue;
        }
        j += 1;
        let mut quoted = false;
        while j < s.len() && matches!(s[j], b'"' | b'\\' | b'\'' | b' ') {
            quoted |= s[j] == b'"';
            j += 1;
        }
        let from = j;
        let begins = |with: &str| s[from..].get(..with.len()).is_some_and(|it| it.eq_ignore_ascii_case(with.as_bytes()));
        let scheme = ["bearer ", "basic "].into_iter().find(|scheme| begins(scheme));
        if let Some(scheme) = scheme {
            j += scheme.len();
        }
        while j < s.len() {
            let c = s[j];
            let stop = if quoted {
                c == b'"' || c == b'\\'
            } else {
                matches!(
                    c,
                    b',' | b'}' | b')' | b']' | b'&' | b';' | b'\n' | b'\t' | b' ' | b'"' | b'\\'
                )
            };
            if stop {
                break;
            }
            j += 1;
        }
        if j > from && text.is_char_boundary(from) && text.is_char_boundary(j) {
            out.push_str(&text[copied..from]);
            out.push_str("[redacted]");
            copied = j;
        }
        i = j;
    }
    out.push_str(&text[copied..]);
    out
}

struct Parser<'a> {
    s: &'a [u8],
    at: usize,
}

impl Parser<'_> {
    fn space(&mut self) {
        while self.at < self.s.len() && self.s[self.at].is_ascii_whitespace() {
            self.at += 1;
        }
    }

    fn peek(&mut self) -> Option<u8> {
        self.space();
        self.s.get(self.at).copied()
    }

    fn eat(&mut self, c: u8) -> bool {
        if self.peek() == Some(c) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn value(&mut self, depth: usize) -> Option<J> {
        if depth > 64 {
            return None;
        }
        match self.peek()? {
            b'"' => {
                self.at += 1;
                self.string(b'"').map(J::Str)
            }
            b'\'' => {
                self.at += 1;
                self.string(b'\'').map(J::Str)
            }
            b'b' if self.s.get(self.at + 1) == Some(&b'"') => {
                self.at += 2;
                self.bytes().map(|bytes| bytes_value(&bytes))
            }
            b'[' => {
                self.at += 1;
                let items = self.items(b']', depth)?;
                Some(byte_list(&items).unwrap_or(J::Arr(items)))
            }
            b'(' => {
                self.at += 1;
                let items = self.items(b')', depth)?;
                Some(if items.is_empty() {
                    J::Null
                } else {
                    J::Arr(items)
                })
            }
            b'{' => {
                self.at += 1;
                self.map(depth)
            }
            b'-' | b'0'..=b'9' => Some(self.number()),
            c if c.is_ascii_alphabetic() || c == b'_' => self.named(depth),
            _ => None,
        }
    }

    fn items(&mut self, close: u8, depth: usize) -> Option<Vec<J>> {
        let mut items = Vec::new();
        if self.eat(close) {
            return Some(items);
        }
        loop {
            items.push(self.value(depth + 1)?);
            if self.eat(b',') {
                if self.eat(close) {
                    return Some(items);
                }
            } else if self.eat(close) {
                return Some(items);
            } else {
                return None;
            }
        }
    }

    fn map(&mut self, depth: usize) -> Option<J> {
        let mut fields = Vec::new();
        if self.eat(b'}') {
            return Some(J::Obj(fields));
        }
        loop {
            let key = match self.value(depth + 1)? {
                J::Str(key) => key,
                other => {
                    let mut text = String::new();
                    other.write(&mut text);
                    text
                }
            };
            if !self.eat(b':') {
                return None;
            }
            let value = self.value(depth + 1)?;
            fields.push((key, value));
            if self.eat(b',') {
                if self.eat(b'}') {
                    return Some(J::Obj(fields));
                }
            } else if self.eat(b'}') {
                return Some(J::Obj(fields));
            } else {
                return None;
            }
        }
    }

    fn ident(&mut self) -> Option<String> {
        self.space();
        let start = self.at;
        if self.s.get(self.at) == Some(&b'r') && self.s.get(self.at + 1) == Some(&b'#') {
            self.at += 2;
        }
        let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
        if !self
            .s
            .get(self.at)
            .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
        {
            self.at = start;
            return None;
        }
        loop {
            while self.at < self.s.len() && word(self.s[self.at]) {
                self.at += 1;
            }
            if self.s[self.at..].starts_with(b"::")
                && self
                    .s
                    .get(self.at + 2)
                    .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'_')
            {
                self.at += 2;
                continue;
            }
            break;
        }
        let text = std::str::from_utf8(&self.s[start..self.at]).ok()?;
        Some(text.strip_prefix("r#").unwrap_or(text).to_string())
    }

    fn named(&mut self, depth: usize) -> Option<J> {
        let name = self.ident()?;
        match name.as_str() {
            "true" => return Some(J::Bool(true)),
            "false" => return Some(J::Bool(false)),
            "None" | "null" => return Some(J::Null),
            _ => {}
        }
        match self.peek() {
            Some(b'{') => {
                self.at += 1;
                self.structure(&name, depth)
            }
            Some(b'(') if name == "Some" => {
                self.at += 1;
                let inner = self.value(depth + 1)?;
                if !self.eat(b')') {
                    return None;
                }
                Some(match inner {
                    J::Obj(mut fields) if fields.len() == 1 && fields[0].0.starts_with('\u{1}') => {
                        let (key, value) = fields.remove(0);
                        J::OneOf(key[1..].to_string(), Box::new(value))
                    }
                    other => unmark(other),
                })
            }
            Some(b'(') => {
                self.at += 1;
                let mut items = self.items(b')', depth)?;
                let value = match items.len() {
                    0 => J::Null,
                    1 => unmark(items.remove(0)),
                    _ => J::Arr(items.into_iter().map(unmark).collect()),
                };
                let last = name.rsplit("::").next().unwrap_or(&name);
                Some(J::Obj(vec![(format!("\u{1}{}", snake(last)), value)]))
            }
            _ => Some(J::Str(name)),
        }
    }

    fn structure(&mut self, name: &str, depth: usize) -> Option<J> {
        let mut fields: Vec<(String, J)> = Vec::new();
        loop {
            if self.eat(b'}') {
                break;
            }
            if self.s[self.at..].starts_with(b"..") {
                self.at += 2;
                if !self.eat(b'}') {
                    return None;
                }
                break;
            }
            let field = self.ident()?;
            if !self.eat(b':') {
                return None;
            }
            match self.value(depth + 1)? {
                J::OneOf(member, value) => fields.push((member, *value)),
                value => fields.push((field, unmark(value))),
            }
            if !self.eat(b',') {
                if !self.eat(b'}') {
                    return None;
                }
                break;
            }
        }
        let short = name.rsplit("::").next().unwrap_or(name);
        if let Some((_, open)) = SECRET_TYPES.iter().find(|(secret, _)| *secret == short) {
            for (key, value) in fields.iter_mut() {
                if !open.contains(&key.as_str()) {
                    *value = redacted(value);
                }
            }
        }
        Some(J::Obj(fields))
    }

    fn string(&mut self, quote: u8) -> Option<String> {
        let mut out = Vec::new();
        loop {
            let c = *self.s.get(self.at)?;
            self.at += 1;
            if c == quote {
                return Some(String::from_utf8_lossy(&out).into_owned());
            }
            if c != b'\\' {
                out.push(c);
                continue;
            }
            let escaped = *self.s.get(self.at)?;
            self.at += 1;
            let decoded = match escaped {
                b'n' => '\n',
                b'r' => '\r',
                b't' => '\t',
                b'0' => '\0',
                b'b' => '\u{8}',
                b'f' => '\u{c}',
                b'u' => self.unicode()?,
                b'x' => char::from(self.hex(2)? as u8),
                other => char::from(other),
            };
            let mut buffer = [0; 4];
            out.extend_from_slice(decoded.encode_utf8(&mut buffer).as_bytes());
        }
    }

    fn hex(&mut self, digits: usize) -> Option<u32> {
        let text = std::str::from_utf8(self.s.get(self.at..self.at + digits)?).ok()?;
        let value = u32::from_str_radix(text, 16).ok()?;
        self.at += digits;
        Some(value)
    }

    fn unicode(&mut self) -> Option<char> {
        if self.s.get(self.at) == Some(&b'{') {
            let end = self.s[self.at..].iter().position(|c| *c == b'}')? + self.at;
            let text = std::str::from_utf8(&self.s[self.at + 1..end]).ok()?;
            self.at = end + 1;
            return char::from_u32(u32::from_str_radix(text, 16).ok()?);
        }
        let high = self.hex(4)?;
        if (0xd800..0xdc00).contains(&high) && self.s[self.at..].starts_with(b"\\u") {
            self.at += 2;
            let low = self.hex(4)?;
            return char::from_u32(
                0x10000 + ((high - 0xd800) << 10) + (low.wrapping_sub(0xdc00) & 0x3ff),
            );
        }
        Some(char::from_u32(high).unwrap_or('\u{fffd}'))
    }

    fn bytes(&mut self) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        loop {
            let c = *self.s.get(self.at)?;
            self.at += 1;
            match c {
                b'"' => return Some(out),
                b'\\' => {
                    let escaped = *self.s.get(self.at)?;
                    self.at += 1;
                    out.push(match escaped {
                        b'n' => b'\n',
                        b'r' => b'\r',
                        b't' => b'\t',
                        b'0' => 0,
                        b'x' => self.hex(2)? as u8,
                        other => other,
                    });
                }
                c => out.push(c),
            }
        }
    }

    fn number(&mut self) -> J {
        let start = self.at;
        if self.s[self.at] == b'-' {
            self.at += 1;
        }
        while self.at < self.s.len()
            && (self.s[self.at].is_ascii_alphanumeric()
                || self.s[self.at] == b'.'
                || ((self.s[self.at] == b'-' || self.s[self.at] == b'+')
                    && matches!(self.s[self.at - 1], b'e' | b'E')))
        {
            self.at += 1;
        }
        let text = String::from_utf8_lossy(&self.s[start..self.at]).into_owned();
        if json_number(&text) {
            J::Num(text)
        } else {
            J::Str(text)
        }
    }
}

fn byte_list(items: &[J]) -> Option<J> {
    if items.len() <= MAX_ITEMS {
        return None;
    }
    let bytes: Option<Vec<u8>> = items
        .iter()
        .map(|item| match item {
            J::Num(n) => n.parse::<u8>().ok(),
            _ => None,
        })
        .collect();
    bytes.map(|bytes| bytes_value(&bytes))
}

fn unmark(value: J) -> J {
    match value {
        J::Obj(mut fields) if fields.len() == 1 && fields[0].0.starts_with('\u{1}') => {
            let (key, value) = fields.remove(0);
            J::Obj(vec![(key[1..].to_string(), value)])
        }
        J::OneOf(name, value) => J::Obj(vec![(name, *value)]),
        other => other,
    }
}

fn json_number(text: &str) -> bool {
    let s = text.strip_prefix('-').unwrap_or(text).as_bytes();
    let digits = |s: &[u8], at: &mut usize| {
        let start = *at;
        while *at < s.len() && s[*at].is_ascii_digit() {
            *at += 1;
        }
        *at > start
    };
    let mut at = 0;
    if !digits(s, &mut at) || (s[0] == b'0' && at > 1) {
        return false;
    }
    if at < s.len() && s[at] == b'.' {
        at += 1;
        if !digits(s, &mut at) {
            return false;
        }
    }
    if at < s.len() && (s[at] == b'e' || s[at] == b'E') {
        at += 1;
        if at < s.len() && (s[at] == b'+' || s[at] == b'-') {
            at += 1;
        }
        if !digits(s, &mut at) {
            return false;
        }
    }
    at == s.len()
}

fn snake(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    for (i, c) in name.char_indices() {
        if c.is_ascii_uppercase() {
            if i > 0 {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

fn split_variant(text: &str) -> (String, &str) {
    match text.find('(') {
        Some(open) if text.ends_with(')') => {
            (snake(&text[..open]), &text[open + 1..text.len() - 1])
        }
        _ => (snake(text), ""),
    }
}

fn wall(now: SystemTime) -> String {
    let since = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    let seconds = since.as_secs() as i64;
    let (days, rest) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    let (year, month, day) = civil(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:09}Z",
        rest / 3600,
        rest / 60 % 60,
        rest % 60,
        since.subsec_nanos()
    )
}

fn civil(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn sha256(data: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let mut tail = data[data.len() / 64 * 64..].to_vec();
    tail.push(0x80);
    while tail.len() % 64 != 56 {
        tail.push(0);
    }
    tail.extend_from_slice(&(data.len() as u64).wrapping_mul(8).to_be_bytes());
    for block in data[..data.len() / 64 * 64]
        .chunks(64)
        .chain(tail.chunks(64))
    {
        let mut w = [0u32; 64];
        for (i, word) in block.chunks(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (x, y) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *x = x.wrapping_add(y);
        }
    }
    let mut out = [0; 32];
    for (chunk, word) in out.chunks_mut(4).zip(h) {
        chunk.copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn debug_head(value: &dyn Debug, max: usize) -> String {
    struct Head(String, usize);
    impl std::fmt::Write for Head {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            let room = self.1.saturating_sub(self.0.len());
            if text.len() > room {
                let mut cut = room;
                while !text.is_char_boundary(cut) {
                    cut -= 1;
                }
                self.0.push_str(&text[..cut]);
                return Err(std::fmt::Error);
            }
            self.0.push_str(text);
            Ok(())
        }
    }
    let mut head = Head(String::new(), max);
    let _ = std::fmt::write(&mut head, format_args!("{value:?}"));
    head.0
}

fn wire(sent: bool, payload: &[u8]) {
    let ev = if sent { "wire.send" } else { "wire.recv" };
    let full = asked("engine");
    let text = |other: &dyn Debug| {
        if full {
            format!("{other:?}")
        } else {
            debug_head(other, 64)
        }
    };
    enum Body {
        Stream(v1::StreamFrame),
        Credit(v1::LaneCredit),
        Other(String),
        Empty,
    }
    let decoded = if sent {
        v1::FromEngine::decode(payload).map(|m| {
            let body = match m.msg {
                Some(FromMsg::Stream(frame)) => Body::Stream(frame),
                Some(FromMsg::LaneCredit(credit)) => Body::Credit(credit),
                Some(other) => Body::Other(text(&other)),
                None => Body::Empty,
            };
            (m.seq, m.cell, m.epoch, m.req_id, m.op, body)
        })
    } else {
        v1::ToEngine::decode(payload).map(|m| {
            let body = match m.msg {
                Some(ToMsg::Stream(frame)) => Body::Stream(frame),
                Some(ToMsg::LaneCredit(credit)) => Body::Credit(credit),
                Some(other) => Body::Other(text(&other)),
                None => Body::Empty,
            };
            (m.seq, m.cell, m.epoch, m.req_id, m.op, body)
        })
    };
    let size = payload.len();
    let Ok((seq, cell, epoch, req_id, op, body)) = decoded else {
        tracing::info!(target: "cotrace::engine", ev, kind = "undecodable", size);
        return;
    };
    match body {
        Body::Other(text) if !full => {
            let kind = snake(text.split(['(', ' ', '{']).next().unwrap_or_default());
            tracing::info!(target: "cotrace::engine", ev, cell = %cell, epoch, req_id, op, kind = %kind, seq, size);
        }
        Body::Other(text) => {
            let (kind, inner) = split_variant(&text);
            let msg = if inner.contains(['{', '(']) {
                inner
            } else {
                "{}"
            };
            tracing::info!(target: "cotrace::engine", ev, cell = %cell, epoch, req_id, op, kind = %kind, seq, size, msg = %msg);
        }
        Body::Stream(frame) => {
            let (name, msg) = match &frame.frame {
                Some(Frame::Data(data)) => {
                    let len = match &data.payload {
                        Some(Payload::Inline(bytes)) => bytes.len() as u64,
                        Some(Payload::Slab(slab)) => u64::from(slab.len),
                        None => 0,
                    };
                    let ticket = if data.ticket.is_some() {
                        ",\"ticket\":true"
                    } else {
                        ""
                    };
                    (
                        "data".to_string(),
                        format!("{{\"seq\":{},\"len\":{len}{ticket}}}", data.seq),
                    )
                }
                Some(other) => {
                    let text = format!("{other:?}");
                    let (name, inner) = split_variant(&text);
                    let msg = if inner.contains(['{', '(']) {
                        inner.to_string()
                    } else {
                        "{}".to_string()
                    };
                    (name, msg)
                }
                None => ("none".to_string(), "{}".to_string()),
            };
            tracing::info!(target: "cotrace::engine", ev, cell = %cell, epoch, req_id, op, stream = frame.handle, kind = "stream", seq, size, frame = %name, msg = %msg);
        }
        Body::Credit(credit) => {
            let bytes: u64 = credit.lanes.iter().map(|lane| lane.bytes).sum();
            let msg = format!("{{\"lanes\":{},\"bytes\":{bytes}}}", credit.lanes.len());
            tracing::info!(target: "cotrace::engine", ev, kind = "lane_credit", seq, size, msg = %msg);
        }
        Body::Empty => {
            tracing::info!(target: "cotrace::engine", ev, cell = %cell, epoch, req_id, op, kind = "none", seq, size);
        }
    }
}

macro_rules! on {
    ($category:literal) => {
        tracing::enabled!(target: concat!("cotrace::", $category), tracing::Level::INFO)
    };
}

type Started = Mutex<HashMap<(String, u64), (u64, Instant)>>;

fn started() -> &'static Started {
    static STARTED: OnceLock<Started> = OnceLock::new();
    STARTED.get_or_init(Mutex::default)
}

fn since(key: &(String, u64), remove: bool) -> Option<(u64, f64)> {
    let mut started = started()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let found = if remove {
        started.remove(key)
    } else {
        started.get(key).copied()
    };
    found.map(|(req_id, at)| (req_id, at.elapsed().as_secs_f64() * 1000.0))
}

fn outcome(text: &str) -> (&'static str, String) {
    let Some(at) = text.find("error: Some(Error {") else {
        return ("ok", String::new());
    };
    let rest = &text[at..];
    let kind = rest
        .find("kind: ")
        .map(|k| {
            rest[k + 6..]
                .split([',', ' ', '}'])
                .next()
                .unwrap_or("")
                .to_string()
        })
        .unwrap_or_default();
    let message = rest
        .find("message: \"")
        .map(|m| {
            let body = &rest[m + 10..];
            let mut end = 0;
            let bytes = body.as_bytes();
            while end < bytes.len()
                && !(bytes[end] == b'"' && (end == 0 || bytes[end - 1] != b'\\'))
            {
                end += 1;
            }
            body[..end].to_string()
        })
        .unwrap_or_default();
    ("error", format!("{kind}: {message}"))
}

pub fn abort(owner: &Owner, abort: &v1::Abort) {
    if !on!("engine") {
        return;
    }
    let (target_op, target_req_id) = match abort.target {
        Some(v1::abort::Target::TargetOp(op)) => (Some(op), None),
        Some(v1::abort::Target::TargetReqId(id)) => (None, Some(id)),
        None => (None, None),
    };
    let reason = abort.reason().as_str_name();
    tracing::info!(target: "cotrace::engine", ev = "engine.abort", cell = %owner.cell, epoch = owner.epoch, target_op, target_req_id, reason, deliver = abort.deliver_to_handler, end = %abort.end);
}

pub fn cell_admitted(owner: &Owner, op: u64, caller: u128) {
    if !on!("cell") {
        return;
    }
    started()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert((owner.cell.clone(), op), (owner.req_id, Instant::now()));
    tracing::info!(target: "cotrace::cell", ev = "cell.request.admitted", caller = %caller, cell = %owner.cell, epoch = owner.epoch, req_id = owner.req_id, op);
}

pub fn cell_end(cell: &str, op: u64) {
    if !on!("cell") {
        return;
    }
    let timed = since(&(cell.to_string(), op), true);
    let (req_id, dur_ms) = (timed.map(|(id, _)| id), timed.map(|(_, ms)| ms));
    tracing::info!(target: "cotrace::cell", ev = "cell.request.end", cell = %cell, req_id, op, dur_ms);
}

pub fn cell_reply(cell: &str, epoch: u64, op: u64, msg: &FromMsg) {
    if !on!("cell") {
        return;
    }
    let text = format!("{msg:?}");
    let (kind, inner) = split_variant(&text);
    let ev = match kind.as_str() {
        "open_cell_reply" => "cell.opened",
        "publish_cell_reply" => "cell.published",
        "release_cell_reply" => "cell.released",
        "fetch_cell_reply" | "rpc_cell_reply" | "fire_alarm_reply" => "cell.request.answered",
        _ => "cell.reply",
    };
    let timed = since(&(cell.to_string(), op), false);
    let (req_id, dur_ms) = (timed.map(|(id, _)| id), timed.map(|(_, ms)| ms));
    let (outcome, err) = outcome(inner);
    tracing::info!(target: "cotrace::cell", ev, cell = %cell, epoch, req_id, op, dur_ms, outcome, err = %err, kind = %kind, output = %inner);
}

pub fn cell_event(cell: &str, epoch: u64, req_id: u64, msg: &FromMsg) {
    if !on!("cell") {
        return;
    }
    let text = format!("{msg:?}");
    let (kind, inner) = split_variant(&text);
    let ev = if kind == "retired" {
        "cell.request.retired"
    } else {
        "cell.event"
    };
    let output = if inner.contains(['{', '(']) {
        inner
    } else {
        "{}"
    };
    tracing::info!(target: "cotrace::cell", ev, cell = %cell, epoch, req_id, kind = %kind, output = %output);
}

pub fn capture_command(owner: &Owner, msg: &ToMsg) {
    if !on!("capture") {
        return;
    }
    if !matches!(
        msg,
        ToMsg::OpenCapture(_)
            | ToMsg::Capture(_)
            | ToMsg::Checkpoint(_)
            | ToMsg::Compare(_)
            | ToMsg::CloseCapture(_)
            | ToMsg::RegisterPaged(_)
            | ToMsg::UnregisterPaged(_)
    ) {
        return;
    }
    let text = format!("{msg:?}");
    let (kind, inner) = split_variant(&text);
    let input = if inner.contains(['{', '(']) {
        inner
    } else {
        "{}"
    };
    tracing::info!(target: "cotrace::capture", ev = "capture.command", cell = %owner.cell, epoch = owner.epoch, kind = %kind, input = %input);
}

pub fn capture_timing(
    item: &v1::CaptureItem,
    queued: std::time::Instant,
    started: std::time::Instant,
    t: cellobjects_ltx::db::SyncTiming,
) {
    tracing::info!(target: "cotrace::capture", ev = "capture.timing",
        cell = %item.cell, epoch = item.epoch, ticket = item.seq,
        queue_us = started.duration_since(queued).as_micros() as u64,
        work_us = started.elapsed().as_micros() as u64,
        initial_sync_us = t.initial_sync_us, initial_fsync_us = t.initial_fsync_us,
        final_position_us = t.final_position_us, prepare_us = t.prepare_us, verify_us = t.verify_us,
        encode_write_us = t.encode_write_us, fsync_us = t.fsync_us,
        checkpoint_us = t.checkpoint_us, checkpoint_runs = t.checkpoint_runs,
        passive_lock_us = t.passive_lock_us, passive_seal_us = t.passive_seal_us,
        passive_pragma_us = t.passive_pragma_us,
        checkpoint_busy = t.checkpoint_busy, snapshot = t.snapshot,
        wal_read_bytes = t.wal_read_bytes);
    if !t.checkpoint_trigger.is_empty() {
        tracing::info!(target: "cotrace::capture", ev = "capture.checkpoint_phases",
            cell = %item.cell, epoch = item.epoch, ticket = item.seq, trigger = t.checkpoint_trigger,
            pre_sync_us = t.checkpoint_pre_sync_us, barrier_us = t.checkpoint_barrier_us,
            sequence_write_us = t.checkpoint_sequence_write_us, restart_lock_us = t.checkpoint_restart_lock_us,
            restart_sync_us = t.checkpoint_restart_sync_us, passive_restore_us = t.passive_restore_us,
            wal_frames = t.checkpoint_wal_frames, backfilled = t.checkpoint_backfilled,
            restarts = t.checkpoint_restarts, busy_errors = t.checkpoint_busy_errors);
    }
}

pub fn capture_done(item: &v1::CaptureItem, done: &v1::CaptureDone) {
    if !on!("capture") {
        return;
    }
    let text = format!("{done:?}");
    let (outcome, err) = outcome(&text);
    tracing::info!(target: "cotrace::capture", ev = "capture.done", cell = %item.cell, epoch = item.epoch, outcome, err = %err, seq = item.seq, output = %text);
}

pub fn capture_reply(msg: &FromMsg) {
    if !on!("capture") {
        return;
    }
    let text = format!("{msg:?}");
    let (kind, inner) = split_variant(&text);
    let (outcome, err) = outcome(inner);
    let output = if inner.contains(['{', '(']) {
        inner
    } else {
        "{}"
    };
    tracing::info!(target: "cotrace::capture", ev = "capture.reply", outcome, err = %err, kind = %kind, output = %output);
}

pub fn egress_request(message: &v1::FromEngine) -> Option<String> {
    if !on!("egress") {
        return None;
    }
    message.msg.as_ref().map(|msg| format!("{msg:?}"))
}

pub fn egress_sent(request: Option<String>, owner: &Owner, op: u64) {
    let Some(text) = request else { return };
    started()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(
            (String::from("\u{1}egress"), op),
            (owner.req_id, Instant::now()),
        );
    let (kind, inner) = split_variant(&text);
    tracing::info!(target: "cotrace::egress", ev = "egress.request", cell = %owner.cell, epoch = owner.epoch, req_id = owner.req_id, op, kind = %kind, input = %inner);
}

pub fn egress_answer(owner: &Owner, op: u64, answer: &Result<v1::ToEngine, Error>) {
    if !on!("egress") {
        return;
    }
    let dur_ms = since(&(String::from("\u{1}egress"), op), true).map(|(_, ms)| ms);
    match answer {
        Ok(message) => {
            let text = message
                .msg
                .as_ref()
                .map(|msg| format!("{msg:?}"))
                .unwrap_or_default();
            let (kind, inner) = split_variant(&text);
            let (outcome, err) = outcome(inner);
            tracing::info!(target: "cotrace::egress", ev = "egress.answer", cell = %owner.cell, epoch = owner.epoch, req_id = owner.req_id, op, dur_ms, outcome, err = %err, kind = %kind, output = %inner);
        }
        Err(failure) => {
            tracing::info!(target: "cotrace::egress", ev = "egress.answer", cell = %owner.cell, epoch = owner.epoch, req_id = owner.req_id, op, dur_ms, outcome = "failed", err = %failure);
        }
    }
}

pub fn egress_cancel(owner: &Owner, op: u64) {
    if !on!("egress") {
        return;
    }
    tracing::info!(target: "cotrace::egress", ev = "egress.cancel", cell = %owner.cell, epoch = owner.epoch, req_id = owner.req_id, op);
}

pub fn js(channel: &str, caller: Option<impl Debug>, fields: &[(&str, &dyn Debug)]) {
    if !on!("js") {
        return;
    }
    let mut input = String::from("{");
    for (i, (name, value)) in fields.iter().enumerate() {
        if i > 0 {
            input.push_str(", ");
        }
        input.push_str(&format!("{name}: {value:?}"));
    }
    input.push('}');
    let caller = caller
        .map(|caller| format!("{caller:?}"))
        .unwrap_or_default();
    tracing::info!(target: "cotrace::js", ev = "js.request", channel, req_id = %caller, input = %input);
}

pub fn cpu_limit(hit: &cellobjects::js::CpuLimitHit) {
    if !on!("js") {
        return;
    }
    let req_id = hit
        .request
        .map(|request| format!("{request:?}"))
        .unwrap_or_default();
    tracing::info!(target: "cotrace::js", ev = "js.cpu_limit", cell = %hit.cell, script = %hit.script, kind = hit.kind,
        req_id = %req_id, used_ms = hit.used.as_millis() as u64, limit_ms = hit.limit_ms);
}

