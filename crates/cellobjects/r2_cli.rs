// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// The R2 CLI reads operator input and object bodies outside node storage.
#![allow(clippy::disallowed_methods)]

//! `cellobjects r2` — read and write the objects behind an `r2_buckets` binding.
//!
//! A release pipeline publishes a build artifact with
//! `wrangler r2 object put` and the Worker serves it from its `r2_buckets`
//! binding. cellobjects served the binding but had no command, so the only way to
//! seed a bucket was `aws s3 cp` straight into the fleet bucket. That works
//! for the bytes and loses the record: an R2 object carries
//! `customMetadata`, a `cacheExpiry`, and its checksums in a cellobjects-private
//! envelope that a plain copy does not write. The result reads back with no
//! custom metadata, which is a silent difference rather than a failure.
//!
//! So this command does not implement R2. It installs the fleet bucket the
//! same way a node does and calls [`crate::js::r2_ops`] — the functions the
//! binding's ops call. The key scoping, the envelope, the checksum set and
//! the single-request/multipart choice therefore have one implementation,
//! and an object written here is an object the binding could have written.
//!
//! Unlike `cellobjects d1`, `cellobjects kv` and `cellobjects queue`, this command needs no
//! node. A binding reads the fleet bucket directly, so an operator with the
//! bucket credentials can publish into an empty fleet — which is what a
//! release pipeline that runs before a deployment needs.

use crate::cli_options::FLEET_HELP;
use crate::cli_options::LISTING_HELP;
use crate::cli_output::list;
use crate::cli_output::Bounds;
use crate::cli_output::Format;
use crate::cli_output::Output;
use crate::cli_output::Page;
use crate::cli_output::Record;
use crate::cli_output::Resumable;
use crate::cli_output::Resume;
use crate::note;
use anyhow::anyhow;
use anyhow::bail;
use anyhow::Context;
use serde_json::json;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::Read;
use std::path::PathBuf;

/// How much of a body the command reads at once. The write buffers what it
/// is given and cuts its own parts, so this only bounds the resident copy
/// of a body that can be many gigabytes.
const READ_CHUNK: usize = 1 << 20;

/// One object in a listing.
struct Object {
    key: String,
    size: u64,
    etag: Option<String>,
    uploaded_ms: i64,
}

impl Record for Object {
    fn json(&self) -> Value {
        json!({
            "key": self.key,
            "size": self.size,
            "etag": self.etag,
            "uploaded": self.uploaded_ms,
        })
    }

    fn text(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.key)
    }
}

impl Resumable for Object {
    fn cursor(&self) -> &str {
        &self.key
    }
}

/// One object's complete record, as `cellobjects r2 head` reports it.
///
/// The JSON carries the binding's object record before the JS conversion.
/// Its `http` and `custom` fields become `httpMetadata` and
/// `customMetadata` in an `R2Object`.
struct Head(Value);

impl Record for Head {
    fn json(&self) -> Value {
        self.0.clone()
    }

    fn text(&self) -> Cow<'_, str> {
        let field = |name: &str| self.0.get(name).cloned().unwrap_or(Value::Null);
        let scalar = |value: &Value| match value {
            Value::Null => "-".to_string(),
            Value::String(text) => text.clone(),
            other => other.to_string(),
        };
        let mut lines = vec![
            format!("key:      {}", scalar(&field("key"))),
            format!("size:     {}", scalar(&field("size"))),
            format!("etag:     {}", scalar(&field("etag"))),
            format!("uploaded: {}", scalar(&field("uploaded"))),
        ];
        // The two maps print only when they hold something. An object
        // written by a plain `aws s3 cp` has neither, and an empty block
        // for each would hide that difference in a wall of dashes.
        for (label, name) in [("http", "http"), ("custom", "custom")] {
            if let Some(map) = field(name).as_object().filter(|map| !map.is_empty()) {
                for (key, value) in map {
                    lines.push(format!("{label}.{key}: {}", scalar(value)));
                }
            }
        }
        Cow::Owned(lines.join("\n"))
    }
}

/// The most first-level
/// prefixes [`fleet_in`] looks under; a bucket with more is refused.
const FLEET_CHECK_PREFIXES: usize = 100;

/// Where in `store` a cellobjects
/// fleet lives, if one does: `deploy/` at its root (a pointer, or the
/// directory without one), or a pointer one level down (a fleet that shares
/// its bucket under a prefix, as `s3://<bucket>/tenant-a`). A fleet two
/// levels down is not looked for. A bucket with more than
/// FLEET_CHECK_PREFIXES first-level prefixes is refused unchecked.
async fn fleet_in(store: &crate::bucket::Bucket) -> anyhow::Result<Option<String>> {
    use crate::fleet::CURRENT_POINTER_KEY;
    if store.get(CURRENT_POINTER_KEY).await?.is_some() {
        return Ok(Some(CURRENT_POINTER_KEY.to_string()));
    }
    let prefixes = store.common_prefixes("").await?;
    if prefixes.len() > FLEET_CHECK_PREFIXES {
        bail!(
            "--bucket has {} first-level prefixes; cellobjects r2 --direct looks under each \
             (at most {FLEET_CHECK_PREFIXES}) for a cellobjects fleet and cannot check them all",
            prefixes.len()
        );
    }
    for prefix in prefixes {
        let prefix = prefix.trim_end_matches('/');
        if prefix == "deploy" {
            return Ok(Some("deploy/".to_string()));
        }
        let pointer = format!("{prefix}/{CURRENT_POINTER_KEY}");
        if store.get(&pointer).await?.is_some() {
            return Ok(Some(pointer));
        }
    }
    Ok(None)
}

pub async fn run(arguments: Vec<String>) -> anyhow::Result<()> {
    let Some(command) = Command::parse(arguments)? else {
        print_help();
        return Ok(());
    };
    let storage = command.fleet.clone().resolve("cellobjects r2")?;
    // The binding's store, installed exactly as a node installs it, so
    // every call below reaches the same keys the Worker reads.
    let store = storage.open().await?;
    let bucket = command.bucket.as_str();
    // With --direct, --bucket
    // is an r2_remote_buckets binding's own bucket, keys at its root. It never
    // acts on a fleet: refuse a bucket that holds one (REREVIEW-A L5).
    if command.direct {
        if let Some(place) = fleet_in(&store).await? {
            bail!(
                "--bucket holds a cellobjects fleet (at {place:?}): cellobjects r2 --direct never \
                 reads or writes a fleet bucket"
            );
        }
        crate::r2_store::set_direct(store);
    } else {
        crate::js::set_r2_store(store);
    }

    match command.action {
        Action::Get { key } => {
            let read = crate::js::r2_ops::read(
                bucket,
                &key,
                crate::bucket::BlobRange::Whole,
                &crate::bucket::BlobConditions::default(),
            )
            .await
            .map_err(anyhow::Error::msg)?;
            match read {
                crate::bucket::BlobRead::Hit(blob) => {
                    // Streamed rather than collected: a release artifact is
                    // routinely larger than the memory a CI runner gives
                    // this process.
                    Output::new(Format::Text).stream(blob.body).await?;
                }
                // An unconditional read cannot be refused, so the only
                // other answer is an absent key.
                crate::bucket::BlobRead::Missing | crate::bucket::BlobRead::Unmet(_) => {
                    bail!("no object {key:?} in r2 bucket {bucket:?}")
                }
            }
        }
        Action::Head { key } => {
            let meta = crate::js::r2_ops::head(bucket, &key)
                .await
                .map_err(anyhow::Error::msg)?
                .ok_or_else(|| anyhow!("no object {key:?} in r2 bucket {bucket:?}"))?;
            let mut out = Output::new(if command.json {
                Format::Json
            } else {
                Format::Text
            });
            out.row(&Head(crate::js::r2_ops::object_json(&key, &meta, None)))?;
            out.finish()?;
        }
        Action::Put {
            key,
            file,
            http,
            custom,
        } => {
            let request = json!({ "http": http, "custom": custom }).to_string();
            let mut put = crate::js::r2_ops::open_put(bucket.to_string(), key.clone(), &request)
                .await
                .map_err(anyhow::Error::msg)?;
            let mut source = Source::open(file.as_deref())?;
            let mut buffer = vec![0u8; READ_CHUNK];
            loop {
                let read = source.read(&mut buffer).context("read the object body")?;
                if read == 0 {
                    break;
                }
                put.push(buffer[..read].to_vec())
                    .await
                    .map_err(anyhow::Error::msg)?;
            }
            let answer = put.finish().await.map_err(anyhow::Error::msg)?;
            let answer: Value = serde_json::from_str(&answer).context("read the write's answer")?;
            let size = answer
                .pointer("/object/size")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            note!("wrote {key:?} ({size} bytes)");
        }
        Action::Delete { keys } => {
            crate::js::r2_ops::delete(bucket, &keys)
                .await
                .map_err(anyhow::Error::msg)?;
            note!("deleted {} object(s)", keys.len());
        }
        Action::List { prefix, bounds } => {
            let mut out = Output::new(if command.json {
                Format::Json
            } else {
                Format::Text
            });
            let listed = list(&mut out, &bounds, |resume, want| {
                let prefix = prefix.clone();
                // An operator's `--after` is a key and the driver's own
                // continuation is the cursor a truncated page answered
                // with. R2 reads the cursor first and both name the same
                // place, so either one resumes strictly after that key.
                let (cursor, after) = match resume {
                    Resume::From(after) => (String::new(), after.unwrap_or_default()),
                    Resume::Token(token) => (token, String::new()),
                };
                async move {
                    let page = crate::js::r2_ops::list(
                        bucket,
                        &json!({
                            "prefix": prefix,
                            "cursor": cursor,
                            "startAfter": after,
                            "limit": want,
                        })
                        .to_string(),
                    )
                    .await
                    .map_err(anyhow::Error::msg)?;
                    let objects = page
                        .get("objects")
                        .and_then(Value::as_array)
                        .ok_or_else(|| anyhow!("the listing carried no objects: {page}"))?;
                    let rows = objects
                        .iter()
                        .map(|object| Object {
                            key: object
                                .get("key")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_string(),
                            size: object
                                .get("size")
                                .and_then(Value::as_u64)
                                .unwrap_or_default(),
                            etag: object
                                .get("etag")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                            uploaded_ms: object
                                .get("uploaded")
                                .and_then(Value::as_i64)
                                .unwrap_or_default(),
                        })
                        .collect();
                    // The store's own truncation signal, never a row
                    // count: a page filled exactly to its bound is not
                    // evidence that another object exists.
                    let next = page
                        .get("cursor")
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    Ok(Page { rows, next })
                }
            })
            .await?;
            out.finish()?;
            listed.report("object", "--after");
        }
    }
    Ok(())
}

/// Where a `put` reads its body. A named file and standard input are both
/// read in bounded pieces, so neither has to fit in memory.
enum Source {
    File(std::io::BufReader<std::fs::File>),
    Stdin(std::io::Stdin),
}

impl Source {
    fn open(path: Option<&std::path::Path>) -> anyhow::Result<Self> {
        match path {
            None => Ok(Self::Stdin(std::io::stdin())),
            Some(path) => {
                let file = std::fs::File::open(path)
                    .with_context(|| format!("open {}", path.display()))?;
                Ok(Self::File(std::io::BufReader::new(file)))
            }
        }
    }

    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::File(file) => file.read(buffer),
            Self::Stdin(stdin) => stdin.lock().read(buffer),
        }
    }
}

enum Action {
    Get {
        key: String,
    },
    Head {
        key: String,
    },
    Put {
        key: String,
        /// `None` reads the body from standard input.
        file: Option<PathBuf>,
        /// R2's `httpMetadata`, already in the binding's spelling.
        http: BTreeMap<String, Value>,
        /// R2's `customMetadata`.
        custom: BTreeMap<String, String>,
    },
    Delete {
        keys: Vec<String>,
    },
    List {
        prefix: String,
        bounds: Bounds,
    },
}

struct Command {
    action: Action,
    bucket: String,
    /// `--bucket` is a remote
    /// binding's own bucket, keys at its root (or its PREFIX), not under
    /// `r2/<name>/`.
    direct: bool,
    fleet: crate::cli_options::FleetFlags,
    json: bool,
}

/// The `httpMetadata` field each flag sets, in R2's spelling.
const HTTP_FLAGS: [(&str, &str); 5] = [
    ("--content-type", "contentType"),
    ("--content-language", "contentLanguage"),
    ("--content-disposition", "contentDisposition"),
    ("--content-encoding", "contentEncoding"),
    ("--cache-control", "cacheControl"),
];

impl Command {
    fn parse(arguments: Vec<String>) -> anyhow::Result<Option<Self>> {
        let mut arguments = arguments.into_iter().peekable();
        let Some(first) = arguments.next() else {
            return Ok(None);
        };
        let verb = match first.as_str() {
            "--help" | "-h" | "help" => return Ok(None),
            verb @ ("get" | "head" | "put" | "delete" | "list") => verb.to_string(),
            other => bail!("unknown `cellobjects r2` subcommand: {other}"),
        };
        // The bucket is the `bucket_name` from `r2_buckets`, not the
        // binding name: the name is what places the keys in the fleet
        // bucket, and it is the one an `env.BUCKET` call resolves to.
        let bucket = arguments
            .next()
            .filter(|value| !value.starts_with('-'))
            .ok_or_else(|| anyhow!("cellobjects r2 needs an r2 bucket name"))?;
        // The same rule the deployment applies to `bucket_name`. Without
        // it a name with a `/` in it would write under another binding's
        // prefix, or outside the reserved `r2/` space entirely.
        if !crate::deploy::valid_resource_name(&bucket) {
            bail!(
                "invalid r2 bucket name {bucket:?}: use letters, digits, `-` and `_` \
                 (not starting with `-`), at most 64 characters"
            );
        }

        let mut positional = Vec::new();
        let mut file = None;
        let mut pipe = false;
        let mut metadata = None;
        let mut prefix = String::new();
        let mut http = BTreeMap::new();
        let mut cache_expiry = None;
        let mut fleet = crate::cli_options::FleetFlags::default();
        let mut bounds = Bounds::default();
        let mut json = false;
        let mut direct = false;
        while let Some(argument) = arguments.next() {
            let mut value = |flag: &str| {
                arguments
                    .next()
                    .ok_or_else(|| anyhow!("{flag} requires a value"))
            };
            match argument.as_str() {
                "--path" | "--file" => file = Some(PathBuf::from(value("--path")?)),
                "--pipe" => pipe = true,
                "--metadata" => metadata = Some(value("--metadata")?),
                "--cache-expiry" => {
                    let raw = value("--cache-expiry")?;
                    cache_expiry = Some(raw.parse::<i64>().with_context(|| {
                        format!("--cache-expiry takes unix milliseconds, got {raw:?}")
                    })?);
                }
                "--prefix" => prefix = value("--prefix")?,
                "--json" => json = true,
                "--direct" => direct = true,
                // cellobjects has neither concept, and a flag that silently means
                // nothing is the gap the compatibility page forbids.
                flag @ ("--local" | "--remote" | "--jurisdiction") => bail!(
                    "cellobjects r2 does not take {flag}: cellobjects runs neither a local \
                     miniflare store nor a Cloudflare account, and it has no \
                     jurisdiction. An r2 bucket name addresses one key space in \
                     one fleet."
                ),
                "--help" | "-h" => return Ok(None),
                other => {
                    if let Some((_, field)) = HTTP_FLAGS.iter().find(|(flag, _)| *flag == other) {
                        let text = value(other)?;
                        http.insert((*field).to_string(), Value::String(text));
                        continue;
                    }
                    // The shared flags first, so `--bucket`, `--limit` and
                    // their siblings mean here exactly what they mean in
                    // every other command.
                    if fleet.consume(other, &mut value)? || bounds.consume(other, &mut value)? {
                        continue;
                    }
                    if other.starts_with('-') {
                        bail!("unknown option: {other}; run `cellobjects r2 --help` for usage")
                    }
                    positional.push(other.to_string());
                }
            }
        }
        if let Some(expiry) = cache_expiry {
            http.insert("cacheExpiry".to_string(), Value::from(expiry));
        }
        // A flag the verb does not read must be a refusal. Accepting
        // `--content-type` on a `get` would tell an operator they set a
        // header that nothing wrote.
        let refuse = |flag: &str, set: bool| -> anyhow::Result<()> {
            if set {
                bail!("`cellobjects r2 {verb}` takes no {flag}");
            }
            Ok(())
        };
        let write_flags = !http.is_empty() || metadata.is_some();
        let one_key = |what: &str| -> anyhow::Result<String> {
            let [key] = positional.as_slice() else {
                bail!("cellobjects r2 {what} needs exactly one key");
            };
            Ok(key.clone())
        };
        let action = match verb.as_str() {
            "get" | "head" => {
                refuse("--path", file.is_some())?;
                refuse("--pipe", pipe)?;
                refuse("--metadata or a content flag", write_flags)?;
                let key = one_key(&verb)?;
                match verb.as_str() {
                    "get" => Action::Get { key },
                    _ => Action::Head { key },
                }
            }
            "put" => {
                let key = one_key("put")?;
                // Reading a body from a terminal by default would hang
                // with no output, so standard input is opt-in.
                if file.is_some() == pipe {
                    bail!("cellobjects r2 put requires exactly one of --path FILE or --pipe");
                }
                let custom = match &metadata {
                    None => BTreeMap::new(),
                    Some(text) => parse_metadata(text)?,
                };
                Action::Put {
                    key,
                    file,
                    http,
                    custom,
                }
            }
            "delete" => {
                refuse("--path", file.is_some())?;
                refuse("--pipe", pipe)?;
                refuse("--metadata or a content flag", write_flags)?;
                if positional.is_empty() {
                    bail!("cellobjects r2 delete needs at least one key");
                }
                Action::Delete { keys: positional }
            }
            "list" => {
                refuse("--path", file.is_some())?;
                refuse("--pipe", pipe)?;
                refuse("--metadata or a content flag", write_flags)?;
                if !positional.is_empty() {
                    bail!("cellobjects r2 list takes no positional arguments; use --prefix");
                }
                Action::List {
                    prefix,
                    bounds: bounds.clone(),
                }
            }
            _ => unreachable!("the verb was matched above"),
        };
        bounds.validate()?;
        // --direct addresses
        // only a bucket named on the command line. CELLOBJECTS_BUCKET and
        // S3_ENDPOINT are the fleet's: an environment that fills them in must
        // never turn --direct into a command on the fleet.
        if direct {
            let (Some(target), Some(_)) = (&fleet.bucket, &fleet.endpoint) else {
                bail!(
                    "cellobjects r2 --direct needs --bucket s3://<bucket> and \
                     --endpoint https://<host> on the command line; it never takes \
                     CELLOBJECTS_BUCKET or S3_ENDPOINT, which name the fleet"
                );
            };
            let name = |spec: &str| crate::bucket::split_spec(spec.trim()).1.to_string();
            if crate::cli_options::bucket_from_environment()
                .is_some_and(|fleet_bucket| name(&fleet_bucket) == name(target))
            {
                bail!("--bucket {target:?} is the fleet bucket (CELLOBJECTS_BUCKET): cellobjects r2 --direct never acts on the fleet");
            }
            // A remote binding is one whole bucket: no prefix to name. A
            // prefix could also start inside a fleet, below its pointer.
            if !crate::bucket::split_spec(target.trim()).2.is_empty() {
                bail!(
                    "cellobjects r2 --direct takes a whole bucket, --bucket s3://<bucket> with no \
                     prefix (got {target:?})"
                );
            }
        }
        Ok(Some(Self {
            action,
            bucket,
            direct,
            fleet: fleet.with_environment(),
            json,
        }))
    }
}

/// `--metadata` as R2's `customMetadata`: a flat object of strings.
///
/// A nested value is refused rather than stringified. R2 stores strings, so
/// accepting an object would write `[object Object]` on one side of the
/// binding and a JSON document on the other.
fn parse_metadata(text: &str) -> anyhow::Result<BTreeMap<String, String>> {
    let parsed: Value = serde_json::from_str(text).context("parse --metadata as JSON")?;
    let object = parsed
        .as_object()
        .ok_or_else(|| anyhow!("--metadata takes a JSON object of strings"))?;
    object
        .iter()
        .map(|(name, value)| match value {
            Value::String(text) => Ok((name.clone(), text.clone())),
            _ => Err(anyhow!(
                "--metadata value for {name:?} must be a string, because R2 \
                 stores customMetadata as strings"
            )),
        })
        .collect()
}

pub fn print_help() {
    // The whole block is laid out here, and the content flags are generated
    // from the table the parser reads, so a flag cannot be accepted and
    // undocumented, or documented and rejected. The column is wide enough
    // for `--content-disposition VALUE`, which is the longest of them.
    let row = |flag: String, text: &str| format!("  {flag:<27} {text}");
    let flags = [
        row("--path FILE".to_string(), "read the body from a file"),
        row("--pipe".to_string(), "read the body from standard input"),
        row(
            "--metadata JSON".to_string(),
            "customMetadata, as a JSON object of strings",
        ),
    ]
    .into_iter()
    .chain(HTTP_FLAGS.iter().map(|(flag, field)| {
        row(
            format!("{flag} VALUE"),
            &format!("set httpMetadata.{field}"),
        )
    }))
    .chain(std::iter::once(row(
        "--cache-expiry MS".to_string(),
        "set httpMetadata.cacheExpiry, in unix milliseconds",
    )))
    .collect::<Vec<_>>()
    .join("\n");
    let text = format!(
        "cellobjects r2 — read and write the objects behind an `r2_buckets` binding

USAGE
  cellobjects r2 get    <bucket-name> <key>    [fleet options]
  cellobjects r2 head   <bucket-name> <key>    [--json] [fleet options]
  cellobjects r2 put    <bucket-name> <key>    --path FILE | --pipe [put options]
  cellobjects r2 delete <bucket-name> <key>... [fleet options]
  cellobjects r2 list   <bucket-name>          [--prefix P] [listing options]

The bucket name is the `bucket_name` from the project's `r2_buckets` entry,
not the binding name. `get` writes the object to stdout as bytes, so an
artifact comes back byte for byte.

This command reads the fleet bucket directly and needs no running node, so
a release pipeline can publish an object before it deploys the Worker.

PUT OPTIONS
{flags}

LISTING OPTIONS (list)
  --prefix P          list only the keys under this prefix
{LISTING_HELP}

FLEET OPTIONS
{FLEET_HELP}
  --direct            an r2_remote_buckets binding's own bucket: --bucket
                      and --endpoint on the command line (never from
                      CELLOBJECTS_BUCKET / S3_ENDPOINT), AWS_* hold its key; keys
                      at its root or its prefix, not under r2/<name>/. A
                      bucket that holds a fleet is refused

An object written here carries the same record as one a Worker writes:
customMetadata, cacheExpiry and the checksums travel in a cellobjects envelope
beside the five content headers. A copy made with another tool still reads
through the binding, and its user metadata becomes its customMetadata."
    );
    let _ = crate::cli_output::Output::new(crate::cli_output::Format::Text).help(&text);
}

/// `--direct` never acts on a
/// bucket the environment names (REVIEW-A F3).
#[cfg(test)]
mod r2_direct_tests {
    use super::*;

    fn parse(arguments: &[&str]) -> anyhow::Result<Option<Command>> {
        Command::parse(
            arguments
                .iter()
                .map(|argument| argument.to_string())
                .collect(),
        )
    }

    fn refusal(arguments: &[&str]) -> String {
        match parse(arguments) {
            Ok(_) => panic!("accepted {arguments:?}"),
            Err(error) => error.to_string(),
        }
    }

    const BUCKET: [&str; 2] = ["--bucket", "s3://ps-media-a"];
    const ENDPOINT: [&str; 2] = ["--endpoint", "https://acct.r2.cloudflarestorage.com"];

    #[test]
    fn direct_with_both_flags() {
        let command = parse(&[&["list", "media", "--direct"][..], &BUCKET, &ENDPOINT].concat())
            .unwrap()
            .unwrap();
        assert!(command.direct);
        assert_eq!(command.fleet.bucket.as_deref(), Some("s3://ps-media-a"));
        // without --direct nothing changes
        assert!(!parse(&["list", "media"]).unwrap().unwrap().direct);
    }

    #[test]
    fn direct_without_the_flags_is_refused() {
        for arguments in [
            vec!["list", "media", "--direct"],
            [&["list", "media", "--direct"][..], &BUCKET].concat(),
            [&["list", "media", "--direct"][..], &ENDPOINT].concat(),
            [&["put", "media", "k", "--pipe", "--direct"][..], &ENDPOINT].concat(),
            [&["delete", "media", "k", "--direct"][..], &BUCKET].concat(),
        ] {
            assert!(
                refusal(&arguments).contains("needs --bucket"),
                "{arguments:?}"
            );
        }
    }

    #[test]
    fn direct_never_takes_the_fleet_from_the_environment() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "r2_cli::r2_direct_tests::environment_probe",
                "--ignored",
            ])
            .env("CELLOBJECTS_BUCKET", "s3://fleet-bucket/tenant-a")
            .env("S3_ENDPOINT", "https://fleet.example")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    #[ignore = "run by direct_never_takes_the_fleet_from_the_environment, with CELLOBJECTS_BUCKET / S3_ENDPOINT set"]
    fn environment_probe() {
        // the environment fills in neither flag for --direct ...
        assert!(refusal(&["list", "media", "--direct"]).contains("needs --bucket"));
        assert!(
            refusal(&[&["list", "media", "--direct"][..], &ENDPOINT].concat())
                .contains("needs --bucket")
        );
        // ... and the fleet bucket named on the command line is refused, with any prefix
        for bucket in [
            "s3://fleet-bucket",
            "s3://fleet-bucket/tenant-a",
            "fleet-bucket/other",
            " s3://fleet-bucket/x",
        ] {
            let error = refusal(
                &[
                    &["list", "media", "--direct", "--bucket", bucket][..],
                    &ENDPOINT,
                ]
                .concat(),
            );
            assert!(error.contains("is the fleet bucket"), "{bucket}: {error}");
        }
        // another bucket is fine; without --direct the environment fills in the fleet as upstream
        assert!(parse(&[&["list", "media", "--direct"][..], &BUCKET, &ENDPOINT].concat()).is_ok());
        let fleet = parse(&["list", "media"]).unwrap().unwrap().fleet;
        assert_eq!(fleet.bucket.as_deref(), Some("s3://fleet-bucket/tenant-a"));
    }

    // ---- a fleet under a prefix (REREVIEW-A L5) ----

    #[test]
    fn direct_takes_no_prefix() {
        for bucket in [
            "s3://fleet/rra",
            "s3://fleet/rra/deploy",
            "s3://ps-media-a/x/",
            "ps-media-a/store",
        ] {
            let error = refusal(
                &[
                    &["list", "media", "--direct", "--bucket", bucket][..],
                    &ENDPOINT,
                ]
                .concat(),
            );
            assert!(error.contains("takes a whole bucket"), "{bucket}: {error}");
        }
        // a trailing slash alone is no prefix
        assert!(parse(
            &[
                &["list", "media", "--direct", "--bucket", "s3://ps-media-a/"][..],
                &ENDPOINT
            ]
            .concat()
        )
        .is_ok());
    }

    /// `fleet_in` over a local store holding `keys`.
    fn fleet_in_keys(keys: &[&str]) -> anyhow::Result<Option<String>> {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::bucket::Bucket::open_dev(&dir.path().join("b.sqlite3")).unwrap();
        crate::r2_store::r2_remote_tests::run(async move {
            for key in keys {
                store.put(key, b"{}".to_vec()).await.unwrap();
            }
            fleet_in(&store).await
        })
    }

    #[test]
    fn fleet_in_normal() {
        assert_eq!(
            fleet_in_keys(&["tenant_media/a.example/x", "tenant_media/b.example/y"]).unwrap(),
            None
        );
        assert_eq!(fleet_in_keys(&[]).unwrap(), None);
        assert_eq!(
            fleet_in_keys(&["deploy/current.json", "cells/x"])
                .unwrap()
                .as_deref(),
            Some("deploy/current.json")
        );
        // the fleet one level down
        assert_eq!(
            fleet_in_keys(&[
                "other/x",
                "rra/deploy/current.json",
                "rra/deploy/rra/1/manifest.json"
            ])
            .unwrap()
            .as_deref(),
            Some("rra/deploy/current.json")
        );
    }

    #[test]
    fn fleet_in_weird() {
        // deploy/ at the root without its pointer (between writes): still a fleet
        assert_eq!(
            fleet_in_keys(&["deploy/rra/1/manifest.json"])
                .unwrap()
                .as_deref(),
            Some("deploy/")
        );
        // a "deploy" OBJECT at the root, a pointer-like key that is not the pointer, two levels down: not one
        assert_eq!(
            fleet_in_keys(&[
                "deploy",
                "x/deploy/current.json.bak",
                "a/b/deploy/current.json"
            ])
            .unwrap(),
            None
        );
        // too many first-level prefixes to look under: refused
        let keys = (0..=FLEET_CHECK_PREFIXES)
            .map(|i| format!("p{i}/k"))
            .collect::<Vec<_>>();
        let keys = keys.iter().map(String::as_str).collect::<Vec<_>>();
        let error = fleet_in_keys(&keys).unwrap_err().to_string();
        assert!(error.contains("cannot check them all"), "{error}");
        // exactly the bound: looked under each
        let keys = (0..FLEET_CHECK_PREFIXES)
            .map(|i| format!("p{i}/k"))
            .collect::<Vec<_>>();
        let keys = keys.iter().map(String::as_str).collect::<Vec<_>>();
        assert_eq!(fleet_in_keys(&keys).unwrap(), None);
    }
}
