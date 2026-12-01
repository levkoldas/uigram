use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    fmt::{self, Write as _},
    fs::File,
    io::{self, BufWriter, Read, Write},
    path::{Path, PathBuf},
    process::Command,
    sync::LazyLock,
    time::{Duration, Instant},
};

use anyhow::{Context, anyhow, bail, ensure};
use proc_macro2::{Span, TokenTree};
use regex::Regex;
use reqwest::blocking::Client;
use scraper::{ElementRef, Html, Selector};
use serde::{Deserialize, Serialize};
use serde_json::ser::Formatter;
use sha2::{Digest, Sha256};
use syn::{
    Expr, Fields, Item, Lit, Meta, Pat, Stmt, Token, TraitItem, Type, ext::IdentExt as _,
    punctuated::Punctuated, spanned::Spanned,
};

use crate::{
    Result,
    process::{Control, capture_bounded},
    root,
};

const TELEGRAM_TL: &str = "https://raw.githubusercontent.com/telegramdesktop/tdesktop/dev/Telegram/SourceFiles/mtproto/scheme/api.tl";
const BOT_CHANGELOG: &str = "https://core.telegram.org/bots/api-changelog.md";
const BOT_API: &str = "https://core.telegram.org/bots/api";
const MAX_DOCUMENT_BYTES: u64 = 8 * 1024 * 1024;
const MAX_METADATA_BYTES: u64 = 16 * 1024 * 1024;
const MAX_COMMAND_STDERR_BYTES: u64 = 256 * 1024;
const DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(30);
const MIN_METHODS: usize = 150;

static VERSION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"Bot API ([0-9]+\.[0-9]+)").expect("valid version pattern"));
static TL_NAME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^([A-Za-z0-9_.]+)(?:#[0-9a-fA-F]+)?(?:\s|=|$)")
        .expect("valid TL definition pattern")
});
static QUERY_FIELD: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^query_id:(flags[0-9]*\.[0-9]+\?)?long$").expect("valid query field pattern")
});

#[derive(clap::Args)]
#[group(skip)]
pub(crate) struct Args {
    #[command(flatten)]
    baseline: BaselineArgs,
    /// Emit the audit summary and both complete inventories as JSON on stdout.
    #[arg(long)]
    json: bool,
    /// Replay saved upstream documents from this directory without network access.
    #[arg(long, conflicts_with = "write", value_name = "DIR")]
    upstream_dir: Option<PathBuf>,
}

#[derive(clap::Args)]
#[group(required = true, multiple = false)]
struct BaselineArgs {
    /// Fail on drift from the checked-in baseline without modifying it.
    #[arg(long)]
    check: bool,
    /// Atomically replace the baseline for an explicitly reviewed upstream change.
    #[arg(long)]
    write: bool,
}

#[derive(Clone, Copy)]
enum Mode {
    Check,
    Write,
}

pub(crate) enum Kind {
    Native,
    Http,
}

enum Upstream {
    Published(Client),
    Saved(PathBuf),
}

impl Upstream {
    fn read(
        &self,
        url: &'static str,
        filename: &str,
        ctl: &Control,
    ) -> Result<(String, Cow<'static, str>)> {
        match self {
            Self::Published(client) => Ok((download(client, url, ctl)?, Cow::Borrowed(url))),
            Self::Saved(dir) => {
                let path = dir.join(filename);
                Ok((read_text(&path, ctl)?, path.display().to_string().into()))
            }
        }
    }
}

pub(crate) fn run(kind: Kind, args: Args, ctl: &Control) -> Result<()> {
    let mode = if args.baseline.write {
        Mode::Write
    } else {
        Mode::Check
    };
    let upstream = match args.upstream_dir {
        Some(dir) => Upstream::Saved(dir),
        None => Upstream::Published(
            Client::builder()
                .https_only(true)
                .redirect(reqwest::redirect::Policy::limited(3))
                .connect_timeout(Duration::from_secs(10))
                .timeout(DOWNLOAD_TIMEOUT)
                .build()
                .context("creating the upstream documentation HTTP client")?,
        ),
    };
    match kind {
        Kind::Native => native(&upstream, mode, args.json, ctl),
        Kind::Http => http(&upstream, mode, args.json, ctl),
    }
}

fn download(client: &Client, url: &str, ctl: &Control) -> Result<String> {
    ctl.check()?;
    let deadline = Instant::now() + DOWNLOAD_TIMEOUT;
    let response = client
        .get(url)
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .with_context(|| format!("downloading {url}"))?;
    ensure!(
        response
            .content_length()
            .is_none_or(|n| n <= MAX_DOCUMENT_BYTES),
        "{url} exceeds the {MAX_DOCUMENT_BYTES}-byte document limit"
    );
    read_document(response, MAX_DOCUMENT_BYTES, url, || {
        ctl.check()?;
        ensure!(
            Instant::now() < deadline,
            "download deadline exceeded: {url}"
        );
        Ok(())
    })
}

fn read_document(
    reader: impl Read,
    limit: u64,
    source: impl fmt::Display,
    mut check: impl FnMut() -> Result<()>,
) -> Result<String> {
    let mut body = Vec::new();
    let mut reader = reader.take(limit + 1);
    let mut chunk = [0; 16 * 1024];
    loop {
        check()?;
        let n = reader
            .read(&mut chunk)
            .with_context(|| format!("reading {source}"))?;
        if n == 0 {
            break;
        }
        ensure!(
            (body.len() + n) as u64 <= limit,
            "{source} exceeds the {limit}-byte document limit"
        );
        body.extend_from_slice(&chunk[..n]);
    }
    check()?;
    String::from_utf8(body).with_context(|| format!("{source} did not return UTF-8"))
}

fn version(text: &str) -> Option<&str> {
    VERSION
        .captures(text)
        .and_then(|capture| capture.get(1))
        .map(|matched| matched.as_str())
}

fn read_text(path: &Path, ctl: &Control) -> Result<String> {
    ctl.check()?;
    let source = path.display();
    // A saved document is a file, not an input stream. Do not block opening a
    // FIFO while waiting for a writer that may never arrive.
    #[cfg(unix)]
    let input = {
        use rustix::fs::{Mode, OFlags, open};
        open(
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::empty(),
        )
        .map(File::from)
    };
    #[cfg(not(unix))]
    let input = File::open(path);
    let input = input.with_context(|| format!("opening {source}"))?;
    let metadata = input
        .metadata()
        .with_context(|| format!("reading metadata for {source}"))?;
    ensure!(metadata.is_file(), "{source} must be a regular file");
    ensure!(
        metadata.len() <= MAX_DOCUMENT_BYTES,
        "{source} exceeds the {MAX_DOCUMENT_BYTES}-byte document limit"
    );
    read_document(input, MAX_DOCUMENT_BYTES, source, || ctl.check())
}

fn command_output(
    command: &mut Command,
    ctl: &Control,
    timeout: Duration,
    stdout_limit: u64,
) -> Result<Vec<u8>> {
    let output = capture_bounded(
        ctl,
        command,
        timeout,
        stdout_limit,
        MAX_COMMAND_STDERR_BYTES,
    )
    .with_context(|| format!("running {command:?}"))?;
    ensure!(
        output.status.success(),
        "{command:?} exited with {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    );
    Ok(output.stdout)
}

#[derive(Deserialize)]
struct Metadata<'a> {
    #[serde(borrow)]
    packages: Vec<Package<'a>>,
    #[serde(borrow)]
    resolve: Resolve<'a>,
}

#[derive(Deserialize)]
struct Package<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
    #[serde(borrow)]
    name: Cow<'a, str>,
    #[serde(borrow)]
    version: Cow<'a, str>,
    #[serde(borrow)]
    manifest_path: Cow<'a, str>,
}

#[derive(Deserialize)]
struct Resolve<'a> {
    #[serde(borrow)]
    root: Cow<'a, str>,
    #[serde(borrow)]
    nodes: Vec<ResolveNode<'a>>,
}

#[derive(Deserialize)]
struct ResolveNode<'a> {
    #[serde(borrow)]
    id: Cow<'a, str>,
    #[serde(borrow)]
    deps: Vec<Dependency<'a>>,
}

#[derive(Deserialize)]
struct Dependency<'a> {
    #[serde(borrow)]
    pkg: Cow<'a, str>,
}

impl<'a> Metadata<'a> {
    fn dependency(&self, parent_id: &str, name: &str) -> Result<&Package<'a>> {
        let parent = self
            .resolve
            .nodes
            .iter()
            .find(|node| node.id == parent_id)
            .with_context(|| {
                format!("Cargo metadata is missing the resolve node for {parent_id}")
            })?;
        let mut packages = self.packages.iter().filter(|package| {
            package.name == name && parent.deps.iter().any(|dep| dep.pkg == package.id)
        });
        let package = packages
            .next()
            .with_context(|| format!("Cargo metadata did not resolve {name} for {parent_id}"))?;
        ensure!(
            packages.next().is_none(),
            "Cargo metadata resolved multiple {name} dependencies for {parent_id}"
        );
        Ok(package)
    }
}

fn cargo_dependency(
    feature: &str,
    direct: &str,
    children: &[&str],
    upstream: &Upstream,
    ctl: &Control,
) -> Result<(PathBuf, String)> {
    let host_output = command_output(
        Command::new("rustc").arg("-vV"),
        ctl,
        Duration::from_secs(10),
        4 * 1024,
    )?;
    let host = std::str::from_utf8(&host_output)
        .context("rustc -vV did not return UTF-8")?
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .filter(|host| !host.is_empty())
        .context("rustc -vV did not report a host target")?;
    let mut command = Command::new("cargo");
    command.current_dir(root()).args([
        "metadata",
        "--locked",
        "--format-version",
        "1",
        "--features",
        feature,
        "--filter-platform",
        host,
    ]);
    if matches!(upstream, Upstream::Saved(_)) {
        command.arg("--offline");
    }
    let output = command_output(
        &mut command,
        ctl,
        Duration::from_secs(120),
        MAX_METADATA_BYTES,
    )?;
    let metadata: Metadata<'_> = serde_json::from_slice(&output)
        .context("parsing Cargo metadata for the Uigram workspace")?;
    let mut package = metadata.dependency(&metadata.resolve.root, direct)?;
    for child in children {
        package = metadata.dependency(&package.id, child)?;
    }
    let manifest = Path::new(package.manifest_path.as_ref());
    let directory = manifest
        .parent()
        .with_context(|| format!("invalid manifest path: {}", manifest.display()))?;
    Ok((directory.to_owned(), package.version.to_string()))
}

// The checked-in SHA-256 values were produced by Python's json.dumps(...,
// sort_keys=True). Maps and sets below are ordered; hashed structs declare
// their fields in key order. This formatter supplies Python's separators and
// ensure_ascii=True escaping (including UTF-16 pairs for non-BMP characters).
struct PythonJson;

impl Formatter for PythonJson {
    fn begin_array_value<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> io::Result<()> {
        if first {
            Ok(())
        } else {
            writer.write_all(b", ")
        }
    }

    fn begin_object_key<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> io::Result<()> {
        self.begin_array_value(writer, first)
    }

    fn begin_object_value<W: ?Sized + Write>(&mut self, writer: &mut W) -> io::Result<()> {
        writer.write_all(b": ")
    }

    fn write_string_fragment<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        fragment: &str,
    ) -> io::Result<()> {
        let mut start = 0;
        for (offset, ch) in fragment.char_indices().filter(|&(_, ch)| ch >= '\u{7f}') {
            writer.write_all(&fragment.as_bytes()[start..offset])?;
            for unit in ch.encode_utf16(&mut [0; 2]) {
                write!(writer, "\\u{unit:04x}")?;
            }
            start = offset + ch.len_utf8();
        }
        writer.write_all(&fragment.as_bytes()[start..])
    }
}

#[derive(Default)]
struct HashWriter(Sha256);

impl Write for HashWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn digest(value: &impl Serialize) -> Result<String> {
    let mut hash = HashWriter::default();
    value.serialize(&mut serde_json::Serializer::with_formatter(
        &mut hash, PythonJson,
    ))?;
    Ok(crate::sha256_hex(hash.0.finalize().into()))
}

fn write_json(mut output: impl Write, report: &impl Serialize) -> Result<()> {
    serde_json::to_writer_pretty(&mut output, report)?;
    output.write_all(b"\n")?;
    output.flush()?;
    Ok(())
}

fn describe_changes(
    path: &mut String,
    saved: &serde_json::Map<String, serde_json::Value>,
    actual: &serde_json::Map<String, serde_json::Value>,
    changes: &mut String,
) -> fmt::Result {
    for (key, old) in saved {
        let length = path.len();
        if length != 0 {
            path.push('.');
        }
        path.push_str(key);
        match actual.get(key) {
            Some(new) if old == new => {}
            Some(serde_json::Value::Object(new)) if let Some(old) = old.as_object() => {
                describe_changes(path, old, new, changes)?;
            }
            Some(new) => write!(changes, "\n  {path}: {old} -> {new}")?,
            None => write!(changes, "\n  {path}: removed (was {old})")?,
        }
        path.truncate(length);
    }
    for (key, new) in actual {
        if !saved.contains_key(key) {
            let separator = if path.is_empty() { "" } else { "." };
            write!(changes, "\n  {path}{separator}{key}: added ({new})")?;
        }
    }
    Ok(())
}

fn baseline(
    path: &Path,
    report: &impl Serialize,
    mode: Mode,
    drift: &str,
    ctl: &Control,
) -> Result<()> {
    ctl.check()?;
    if matches!(mode, Mode::Write) {
        let permissions = match path.symlink_metadata() {
            Ok(metadata) => {
                ensure!(
                    metadata.is_file(),
                    "schema baseline destination must be a regular file: {}",
                    path.display()
                );
                Some(metadata.permissions())
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => {
                return Err(error).with_context(|| format!("checking baseline {}", path.display()));
            }
        };
        let parent = path
            .parent()
            .context("schema baseline has no parent directory")?;
        let mut staged = tempfile::NamedTempFile::new_in(parent)
            .with_context(|| format!("staging baseline {}", path.display()))?;
        write_json(BufWriter::new(staged.as_file_mut()), report)
            .with_context(|| format!("writing staged baseline {}", path.display()))?;
        if let Some(permissions) = permissions {
            staged
                .as_file()
                .set_permissions(permissions)
                .with_context(|| {
                    format!("preserving baseline permissions for {}", path.display())
                })?;
        }
        ctl.check()?;
        staged
            .persist(path)
            .with_context(|| format!("publishing baseline {}", path.display()))?;
        return Ok(());
    }
    let saved: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(&read_text(path, ctl)?)
            .with_context(|| format!("parsing baseline {}", path.display()))?;
    let actual = serde_json::to_value(report)?;
    let actual = actual
        .as_object()
        .context("expected a JSON object report")?;
    if &saved != actual {
        let mut changes = String::new();
        describe_changes(&mut String::new(), &saved, actual, &mut changes)
            .expect("writing to a String is infallible");
        bail!(
            "{drift} ({}):{changes}\nRun with --check --json to capture both current inventories.",
            path.display()
        );
    }
    Ok(())
}

#[derive(PartialEq, Eq, Serialize)]
struct Definition<'a> {
    method: bool,
    signature: Cow<'a, str>,
}

type Definitions<'a> = BTreeMap<&'a str, Definition<'a>>;

fn tl_code(line: &str) -> &str {
    line.split_once("//").map_or(line, |(code, _)| code)
}

fn tl_signature(declaration: &str) -> Cow<'_, str> {
    let body = declaration
        .strip_suffix(';')
        .expect("TL declaration ends with semicolon");
    if body
        .split(' ')
        .all(|word| !word.is_empty() && !word.contains(char::is_whitespace))
    {
        return Cow::Borrowed(declaration);
    }
    let mut signature = String::with_capacity(declaration.len());
    for word in body
        .lines()
        .flat_map(|line| tl_code(line).split_whitespace())
    {
        if !signature.is_empty() {
            signature.push(' ');
        }
        signature.push_str(word);
    }
    signature.push(';');
    Cow::Owned(signature)
}

fn tl_schema<'a>(text: &'a str, source: impl fmt::Display) -> Result<(u32, Definitions<'a>)> {
    let mut layer = None;
    let mut definitions = BTreeMap::new();
    let mut method = false;
    let mut offset = 0;
    let mut pending = None;
    // TL declarations end at semicolons, not at newlines. Keep source offsets
    // so ordinary single-line signatures and names can still borrow the input.
    for (index, line) in text.split_inclusive('\n').enumerate() {
        let (code, comment) = line.split_once("//").unwrap_or((line, ""));
        if !comment.is_empty() && code.trim().is_empty() {
            let mut words = comment.split_whitespace();
            if words.next() == Some("LAYER") {
                let line_number = index + 1;
                ensure!(
                    layer.is_none(),
                    "{source}:{line_number}: duplicate TL layer marker"
                );
                layer = Some(
                    words
                        .next()
                        .filter(|number| number.bytes().all(|byte| byte.is_ascii_digit()))
                        .filter(|_| words.next().is_none())
                        .and_then(|number| number.parse().ok())
                        .with_context(|| {
                            format!("{source}:{line_number}: invalid TL layer marker")
                        })?,
                );
            }
        }
        let mut end = offset;
        offset += line.len();
        for part in code.split_inclusive(';') {
            end += part.len();
            let mut part = part.trim_start();
            let section = part
                .strip_prefix("---functions---")
                .map(|rest| (true, rest))
                .or_else(|| part.strip_prefix("---types---").map(|rest| (false, rest)));
            if let Some((next_method, rest)) = section {
                if let Some((_, line_number)) = pending {
                    bail!(
                        "{source}:{line_number}: missing ';' after TL definition before section marker"
                    );
                }
                method = next_method;
                part = rest.trim_start();
            }
            if part.is_empty() {
                continue;
            }
            let (start, line_number) = *pending.get_or_insert((end - part.len(), index + 1));
            if !part.ends_with(';') {
                continue;
            }
            let declaration = &text[start..end];
            let first_line = declaration.lines().next().expect("nonempty TL declaration");
            let name = TL_NAME
                .captures(tl_code(first_line).trim_end())
                .and_then(|capture| capture.get(1))
                .with_context(|| format!("{source}:{line_number}: invalid TL definition name"))?
                .as_str();
            let signature = tl_signature(declaration);
            // A missing semicolon between two declarations would otherwise
            // silently fold the second declaration into the first signature.
            ensure!(
                signature.split_once('=').is_some_and(|(_, result)| {
                    !result.contains('=') && !result.trim_end_matches(';').trim().is_empty()
                }),
                "{source}:{line_number}: expected one TL result type per declaration"
            );
            match definitions.entry(name) {
                Entry::Vacant(entry) => {
                    entry.insert(Definition { method, signature });
                }
                Entry::Occupied(_) => {
                    bail!("{source}:{line_number}: duplicate TL definition {name}");
                }
            }
            pending = None;
        }
    }
    if let Some((_, line_number)) = pending {
        bail!("{source}:{line_number}: missing ';' after TL definition");
    }
    let layer = layer.with_context(|| format!("{source}: missing TL layer marker"))?;
    ensure!(
        definitions.values().any(|item| item.method)
            && definitions.values().any(|item| !item.method),
        "{source}: expected both TL constructors and methods"
    );
    Ok((layer, definitions))
}

#[derive(Clone, Copy)]
enum Matcher {
    Qts,
    Query,
}

impl Matcher {
    fn function(self) -> &'static str {
        match self {
            Self::Qts => "qts",
            Self::Query => "query_id",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::Qts => "Native secondary receiver",
            Self::Query => "Native query identity matcher",
        }
    }
}

// Constructors with non-optional query IDs return Some(payload.query_id);
// optional IDs must be forwarded directly, as qts values inside Some(match) are.
fn expected_variants(definitions: &Definitions<'_>, kind: Matcher) -> BTreeMap<String, bool> {
    let mut expected = BTreeMap::new();
    for (&name, definition) in definitions {
        let Some(variant) = name.strip_prefix("update") else {
            continue;
        };
        let Some((arguments, result)) = definition.signature.rsplit_once('=') else {
            continue;
        };
        if definition.method || result.trim() != "Update;" {
            continue;
        }
        let mut fields = arguments.split_whitespace().skip(1);
        match kind {
            Matcher::Qts if fields.any(|field| field == "qts:int") => {
                expected.insert(variant.to_owned(), false);
            }
            // These are notifications about an earlier request, not new queries.
            Matcher::Query
                if !matches!(
                    name,
                    "updateWebViewResultSent" | "updateJoinChatWebViewDecision"
                ) =>
            {
                if let Some(field) = fields.find(|field| QUERY_FIELD.is_match(field)) {
                    expected.insert(
                        variant.replace("JSONQuery", "Jsonquery"),
                        field == "query_id:long",
                    );
                }
            }
            _ => {}
        }
    }
    expected
}

fn rust_file(source: &str, label: &str) -> Result<syn::File> {
    syn::parse_file(source).map_err(|error| anyhow!("{label}: {error}"))
}

fn ungroup(expr: &Expr) -> &Expr {
    match expr {
        Expr::Paren(paren) => ungroup(&paren.expr),
        Expr::Group(group) => ungroup(&group.expr),
        Expr::Block(block) if block.label.is_none() && block.attrs.is_empty() => {
            match block.block.stmts.as_slice() {
                [Stmt::Expr(expr, None)] => ungroup(expr),
                _ => expr,
            }
        }
        _ => expr,
    }
}

fn named<I: ?Sized>(expr: &Expr, name: &I) -> bool
where
    syn::Ident: PartialEq<I>,
{
    matches!(ungroup(expr), Expr::Path(path) if path.qself.is_none() && path.path.is_ident(name))
}

fn some_arg(expr: &Expr) -> Option<&Expr> {
    match ungroup(expr) {
        Expr::Call(call) if named(&call.func, "Some") && call.args.len() == 1 => call.args.first(),
        _ => None,
    }
}

fn native_matcher(source: &str, label: &str, kind: Matcher) -> Result<BTreeMap<String, bool>> {
    let function = kind.function();
    let file = rust_file(source, label)?;
    let mut matching = file.items.iter().filter_map(|item| match item {
        Item::Fn(item) if item.sig.ident == function => Some(item),
        _ => None,
    });
    let item = matching
        .next()
        .with_context(|| format!("{label}: missing fn {function}"))?;
    ensure!(
        matching.next().is_none(),
        "{label}: multiple definitions of fn {function}"
    );
    let Some((Stmt::Expr(tail, None), imports)) = item.block.stmts.split_last() else {
        bail!("{label}: fn {function} must return its update match expression");
    };
    ensure!(
        imports
            .iter()
            .all(|stmt| matches!(stmt, Stmt::Item(Item::Use(_)))),
        "{label}: fn {function} must not execute statements before the update match"
    );
    let expr = match kind {
        Matcher::Qts => some_arg(tail)
            .with_context(|| format!("{label}: fn {function} must return Some(match ... )"))?,
        Matcher::Query => tail,
    };
    let Expr::Match(matcher) = ungroup(expr) else {
        bail!("{label}: fn {function} must match on its update argument");
    };
    ensure!(
        matches!(item.sig.inputs.first(), Some(syn::FnArg::Typed(arg))
            if matches!(arg.pat.as_ref(), Pat::Ident(binding)
                if named(&matcher.expr, &binding.ident))),
        "{label}: fn {function} must match on its update argument"
    );
    let mut variants = BTreeMap::new();
    let mut fallback = false;
    for (index, arm) in matcher.arms.iter().enumerate() {
        ensure!(
            !arm.attrs
                .iter()
                .any(|attr| { attr.path().is_ident("cfg") || attr.path().is_ident("cfg_attr") }),
            "{label}: fn {function} has a conditional match arm"
        );
        ensure!(
            !matches!(&arm.pat, Pat::Guard(_)),
            "{label}: fn {function} has a guarded match arm"
        );
        if matches!(&arm.pat, Pat::Wild(_)) {
            let valid = match kind {
                Matcher::Qts => matches!(ungroup(&arm.body), Expr::Return(ret)
                    if ret.expr.as_deref().is_some_and(|expr| named(expr, "None"))),
                Matcher::Query => named(&arm.body, "None"),
            };
            ensure!(
                valid && index + 1 == matcher.arms.len(),
                "{label}: fn {function} needs a final wildcard returning None"
            );
            fallback = true;
            continue;
        }
        let Pat::TupleStruct(variant) = &arm.pat else {
            bail!("{label}: fn {function} expected an update variant or wildcard arm");
        };
        let name = &variant
            .path
            .segments
            .last()
            .context("empty variant path")?
            .ident;
        let Some(Pat::Ident(binding)) = variant.elems.first() else {
            bail!("{label}: fn {function} must bind the payload of {name}");
        };
        ensure!(
            variant.elems.len() == 1 && binding.subpat.is_none(),
            "{label}: fn {function} must bind only the payload of {name}"
        );
        let wrapped = some_arg(&arm.body);
        let value = wrapped.unwrap_or(&arm.body);
        ensure!(
            matches!(ungroup(value), Expr::Field(field)
                if matches!(&field.member, syn::Member::Named(member) if member == function)
                    && named(&field.base, &binding.ident)),
            "{label}: fn {function} must read {name}'s {function} field"
        );
        match variants.entry(name.to_string()) {
            Entry::Vacant(entry) => {
                entry.insert(wrapped.is_some());
            }
            Entry::Occupied(_) => {
                bail!("{label}: fn {function} has multiple arms for {name}");
            }
        }
    }
    ensure!(
        fallback,
        "{label}: fn {function} is missing its wildcard returning None"
    );
    Ok(variants)
}

fn verify_matcher(
    definitions: &Definitions<'_>,
    source: &str,
    path: &str,
    kind: Matcher,
) -> Result<usize> {
    let expected = expected_variants(definitions, kind);
    let implemented = native_matcher(source, path, kind)?;
    if expected != implemented {
        let missing: Vec<_> = expected
            .keys()
            .filter(|name| !implemented.contains_key(*name))
            .collect();
        let stale: Vec<_> = implemented
            .keys()
            .filter(|name| !expected.contains_key(*name))
            .collect();
        let wrong_wrapping: Vec<_> = expected
            .iter()
            .filter(|(name, wrapped)| {
                implemented
                    .get(*name)
                    .is_some_and(|value| value != *wrapped)
            })
            .map(|(name, _)| name)
            .collect();
        bail!(
            "{path}: {} differs from published schema: missing={missing:?}, stale={stale:?}, wrong_wrapping={wrong_wrapping:?}",
            kind.label()
        );
    }
    Ok(expected.len())
}

#[derive(Serialize)]
struct NativeReport<'a> {
    grammers_version: &'a str,
    grammers_layer: u32,
    grammers_schema_sha256: String,
    telegram_development_layer: u32,
    telegram_schema_sha256: String,
    bot_api_version: &'a str,
    upstream_url: &'static str,
    bot_api_url: &'static str,
    missing_methods: Vec<&'a str>,
    changed_methods: Vec<&'a str>,
    missing_types: Vec<&'a str>,
    changed_types: Vec<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    extra_methods: Vec<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    extra_types: Vec<&'a str>,
    note: &'static str,
}

#[derive(Serialize)]
struct NativeAudit<'a> {
    summary: &'a NativeReport<'a>,
    qts_constructors: usize,
    query_constructors: usize,
    grammers: &'a Definitions<'a>,
    telegram_development: &'a Definitions<'a>,
}

fn native_report<'a>(
    grammers_version: &'a str,
    local_layer: u32,
    local_defs: &'a Definitions<'_>,
    upstream_layer: u32,
    upstream_defs: &'a Definitions<'_>,
    bot_api_version: &'a str,
) -> Result<NativeReport<'a>> {
    let mut report = NativeReport {
        grammers_version,
        grammers_layer: local_layer,
        grammers_schema_sha256: digest(local_defs)?,
        telegram_development_layer: upstream_layer,
        telegram_schema_sha256: digest(upstream_defs)?,
        bot_api_version,
        upstream_url: TELEGRAM_TL,
        bot_api_url: BOT_CHANGELOG,
        missing_methods: Vec::new(),
        changed_methods: Vec::new(),
        missing_types: Vec::new(),
        changed_types: Vec::new(),
        extra_methods: Vec::new(),
        extra_types: Vec::new(),
        note: "Development schema coverage is distinct from bot permission and framework wrapper coverage.",
    };
    // Both maps are ordered by TL name, so each entry needs only one visit.
    let mut local = local_defs.iter().peekable();
    let mut push_extra = |name, definition: &Definition<'_>| {
        if definition.method {
            report.extra_methods.push(name);
        } else {
            report.extra_types.push(name);
        }
    };
    for (&name, definition) in upstream_defs {
        while let Some((&local_name, local_definition)) = local.next_if(|entry| *entry.0 < name) {
            push_extra(local_name, local_definition);
        }
        let matching = local.next_if(|entry| *entry.0 == name);
        match (matching, definition.method) {
            (None, true) => report.missing_methods.push(name),
            (None, false) => report.missing_types.push(name),
            (Some((_, local)), true) if local != definition => report.changed_methods.push(name),
            (Some((_, local)), false) if local != definition => report.changed_types.push(name),
            _ => {}
        }
    }
    for (&name, definition) in local {
        push_extra(name, definition);
    }
    Ok(report)
}

fn native(upstream: &Upstream, mode: Mode, json: bool, ctl: &Control) -> Result<()> {
    // This is the package reexported as grammers_client::tl by the receiver.
    let (directory, grammers_version) = cargo_dependency(
        "telegram",
        "grammers-client",
        &["grammers-tl-types"],
        upstream,
        ctl,
    )?;
    let local_path = directory.join("tl/api.tl");
    let local = read_text(&local_path, ctl)?;
    let (local_layer, local_defs) = tl_schema(&local, local_path.display())?;
    let verify = |path: &str, kind| {
        verify_matcher(
            &local_defs,
            &read_text(&root().join(path), ctl)?,
            path,
            kind,
        )
    };
    let qts_constructors = verify("src/telegram/receiver.rs", Matcher::Qts)?;
    let query_constructors = verify("src/telegram/updates/identity.rs", Matcher::Query)?;
    let (development, source) = upstream.read(TELEGRAM_TL, "api.tl", ctl)?;
    let (upstream_layer, upstream_defs) = tl_schema(&development, &source)?;
    let (changelog, source) = upstream.read(BOT_CHANGELOG, "api-changelog.md", ctl)?;
    let bot_version =
        version(&changelog).with_context(|| format!("{source}: Bot API version not found"))?;
    let report = native_report(
        &grammers_version,
        local_layer,
        &local_defs,
        upstream_layer,
        &upstream_defs,
        bot_version,
    )?;
    ctl.check()?;
    if json {
        write_json(
            BufWriter::new(io::stdout().lock()),
            &NativeAudit {
                summary: &report,
                qts_constructors,
                query_constructors,
                grammers: &local_defs,
                telegram_development: &upstream_defs,
            },
        )?;
    }
    baseline(
        &root().join("tools/schema-baselines/native.json"),
        &report,
        mode,
        "Telegram or Grammers schema changed; review capabilities before updating the baseline",
        ctl,
    )?;
    if !json {
        println!(
            "Grammers {grammers_version} layer {local_layer}; Telegram development layer {upstream_layer}; Bot API {bot_version}"
        );
        println!(
            "Native matcher coverage: {qts_constructors} qts and {query_constructors} incoming query constructors"
        );
        println!(
            "TL comparison: {} missing from Grammers, {} changed, {} only in Grammers",
            report.missing_methods.len() + report.missing_types.len(),
            report.changed_methods.len() + report.changed_types.len(),
            report.extra_methods.len() + report.extra_types.len()
        );
    }
    Ok(())
}

#[derive(Serialize)]
struct Parameter<'a> {
    required: bool,
    #[serde(rename = "type")]
    kind: Cow<'a, str>,
}

type Parameters<'a> = BTreeMap<String, Parameter<'a>>;
type Inventory<'a> = BTreeMap<String, Parameters<'a>>;

#[derive(Serialize)]
struct SdkInventory<'a> {
    methods: BTreeSet<String>,
    params: Inventory<'a>,
}

fn name_in_heading(text: &str) -> bool {
    matches!(text.as_bytes(), [first, rest @ ..]
        if first.is_ascii_lowercase() && !rest.is_empty() && rest.iter().all(u8::is_ascii_alphanumeric))
}

fn element_text(element: ElementRef<'_>) -> Cow<'_, str> {
    let mut nodes = element.text();
    let Some(first) = nodes.next() else {
        return Cow::Borrowed("");
    };
    let Some(second) = nodes.next() else {
        return Cow::Borrowed(first.trim());
    };
    let mut text = String::with_capacity(first.len() + second.len());
    text.push_str(first);
    text.push_str(second);
    for node in nodes {
        text.push_str(node);
    }
    text.truncate(text.trim_end().len());
    let leading = text.len() - text.trim_start().len();
    text.drain(..leading);
    Cow::Owned(text)
}

fn table_cells(row: ElementRef<'_>) -> impl Iterator<Item = ElementRef<'_>> {
    row.child_elements()
        .filter(|cell| matches!(cell.value().name(), "td" | "th"))
}

fn official_parameters(
    table: ElementRef<'_>,
    name: &str,
    fields: &mut Parameters<'_>,
) -> Result<()> {
    // HTML parsing inserts a tbody around rows written directly inside a table.
    // Follow those row groups rather than walking through tables in descriptions.
    let mut rows = table
        .child_elements()
        .filter(|group| matches!(group.value().name(), "thead" | "tbody" | "tfoot"))
        .flat_map(|group| group.child_elements())
        .filter(|row| row.value().name() == "tr");
    let Some(header) = rows.next() else {
        return Ok(());
    };
    let mut columns = [None; 3];
    let mut duplicate_column = false;
    for (index, cell) in table_cells(header).enumerate() {
        let column = match element_text(cell).as_ref() {
            "Parameter" => &mut columns[0],
            "Type" => &mut columns[1],
            "Required" => &mut columns[2],
            _ => continue,
        };
        duplicate_column |= column.replace(index).is_some();
    }
    if columns[0].is_none() {
        return Ok(());
    }
    let [Some(field), Some(kind), Some(required)] = columns else {
        bail!("official Bot API method {name} has an unexpected parameter table header");
    };
    ensure!(
        !duplicate_column,
        "official Bot API method {name} has duplicate parameter table columns"
    );
    let columns = [field, kind, required];
    for row in rows {
        let mut values = [None, None, None];
        for (index, cell) in table_cells(row).enumerate() {
            if let Some(column) = columns.iter().position(|&column| column == index) {
                values[column] = Some(element_text(cell));
            }
        }
        let [Some(field), Some(kind), Some(required)] = values else {
            bail!(
                "official Bot API method {name}: expected parameter, type and requiredness cells"
            );
        };
        ensure!(
            !field.is_empty() && !kind.is_empty(),
            "official Bot API method {name}: empty parameter name or type"
        );
        let required = if required.eq_ignore_ascii_case("yes") {
            true
        } else if required.eq_ignore_ascii_case("optional") {
            false
        } else {
            bail!(
                "official Bot API method {name}, parameter {field}: unknown requiredness {required:?}"
            );
        };
        match fields.entry(field.into_owned()) {
            Entry::Vacant(entry) => {
                entry.insert(Parameter {
                    required,
                    kind: Cow::Owned(kind.into_owned()),
                });
            }
            Entry::Occupied(entry) => {
                bail!(
                    "official Bot API method {name} repeats parameter {}",
                    entry.key()
                );
            }
        }
    }
    Ok(())
}

fn official_inventory(text: &str) -> Result<(String, Inventory<'static>)> {
    let document = Html::parse_document(text);
    let content = Selector::parse("#dev_page_content").expect("valid content selector");
    // Complete pages include site navigation; saved excerpts may omit the wrapper.
    let content = document
        .select(&content)
        .next()
        .unwrap_or_else(|| document.root_element());
    let api_version = content
        .text()
        .find_map(version)
        .context("Bot API version not found")?
        .to_owned();
    let elements = Selector::parse("h3, h4, table").expect("valid heading/table selector");
    let mut methods = BTreeMap::new();
    let mut store_method = |method| -> Result<()> {
        if let Some((name, fields)) = method {
            match methods.entry(name) {
                Entry::Vacant(entry) => {
                    entry.insert(fields);
                }
                Entry::Occupied(entry) => {
                    bail!(
                        "official Bot API HTML repeats method heading {}",
                        entry.key()
                    );
                }
            }
        }
        Ok(())
    };
    let mut current = None;
    for element in content.select(&elements) {
        if element
            .ancestors()
            .filter_map(ElementRef::wrap)
            .any(|ancestor| ancestor.value().name() == "table")
        {
            continue;
        }
        match element.value().name() {
            "h3" => store_method(current.take())?,
            "h4" => {
                store_method(current.take())?;
                let name = element_text(element);
                if name_in_heading(&name) {
                    current = Some((name.into_owned(), BTreeMap::new()));
                }
            }
            "table" if let Some((name, fields)) = &mut current => {
                official_parameters(element, name, fields)?;
            }
            _ => {}
        }
    }
    store_method(current)?;
    Ok((api_version, methods))
}

const SDK_DISPATCHERS: &[&str] = &[
    "request",
    "request_with_possible_form_data",
    "request_with_form_data",
];

fn sdk_endpoint(item: &syn::TraitItemFn) -> Result<String> {
    let error = || {
        anyhow!(
            "SDK trait_async.rs: fn {} must end with an awaited request with a literal method name",
            item.sig.ident
        )
    };
    let Some(Stmt::Expr(tail, None)) = item.default.as_ref().and_then(|body| body.stmts.last())
    else {
        return Err(error());
    };
    let Expr::Await(comp) = ungroup(tail) else {
        return Err(error());
    };
    let Expr::MethodCall(call) = ungroup(&comp.base) else {
        return Err(error());
    };
    ensure!(
        named(&call.receiver, "self") && SDK_DISPATCHERS.iter().any(|&name| call.method == name),
        error()
    );
    match call.args.first().map(ungroup) {
        Some(Expr::Lit(expr)) if let Lit::Str(name) = &expr.lit => Ok(name.value()),
        _ => Err(error()),
    }
}

fn sdk_methods(source: &str) -> Result<BTreeSet<String>> {
    let file = rust_file(source, "SDK trait_async.rs")?;
    let api = file
        .items
        .into_iter()
        .find_map(|item| match item {
            Item::Trait(item) if item.ident == "AsyncTelegramApi" => Some(item),
            _ => None,
        })
        .context("SDK trait_async.rs does not define AsyncTelegramApi")?;
    let mut methods = BTreeSet::new();
    for item in api.items {
        let method = match item {
            TraitItem::Macro(item)
                if ["request", "request_nb", "request_f"]
                    .iter()
                    .any(|name| item.mac.path.is_ident(*name)) =>
            {
                let mut tokens = item.mac.tokens.into_iter();
                let (Some(TokenTree::Ident(name)), Some(TokenTree::Punct(comma)), Some(_)) =
                    (tokens.next(), tokens.next(), tokens.next())
                else {
                    bail!("SDK trait_async.rs: malformed request macro");
                };
                ensure!(
                    comma.as_char() == ',',
                    "SDK trait_async.rs: malformed request macro"
                );
                name.to_string()
            }
            TraitItem::Fn(item) if item.sig.asyncness.is_some() => {
                if SDK_DISPATCHERS.iter().any(|&name| item.sig.ident == name) {
                    continue;
                }
                sdk_endpoint(&item)?
            }
            _ => continue,
        };
        ensure!(
            !methods.contains(&method),
            "SDK repeats async method {method}"
        );
        methods.insert(method);
    }
    Ok(methods)
}

fn rename_literal(meta: &syn::MetaNameValue) -> Result<String> {
    match &meta.value {
        Expr::Lit(expr) if let Lit::Str(name) = &expr.lit => Ok(name.value()),
        _ => bail!("expected a string literal for a serde rename"),
    }
}

fn serde_rename(attributes: &[syn::Attribute]) -> Result<Option<String>> {
    let mut rename = None;
    for attr in attributes
        .iter()
        .filter(|attr| attr.path().is_ident("serde"))
    {
        let meta = attr
            .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
            .map_err(|error| anyhow!("invalid serde attribute: {error}"))?;
        for entry in meta
            .into_iter()
            .filter(|item| item.path().is_ident("rename"))
        {
            let name = match entry {
                Meta::NameValue(entry) => Some(rename_literal(&entry)?),
                Meta::List(entry) => {
                    let renames = entry
                        .parse_args_with(
                            Punctuated::<syn::MetaNameValue, Token![,]>::parse_terminated,
                        )
                        .map_err(|error| anyhow!("invalid directional serde rename: {error}"))?;
                    let mut serialize = None;
                    for direction in renames {
                        if direction.path.is_ident("serialize") {
                            ensure!(serialize.is_none(), "duplicate serde serialize rename");
                            serialize = Some(rename_literal(&direction)?);
                        } else {
                            ensure!(
                                direction.path.is_ident("deserialize"),
                                "unknown serde rename direction"
                            );
                        }
                    }
                    serialize
                }
                Meta::Path(_) => bail!("serde rename is missing its value"),
            };
            if let Some(name) = name {
                ensure!(rename.is_none(), "duplicate serde rename");
                rename = Some(name);
            }
        }
    }
    Ok(rename)
}

fn optional(ty: &Type) -> bool {
    match ty {
        Type::Path(ty) if ty.qself.is_none() => ty.path.segments.last().is_some_and(|part| {
            part.ident == "Option"
                && matches!(part.arguments, syn::PathArguments::AngleBracketed(_))
        }),
        Type::Paren(ty) => optional(&ty.elem),
        Type::Group(ty) => optional(&ty.elem),
        _ => false,
    }
}

fn type_spelling(source: &str, span: Span) -> Option<&str> {
    source
        .get(span.byte_range())
        .filter(|text| !text.is_empty())
}

fn sdk_parameters(source: &str) -> Result<Inventory<'_>> {
    let file = rust_file(source, "SDK methods.rs")?;
    // syn excludes these file prefixes from the offsets it gives to proc_macro2.
    let source = source.strip_prefix('\u{feff}').unwrap_or(source);
    let source = &source[file.shebang.as_ref().map_or(0, String::len)..];
    let mut params = BTreeMap::new();
    for item in file.items {
        let Item::Struct(item) = item else { continue };
        let name = item.ident.to_string();
        if !name.ends_with("Params") || !matches!(item.vis, syn::Visibility::Public(_)) {
            continue;
        }
        let Fields::Named(named) = item.fields else {
            bail!("SDK {name}: expected a struct with named parameter fields");
        };
        let mut fields = BTreeMap::new();
        for field in named.named {
            let ident = field.ident.as_ref().context("unnamed SDK parameter")?;
            let renamed =
                serde_rename(&field.attrs).with_context(|| format!("SDK {name}.{ident}"))?;
            let field_name = renamed.unwrap_or_else(|| ident.unraw().to_string());
            let kind = type_spelling(source, field.ty.span()).with_context(|| {
                format!("SDK {name}.{ident}: cannot locate field type in source")
            })?;
            let parameter = Parameter {
                required: !optional(&field.ty),
                kind: kind.into(),
            };
            match fields.entry(field_name) {
                Entry::Vacant(entry) => {
                    entry.insert(parameter);
                }
                Entry::Occupied(entry) => {
                    bail!("SDK {name} repeats parameter {}", entry.key());
                }
            }
        }
        match params.entry(name) {
            Entry::Vacant(entry) => {
                entry.insert(fields);
            }
            Entry::Occupied(entry) => {
                bail!("SDK repeats parameter struct {}", entry.key());
            }
        }
    }
    Ok(params)
}

#[derive(Serialize)]
struct Differences<'a> {
    missing: Vec<&'a str>,
    extra: Vec<&'a str>,
    required_mismatch: Vec<&'a str>,
}

fn parameter_differences<'a>(
    official: &'a Inventory<'_>,
    sdk: &'a Inventory<'_>,
) -> BTreeMap<&'a str, Differences<'a>> {
    let mut differences = BTreeMap::new();
    let mut params_name = String::new();
    for (method, fields) in official {
        params_name.clear();
        params_name.push(char::from(method.as_bytes()[0].to_ascii_uppercase()));
        params_name.push_str(&method[1..]);
        params_name.push_str("Params");
        let local = sdk.get(&params_name);
        let mut difference = Differences {
            missing: Vec::new(),
            extra: Vec::new(),
            required_mismatch: Vec::new(),
        };
        for (name, param) in fields {
            match local.and_then(|local| local.get(name)) {
                None => difference.missing.push(name),
                Some(local) if local.required != param.required => {
                    difference.required_mismatch.push(name);
                }
                Some(_) => {}
            }
        }
        if let Some(local) = local {
            difference.extra.extend(
                local
                    .keys()
                    .filter(|name| !fields.contains_key(*name))
                    .map(String::as_str),
            );
        }
        if !difference.missing.is_empty()
            || !difference.extra.is_empty()
            || !difference.required_mismatch.is_empty()
        {
            differences.insert(method.as_str(), difference);
        }
    }
    differences
}

#[derive(Serialize)]
struct HttpReport<'a> {
    official_url: &'static str,
    bot_api_version: &'a str,
    sdk: &'static str,
    sdk_version: &'a str,
    official_method_count: usize,
    sdk_method_count: usize,
    official_inventory_sha256: String,
    sdk_inventory_sha256: String,
    missing_methods: Vec<&'a str>,
    extra_methods: Vec<&'a str>,
    parameter_differences: BTreeMap<&'a str, Differences<'a>>,
    note: &'static str,
}

#[derive(Serialize)]
struct HttpAudit<'a> {
    summary: &'a HttpReport<'a>,
    official: &'a Inventory<'a>,
    sdk: &'a SdkInventory<'a>,
}

fn http_report<'a>(
    official: &'a Inventory<'_>,
    sdk: &'a SdkInventory<'_>,
    bot_api_version: &'a str,
    sdk_version: &'a str,
) -> Result<HttpReport<'a>> {
    Ok(HttpReport {
        official_url: BOT_API,
        bot_api_version,
        sdk: "frankenstein",
        sdk_version,
        official_method_count: official.len(),
        sdk_method_count: sdk.methods.len(),
        official_inventory_sha256: digest(official)?,
        sdk_inventory_sha256: digest(sdk)?,
        missing_methods: official
            .keys()
            .filter(|name| !sdk.methods.contains(*name))
            .map(String::as_str)
            .collect(),
        extra_methods: sdk
            .methods
            .iter()
            .filter(|name| !official.contains_key(*name))
            .map(String::as_str)
            .collect(),
        parameter_differences: parameter_differences(official, &sdk.params),
        note: "Structural method/parameter audit only; SDK availability is distinct from renderer coverage, semantic validation and live-account verification.",
    })
}

fn http(upstream: &Upstream, mode: Mode, json: bool, ctl: &Control) -> Result<()> {
    let (directory, sdk_version) = cargo_dependency("bot-api", "frankenstein", &[], upstream, ctl)?;
    let source = directory.join("src");
    let methods = read_text(&source.join("methods.rs"), ctl)?;
    let sdk = SdkInventory {
        methods: sdk_methods(&read_text(&source.join("trait_async.rs"), ctl)?)?,
        params: sdk_parameters(&methods)?,
    };
    let (source, bot_api_version, official) = {
        let (html, source) = upstream.read(BOT_API, "bot-api.html", ctl)?;
        let (bot_api_version, official) =
            official_inventory(&html).with_context(|| format!("parsing {source}"))?;
        (source, bot_api_version, official)
    };
    ensure!(
        official.len() >= MIN_METHODS && sdk.methods.len() >= MIN_METHODS,
        "{source}: method inventory unexpectedly small (official: {}, SDK: {}; expected at least {MIN_METHODS} each); inspect parser/upstream format",
        official.len(),
        sdk.methods.len()
    );
    let report = http_report(&official, &sdk, &bot_api_version, &sdk_version)?;
    ctl.check()?;
    if json {
        write_json(
            BufWriter::new(io::stdout().lock()),
            &HttpAudit {
                summary: &report,
                official: &official,
                sdk: &sdk,
            },
        )?;
    }
    baseline(
        &root().join("tools/schema-baselines/bot-api.json"),
        &report,
        mode,
        "Bot API/SDK inventory changed; review gaps before updating baseline",
        ctl,
    )?;
    if !json {
        println!(
            "Bot API {} ({} methods); {} {} ({} methods)",
            report.bot_api_version,
            report.official_method_count,
            report.sdk,
            report.sdk_version,
            report.sdk_method_count
        );
        println!(
            "SDK gaps: {} missing methods, {} extra methods, {} methods with parameter differences",
            report.missing_methods.len(),
            report.extra_methods.len(),
            report.parameter_differences.len()
        );
    }
    Ok(())
}
