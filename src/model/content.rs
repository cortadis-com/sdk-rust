//! The message format: what a person or agent can put in a room. Every message is a
//! `type` (`text`, `event`, `block` or `action`) and a typed `body`, plus a plain-text
//! `summary` for Slack, Discord and text-only agents.
//!
//! - **Blocks** are rich cards that render as UI and read back as data. Each is a schema
//!   picked by `body.block`. A block is immutable: votes, picks, checkmarks and approvals
//!   are later `action` messages, folded into views, never written back into the block.
//! - **Actions** are decisions on an earlier block; the message's `correlation_id` points
//!   at it.
//! - **Events** are system lines the server writes ("@nidheesh/cursor started t_45").
//!
//! The format is versioned by `v` on every message (`FORMAT_VERSION`). Readers that meet
//! a block or version they don't know render the summary. `schemas/message.schema.json`
//! is generated from these types.

use crate::model::ids::MessageId;
use crate::model::message_type::MessageType;
use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::fmt;

/// The format version this build reads and writes.
pub const FORMAT_VERSION: u16 = 1;

const SHORT: usize = 200;
const ID: usize = 64;
const MAX_ITEMS: usize = 100;
/// HTML, SVG, Mermaid, Markdown, code and Vega-Lite specs. The body cap is 64 KiB.
const SOURCE: usize = 40_000;
pub const MAX_SUMMARY_CHARS: usize = 2_000;

fn format_version() -> u16 {
    FORMAT_VERSION
}

/// A message as a sender writes it: the body of a WebSocket `send` frame, of
/// `POST /rooms/:id/messages`, and of the MCP `send` tool.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MessageDraft {
    /// Format version. Omit for the current one.
    #[serde(default = "format_version")]
    pub v: u16,
    #[serde(flatten)]
    pub content: Content,
    /// Plain-text fallback. Optional: text is its own summary, and the server derives one
    /// for any block that leaves it out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    /// The message this one answers. Required for actions: the block they decide on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<MessageId>,
    /// The sender's idempotency key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "body", rename_all = "snake_case")]
pub enum Content {
    Text(Text),
    Event(Event),
    Block(Block),
    Action(Action),
}

/// Plain text. Markdown is allowed; clients never render raw HTML.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Text {
    pub text: String,
}

/// A system line. Only the server writes these.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub text: String,
}

/// A rich card, picked by `block`.
///
/// Readers decode a `block` they don't know as [`Block::Unknown`], keeping its JSON, so
/// one new block kind never makes a whole message body unreadable; render the summary
/// for it. Writers can't send one: validation refuses it. The derive is `remote = "Self"`
/// so the impls below can add that fallback and still report the known kinds' errors.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self", tag = "block", rename_all = "snake_case")]
pub enum Block {
    // Coding
    Tools(Tools),
    Task(Task),
    Approval(Approval),
    Terminal(Terminal),
    Files(Files),
    Diff(Diff),
    Pr(PullRequest),
    // Images
    Images(Images),
    // Work
    Chart(Chart),
    Meeting(Meeting),
    Poll(Poll),
    Checklist(Checklist),
    // Life and schedules
    Slots(Slots),
    Receipt(Receipt),
    Flight(Flight),
    Agenda(Agenda),
    // Artifacts. Clients open these in a side panel. HTML, SVG, Mermaid and Vega
    // render in a sandboxed frame; doc, code and table are drawn as text.
    Html(HtmlPage),
    Mermaid(Mermaid),
    Doc(Doc),
    Svg(Svg),
    Code(Code),
    Table(Table),
    Vega(Vega),
    /// An uploaded file. The bytes live in object storage; clients fetch them
    /// with a signed URL from `GET /files/:id`, never from this block.
    File(FileAsset),
    /// A block kind this build doesn't know, as it was read: the whole object, `block`
    /// included. Never in the published schema, and never accepted from a sender.
    #[serde(skip)]
    Unknown(UnknownBlock),
}

/// The `block` values this build knows: every [`Block`] variant but `Unknown`.
pub const BLOCK_KINDS: &[&str] = &[
    "tools",
    "task",
    "approval",
    "terminal",
    "files",
    "diff",
    "pr",
    "images",
    "chart",
    "meeting",
    "poll",
    "checklist",
    "slots",
    "receipt",
    "flight",
    "agenda",
    "html",
    "mermaid",
    "doc",
    "svg",
    "code",
    "table",
    "vega",
    "file",
];

/// A block of a kind this build doesn't know, kept as read so it can be written back
/// unchanged.
#[derive(Debug, Clone, PartialEq)]
pub struct UnknownBlock(serde_json::Map<String, Value>);

impl UnknownBlock {
    /// Its `block` value.
    pub fn kind(&self) -> &str {
        self.0
            .get("block")
            .and_then(Value::as_str)
            .unwrap_or_default()
    }

    /// The object as read, `block` included.
    pub fn raw(&self) -> &serde_json::Map<String, Value> {
        &self.0
    }
}

impl Serialize for Block {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Block::Unknown(raw) => raw.0.serialize(serializer),
            known => Block::serialize(known, serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Block {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let value = Value::deserialize(deserializer)?;
        match value.get("block").and_then(Value::as_str) {
            Some(kind) if !BLOCK_KINDS.contains(&kind) => match value {
                Value::Object(map) => Ok(Block::Unknown(UnknownBlock(map))),
                _ => unreachable!("only an object has a `block` field"),
            },
            // Known kinds, and anything without a string `block`, get the derived
            // impl's errors.
            _ => Block::deserialize(value).map_err(D::Error::custom),
        }
    }
}

/// The tools an agent used.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tools {
    pub items: Vec<String>,
}

/// A task's progress. Later `task` blocks with the same `id` supersede earlier ones.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub id: String,
    pub title: String,
    pub steps: Vec<Step>,
}

impl Task {
    /// `done` when every step is, `waiting` when any step waits on someone, else `running`.
    pub fn status(&self) -> &'static str {
        if self.steps.iter().all(|s| s.state == StepState::Done) {
            "done"
        } else if self.steps.iter().any(|s| s.state == StepState::Waiting) {
            "waiting"
        } else {
            "running"
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub label: String,
    pub state: StepState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepState {
    Done,
    Active,
    Waiting,
    Todo,
}

/// A request for a person to approve or deny a step. Answered with `approve` or `deny`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Approval {
    /// The task this step belongs to, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    pub command: String,
    /// Why the agent wants to run it.
    pub body: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Terminal {
    pub command: String,
    pub output: String,
    pub ok: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Files {
    pub files: Vec<FileChange>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileChange {
    pub path: String,
    pub status: FileStatus,
    pub add: u32,
    pub del: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileStatus {
    Added,
    Modified,
    Deleted,
}

/// One file before and after.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Diff {
    /// The file path.
    pub name: String,
    pub before: String,
    pub after: String,
}

/// A snapshot of a pull request when it was posted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PullRequest {
    pub number: u64,
    pub title: String,
    pub branch: String,
    pub checks: Vec<PrCheck>,
    pub reviewers: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrCheck {
    pub name: String,
    pub state: CheckState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckState {
    Passed,
    Running,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Images {
    pub images: Vec<Image>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Image {
    /// An https URL.
    pub src: String,
    pub alt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caption: Option<String>,
}

/// Before-and-after bars.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Chart {
    pub title: String,
    pub unit: String,
    pub bars: Vec<Bar>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bar {
    pub label: String,
    pub before: f64,
    pub after: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Meeting {
    pub title: String,
    /// RFC 3339 start time; clients show it in the viewer's time zone.
    pub when: DateTime<FixedOffset>,
    #[serde(rename = "where")]
    pub location: String,
    pub attendees: Vec<String>,
}

/// A question with options. Answered with `vote`; tallies are a view.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Poll {
    pub question: String,
    pub options: Vec<Choice>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Choice {
    pub id: String,
    pub label: String,
}

/// Items to tick off. Answered with `check` and `uncheck`; marks are a view.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checklist {
    pub title: String,
    pub items: Vec<Choice>,
}

/// Times to pick from. Answered with `pick_slot`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Slots {
    pub prompt: String,
    pub slots: Vec<Slot>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Slot {
    pub id: String,
    /// RFC 3339 start time.
    pub at: DateTime<FixedOffset>,
}

/// A receipt and how it's split. Amounts are integers in the currency's minor unit
/// (cents for USD), so nothing is lost to floating point.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub place: String,
    /// ISO 4217 code, such as `USD`.
    pub currency: String,
    /// An https URL of the receipt photo.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    pub lines: Vec<Amount>,
    pub split: Vec<Share>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Amount {
    pub label: String,
    pub amount: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Share {
    pub handle: String,
    pub amount: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Flight {
    pub airline: String,
    pub number: String,
    pub from: Airport,
    pub to: Airport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seat: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Airport {
    /// IATA code, such as `SFO`.
    pub code: String,
    pub city: String,
    /// RFC 3339 departure or arrival time, in the airport's offset.
    pub at: DateTime<FixedOffset>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Agenda {
    pub title: String,
    pub items: Vec<AgendaItem>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgendaItem {
    /// RFC 3339 time.
    pub at: DateTime<FixedOffset>,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
}

/// A self-contained page. Clients show it in a sandboxed frame: scripts may run,
/// but they get no cookies, no parent page, and no network.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HtmlPage {
    pub id: String,
    pub title: String,
    pub html: String,
}

/// A Mermaid diagram. Clients render it with HTML labels disabled, inside a
/// sandboxed frame.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mermaid {
    pub id: String,
    pub title: String,
    pub source: String,
}

/// A Markdown document. Clients never render raw HTML in it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Doc {
    pub id: String,
    pub title: String,
    pub markdown: String,
}

/// An SVG drawing. Clients show it in a frame with scripts disabled.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Svg {
    pub id: String,
    pub title: String,
    pub svg: String,
}

/// A source file to read, not to run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Code {
    pub id: String,
    pub title: String,
    /// A short language name, such as `rust` or `tsx`.
    pub language: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    pub source: String,
}

/// A Notion-style table: typed columns and rows of cells. Clients draw the cells
/// themselves, so a cell cannot carry markup.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Table {
    pub id: String,
    pub title: String,
    pub columns: Vec<Column>,
    pub rows: Vec<Row>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Column {
    pub id: String,
    pub name: String,
    pub kind: ColumnKind,
    /// Options for `select`, `multi_select` and `status`. Empty for the other kinds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<ColumnOption>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnKind {
    Text,
    Number,
    Checkbox,
    Url,
    Date,
    Select,
    MultiSelect,
    Status,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tone: Option<Tone>,
}

/// Notion's property colors, mapped onto the app's palette by the client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tone {
    Gray,
    Brown,
    Orange,
    Yellow,
    Green,
    Blue,
    Purple,
    Pink,
    Red,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub id: String,
    pub cells: Vec<Cell>,
}

/// One cell. `text` holds a text, number, url, date (`YYYY-MM-DD`), checkbox
/// (`true` or `false`) or a single option id. `options` holds a multi-select.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cell {
    pub column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
}

/// A Vega-Lite spec. Inline data only: a `url` anywhere in the spec is rejected,
/// and clients render it in a sandboxed frame with no network.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Vega {
    pub id: String,
    pub title: String,
    pub spec: Value,
}

/// A file a person or agent uploaded: an image, a video, a PDF, a Word document or an
/// archive (zip, tar, tar.gz).
/// `file` is the storage id. The block carries no URL, because those expire.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileAsset {
    pub id: String,
    /// `file_` id of the stored object.
    pub file: String,
    pub name: String,
    pub media_type: String,
    pub kind: UploadKind,
}

/// What an upload is. Artifact sources are stored as files too, but they are
/// not this kind: they stay their own blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UploadKind {
    Image,
    Video,
    Pdf,
    Docx,
    /// A zip, tar or gzipped tar. Kept as uploaded; its listing is what agents read.
    Archive,
}

impl UploadKind {
    pub fn as_str(self) -> &'static str {
        match self {
            UploadKind::Image => "image",
            UploadKind::Video => "video",
            UploadKind::Pdf => "pdf",
            UploadKind::Docx => "docx",
            UploadKind::Archive => "archive",
        }
    }
}

/// A decision on the block named by the message's `correlation_id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum Action {
    /// On an `approval`.
    Approve,
    /// On an `approval`.
    Deny,
    /// On a `poll`.
    Vote { option_id: String },
    /// On a `slots` block.
    PickSlot { slot_id: String },
    /// On a `checklist`.
    Check { item_id: String },
    /// On a `checklist`.
    Uncheck { item_id: String },
}

/// Why a message doesn't fit the format, with the path to the offending field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatError {
    pub path: String,
    pub message: String,
}

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.message)
    }
}

impl std::error::Error for FormatError {}

fn fail<T>(path: impl Into<String>, message: impl Into<String>) -> Result<T, FormatError> {
    Err(FormatError {
        path: path.into(),
        message: message.into(),
    })
}

/// A required string: not blank, at most `max` characters (`usize::MAX` for no limit
/// beyond the body size cap).
fn text(path: &str, value: &str, max: usize) -> Result<(), FormatError> {
    if value.trim().is_empty() {
        return fail(path, "must not be empty");
    }
    if max != usize::MAX && value.chars().count() > max {
        return fail(path, format!("must be at most {max} characters"));
    }
    Ok(())
}

fn optional(path: &str, value: &Option<String>, max: usize) -> Result<(), FormatError> {
    value.as_deref().map_or(Ok(()), |v| text(path, v, max))
}

fn count<T>(path: &str, items: &[T], min: usize, max: usize) -> Result<(), FormatError> {
    if items.len() < min || items.len() > max {
        return fail(path, format!("must have {min} to {max} items"));
    }
    Ok(())
}

fn https(path: &str, url: &str) -> Result<(), FormatError> {
    text(path, url, 2_048)?;
    if !url.starts_with("https://") {
        return fail(path, "must be an https URL");
    }
    Ok(())
}

fn code(path: &str, value: &str, len: usize) -> Result<(), FormatError> {
    if value.len() != len || !value.bytes().all(|b| b.is_ascii_uppercase()) {
        return fail(path, format!("must be {len} uppercase letters"));
    }
    Ok(())
}

/// Ids an action can point at: present, short, unique within the block.
fn ids<'a>(path: &str, ids: impl Iterator<Item = &'a str>) -> Result<(), FormatError> {
    let mut seen = HashSet::new();
    for (i, id) in ids.enumerate() {
        text(&format!("{path}[{i}].id"), id, ID)?;
        if !seen.insert(id) {
            return fail(format!("{path}[{i}].id"), "must be unique");
        }
    }
    Ok(())
}

fn each<T>(
    path: &str,
    items: &[T],
    check: impl Fn(&str, &T) -> Result<(), FormatError>,
) -> Result<(), FormatError> {
    items
        .iter()
        .enumerate()
        .try_for_each(|(i, item)| check(&format!("{path}[{i}]"), item))
}

fn language(path: &str, value: &str) -> Result<(), FormatError> {
    text(path, value, 32)?;
    if !value
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '#' | '-' | '_' | '.'))
    {
        return fail(path, "must be a language name");
    }
    Ok(())
}

fn date(path: &str, value: &str) -> Result<(), FormatError> {
    let bytes = value.as_bytes();
    let digits = |slice: &[u8]| slice.iter().all(u8::is_ascii_digit);
    if bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && digits(&bytes[..4])
        && digits(&bytes[5..7])
        && digits(&bytes[8..])
    {
        Ok(())
    } else {
        fail(path, "must be a date, YYYY-MM-DD")
    }
}

fn number(path: &str, value: &str) -> Result<(), FormatError> {
    text(path, value, 64)?;
    match value.parse::<f64>() {
        Ok(n) if n.is_finite() => Ok(()),
        _ => fail(path, "must be a number"),
    }
}

fn validate_table(table: &Table) -> Result<(), FormatError> {
    text("body.id", &table.id, ID)?;
    text("body.title", &table.title, SHORT)?;
    count("body.columns", &table.columns, 1, 20)?;
    ids("body.columns", table.columns.iter().map(|c| c.id.as_str()))?;
    count("body.rows", &table.rows, 0, MAX_ITEMS)?;
    ids("body.rows", table.rows.iter().map(|r| r.id.as_str()))?;
    for (i, column) in table.columns.iter().enumerate() {
        let path = format!("body.columns[{i}]");
        text(&format!("{path}.name"), &column.name, SHORT)?;
        let picks = matches!(
            column.kind,
            ColumnKind::Select | ColumnKind::MultiSelect | ColumnKind::Status
        );
        if picks {
            count(&format!("{path}.options"), &column.options, 1, 20)?;
            ids(
                &format!("{path}.options"),
                column.options.iter().map(|o| o.id.as_str()),
            )?;
            each(&format!("{path}.options"), &column.options, |p, option| {
                text(&format!("{p}.label"), &option.label, SHORT)
            })?;
        } else if !column.options.is_empty() {
            return fail(
                format!("{path}.options"),
                "only select columns have options",
            );
        }
    }
    for (i, row) in table.rows.iter().enumerate() {
        let mut seen = HashSet::new();
        if row.cells.len() > table.columns.len() {
            return fail(format!("body.rows[{i}].cells"), "must not repeat a column");
        }
        for (j, cell) in row.cells.iter().enumerate() {
            let path = format!("body.rows[{i}].cells[{j}]");
            if !seen.insert(cell.column.as_str()) {
                return fail(format!("{path}.column"), "must be unique in the row");
            }
            let Some(column) = table.columns.iter().find(|c| c.id == cell.column) else {
                return fail(format!("{path}.column"), "is not a column of this table");
            };
            validate_cell(&path, column, cell)?;
        }
    }
    Ok(())
}

fn validate_cell(path: &str, column: &Column, cell: &Cell) -> Result<(), FormatError> {
    let value = cell.text.as_deref();
    let picks = |message: &str| -> Result<(), FormatError> {
        if cell.options.is_empty() {
            Ok(())
        } else {
            fail(format!("{path}.options"), message)
        }
    };
    match column.kind {
        ColumnKind::Text => {
            if let Some(value) = value {
                text(&format!("{path}.text"), value, SHORT)?;
            }
            picks("is only for multi_select")
        }
        ColumnKind::Number => {
            if let Some(value) = value {
                number(&format!("{path}.text"), value)?;
            }
            picks("is only for multi_select")
        }
        ColumnKind::Checkbox => {
            if let Some(value) = value
                && value != "true"
                && value != "false"
            {
                return fail(format!("{path}.text"), "must be true or false");
            }
            picks("is only for multi_select")
        }
        ColumnKind::Url => {
            if let Some(value) = value {
                https(&format!("{path}.text"), value)?;
            }
            picks("is only for multi_select")
        }
        ColumnKind::Date => {
            if let Some(value) = value {
                date(&format!("{path}.text"), value)?;
            }
            picks("is only for multi_select")
        }
        ColumnKind::Select | ColumnKind::Status => {
            if let Some(value) = value
                && !column.options.iter().any(|option| option.id == value)
            {
                return fail(format!("{path}.text"), "is not an option of this column");
            }
            picks("is only for multi_select")
        }
        ColumnKind::MultiSelect => {
            if value.is_some() {
                return fail(format!("{path}.text"), "multi_select uses options");
            }
            if cell.options.len() > column.options.len() {
                return fail(
                    format!("{path}.options"),
                    "has more options than the column",
                );
            }
            let mut seen = HashSet::new();
            for (k, id) in cell.options.iter().enumerate() {
                if !column.options.iter().any(|option| option.id == *id) {
                    return fail(
                        format!("{path}.options[{k}]"),
                        "is not an option of this column",
                    );
                }
                if !seen.insert(id.as_str()) {
                    return fail(format!("{path}.options[{k}]"), "must be unique");
                }
            }
            Ok(())
        }
    }
}

/// Vega-Lite only, with inline data. A `url` anywhere would fetch from the network.
fn vega(path: &str, spec: &Value) -> Result<(), FormatError> {
    let Some(object) = spec.as_object() else {
        return fail(path, "must be a Vega-Lite spec");
    };
    if object.contains_key("signals") {
        return fail(path, "must be Vega-Lite, not Vega");
    }
    let chart = [
        "mark", "layer", "concat", "hconcat", "vconcat", "facet", "repeat",
    ]
    .iter()
    .any(|key| object.contains_key(*key));
    if !chart {
        return fail(path, "must be a Vega-Lite spec");
    }
    let encoded = serde_json::to_string(spec).unwrap_or_default();
    if encoded.len() > SOURCE {
        return fail(path, format!("must be at most {SOURCE} characters"));
    }
    no_url(path, spec)
}

fn no_url(path: &str, value: &Value) -> Result<(), FormatError> {
    match value {
        Value::Object(map) => {
            if map.contains_key("url") {
                return fail(path, "must not load a remote url");
            }
            for (key, child) in map {
                no_url(&format!("{path}.{key}"), child)?;
            }
            Ok(())
        }
        Value::Array(items) => items
            .iter()
            .enumerate()
            .try_for_each(|(i, child)| no_url(&format!("{path}[{i}]"), child)),
        _ => Ok(()),
    }
}

impl MessageDraft {
    /// Check the version and the content.
    pub fn validate(&self) -> Result<(), FormatError> {
        if self.v != FORMAT_VERSION {
            return fail(
                "v",
                format!(
                    "unsupported format version {}; this server speaks {FORMAT_VERSION}",
                    self.v
                ),
            );
        }
        if let Some(summary) = &self.summary {
            text("summary", summary, MAX_SUMMARY_CHARS)?;
        }
        if matches!(self.content, Content::Action(_)) && self.correlation_id.is_none() {
            return fail("correlation_id", "actions must name the block they answer");
        }
        self.content.validate()
    }

    /// The summary to store: the sender's, or the content's own.
    pub fn summary(&self) -> String {
        match &self.summary {
            Some(s) if !matches!(self.content, Content::Text(_)) => s.clone(),
            _ => self.content.default_summary(),
        }
    }
}

impl Content {
    pub fn kind(&self) -> MessageType {
        match self {
            Content::Text(_) => MessageType::Text,
            Content::Event(_) => MessageType::Event,
            Content::Block(_) => MessageType::Block,
            Content::Action(_) => MessageType::Action,
        }
    }

    /// The `body` as stored on the envelope.
    pub fn body(&self) -> Value {
        match serde_json::to_value(self) {
            Ok(Value::Object(mut wire)) => wire.remove("body").unwrap_or(Value::Null),
            _ => unreachable!("content always serializes to an object"),
        }
    }

    /// Read an envelope's `type` and `body` back as typed content. A block kind this
    /// build doesn't know comes back as [`Block::Unknown`]; render the summary for it.
    pub fn from_parts(kind: MessageType, body: Value) -> Result<Content, serde_json::Error> {
        serde_json::from_value(serde_json::json!({ "type": kind, "body": body }))
    }

    pub fn validate(&self) -> Result<(), FormatError> {
        match self {
            Content::Text(t) => text("body.text", &t.text, usize::MAX),
            Content::Event(e) => text("body.text", &e.text, usize::MAX),
            Content::Block(b) => b.validate(),
            Content::Action(a) => a.validate(),
        }
    }

    /// A plain-text rendering, truncated to fit the summary limit.
    pub fn default_summary(&self) -> String {
        let full = match self {
            Content::Text(t) => t.text.clone(),
            Content::Event(e) => e.text.clone(),
            Content::Block(b) => b.default_summary(),
            Content::Action(a) => a.default_summary(),
        };
        full.chars().take(MAX_SUMMARY_CHARS).collect()
    }
}

impl Block {
    fn validate(&self) -> Result<(), FormatError> {
        match self {
            Block::Tools(b) => {
                count("body.items", &b.items, 1, MAX_ITEMS)?;
                each("body.items", &b.items, |p, item| text(p, item, SHORT))
            }
            Block::Task(b) => {
                text("body.id", &b.id, ID)?;
                text("body.title", &b.title, SHORT)?;
                count("body.steps", &b.steps, 1, MAX_ITEMS)?;
                each("body.steps", &b.steps, |p, s| {
                    text(&format!("{p}.label"), &s.label, SHORT)
                })
            }
            Block::Approval(b) => {
                optional("body.task", &b.task, ID)?;
                text("body.command", &b.command, usize::MAX)?;
                text("body.body", &b.body, usize::MAX)
            }
            Block::Terminal(b) => text("body.command", &b.command, usize::MAX),
            Block::Files(b) => {
                count("body.files", &b.files, 1, MAX_ITEMS)?;
                each("body.files", &b.files, |p, f| {
                    text(&format!("{p}.path"), &f.path, 1_024)
                })
            }
            Block::Diff(b) => text("body.name", &b.name, 1_024),
            Block::Pr(b) => {
                if b.number == 0 {
                    return fail("body.number", "must be positive");
                }
                text("body.title", &b.title, SHORT)?;
                text("body.branch", &b.branch, SHORT)?;
                count("body.checks", &b.checks, 0, MAX_ITEMS)?;
                each("body.checks", &b.checks, |p, c| {
                    text(&format!("{p}.name"), &c.name, SHORT)
                })?;
                count("body.reviewers", &b.reviewers, 0, MAX_ITEMS)?;
                each("body.reviewers", &b.reviewers, |p, r| text(p, r, SHORT))
            }
            Block::Images(b) => {
                count("body.images", &b.images, 1, 20)?;
                each("body.images", &b.images, |p, img| {
                    https(&format!("{p}.src"), &img.src)?;
                    text(&format!("{p}.alt"), &img.alt, SHORT)?;
                    optional(&format!("{p}.caption"), &img.caption, SHORT)
                })
            }
            Block::Chart(b) => {
                text("body.title", &b.title, SHORT)?;
                count("body.bars", &b.bars, 1, MAX_ITEMS)?;
                each("body.bars", &b.bars, |p, bar| {
                    text(&format!("{p}.label"), &bar.label, SHORT)
                })
            }
            Block::Meeting(b) => {
                text("body.title", &b.title, SHORT)?;
                text("body.where", &b.location, SHORT)?;
                count("body.attendees", &b.attendees, 0, MAX_ITEMS)?;
                each("body.attendees", &b.attendees, |p, a| text(p, a, SHORT))
            }
            Block::Poll(b) => {
                text("body.question", &b.question, SHORT)?;
                count("body.options", &b.options, 2, 20)?;
                ids("body.options", b.options.iter().map(|o| o.id.as_str()))?;
                each("body.options", &b.options, |p, o| {
                    text(&format!("{p}.label"), &o.label, SHORT)
                })
            }
            Block::Checklist(b) => {
                text("body.title", &b.title, SHORT)?;
                count("body.items", &b.items, 1, MAX_ITEMS)?;
                ids("body.items", b.items.iter().map(|i| i.id.as_str()))?;
                each("body.items", &b.items, |p, i| {
                    text(&format!("{p}.label"), &i.label, SHORT)
                })
            }
            Block::Slots(b) => {
                text("body.prompt", &b.prompt, SHORT)?;
                count("body.slots", &b.slots, 1, 20)?;
                ids("body.slots", b.slots.iter().map(|s| s.id.as_str()))
            }
            Block::Receipt(b) => {
                text("body.place", &b.place, SHORT)?;
                code("body.currency", &b.currency, 3)?;
                if let Some(image) = &b.image {
                    https("body.image", image)?;
                }
                count("body.lines", &b.lines, 1, MAX_ITEMS)?;
                each("body.lines", &b.lines, |p, l| {
                    text(&format!("{p}.label"), &l.label, SHORT)
                })?;
                count("body.split", &b.split, 0, MAX_ITEMS)?;
                each("body.split", &b.split, |p, s| {
                    text(&format!("{p}.handle"), &s.handle, SHORT)
                })
            }
            Block::Flight(b) => {
                text("body.airline", &b.airline, SHORT)?;
                text("body.number", &b.number, 16)?;
                for (path, airport) in [("body.from", &b.from), ("body.to", &b.to)] {
                    code(&format!("{path}.code"), &airport.code, 3)?;
                    text(&format!("{path}.city"), &airport.city, SHORT)?;
                }
                if b.to.at < b.from.at {
                    return fail("body.to.at", "must not be before the departure");
                }
                optional("body.seat", &b.seat, 16)?;
                optional("body.note", &b.note, SHORT)
            }
            Block::Agenda(b) => {
                text("body.title", &b.title, SHORT)?;
                count("body.items", &b.items, 1, MAX_ITEMS)?;
                each("body.items", &b.items, |p, i| {
                    text(&format!("{p}.label"), &i.label, SHORT)?;
                    optional(&format!("{p}.tag"), &i.tag, 32)
                })
            }
            Block::Html(b) => {
                text("body.id", &b.id, ID)?;
                text("body.title", &b.title, SHORT)?;
                text("body.html", &b.html, SOURCE)
            }
            Block::Mermaid(b) => {
                text("body.id", &b.id, ID)?;
                text("body.title", &b.title, SHORT)?;
                text("body.source", &b.source, SOURCE)
            }
            Block::Doc(b) => {
                text("body.id", &b.id, ID)?;
                text("body.title", &b.title, SHORT)?;
                text("body.markdown", &b.markdown, SOURCE)
            }
            Block::Svg(b) => {
                text("body.id", &b.id, ID)?;
                text("body.title", &b.title, SHORT)?;
                text("body.svg", &b.svg, SOURCE)?;
                if !b.svg.to_ascii_lowercase().contains("<svg") {
                    return fail("body.svg", "must be an svg");
                }
                Ok(())
            }
            Block::Code(b) => {
                text("body.id", &b.id, ID)?;
                text("body.title", &b.title, SHORT)?;
                language("body.language", &b.language)?;
                optional("body.path", &b.path, 1_024)?;
                text("body.source", &b.source, SOURCE)
            }
            Block::Table(b) => validate_table(b),
            Block::Vega(b) => {
                text("body.id", &b.id, ID)?;
                text("body.title", &b.title, SHORT)?;
                vega("body.spec", &b.spec)
            }
            Block::File(b) => {
                text("body.id", &b.id, ID)?;
                text("body.file", &b.file, ID)?;
                if !b.file.starts_with("file_") {
                    return fail("body.file", "must be a file id");
                }
                text("body.name", &b.name, SHORT)?;
                text("body.media_type", &b.media_type, SHORT)
            }
            Block::Unknown(b) => fail(
                "body.block",
                format!(
                    "`{}` is not a block kind; use one of {}",
                    b.kind(),
                    BLOCK_KINDS.join(", ")
                ),
            ),
        }
    }

    fn default_summary(&self) -> String {
        let plural = |n: usize, one: &str, many: &str| {
            if n == 1 {
                format!("1 {one}")
            } else {
                format!("{n} {many}")
            }
        };
        match self {
            Block::Tools(b) => format!("Used {}", b.items.join(", ")),
            Block::Task(b) => {
                let done = b
                    .steps
                    .iter()
                    .filter(|s| s.state == StepState::Done)
                    .count();
                format!("{} ({done} of {} steps done)", b.title, b.steps.len())
            }
            Block::Approval(b) => format!("Approval needed: {}", b.command),
            Block::Terminal(b) => {
                format!("$ {} ({})", b.command, if b.ok { "ok" } else { "failed" })
            }
            Block::Files(b) => format!("Changed {}", plural(b.files.len(), "file", "files")),
            Block::Diff(b) => format!("Diff of {}", b.name),
            Block::Pr(b) => format!("PR #{}: {}", b.number, b.title),
            Block::Images(b) => match b.images.as_slice() {
                [one] => format!("Image: {}", one.alt),
                many => plural(many.len(), "image", "images"),
            },
            Block::Chart(b) => format!("Chart: {}", b.title),
            Block::Meeting(b) => format!("{}, {}, {}", b.title, b.when.to_rfc3339(), b.location),
            Block::Poll(b) => {
                let options: Vec<&str> = b.options.iter().map(|o| o.label.as_str()).collect();
                format!("Poll: {} ({})", b.question, options.join(" / "))
            }
            Block::Checklist(b) => {
                format!("{} ({})", b.title, plural(b.items.len(), "item", "items"))
            }
            Block::Slots(b) => format!("{} ({})", b.prompt, plural(b.slots.len(), "time", "times")),
            Block::Receipt(b) => {
                let total: i64 = b.lines.iter().map(|l| l.amount).sum();
                format!(
                    "Receipt from {}: {total} {} in minor units",
                    b.place, b.currency
                )
            }
            Block::Flight(b) => format!(
                "{} {} {} to {}",
                b.airline, b.number, b.from.code, b.to.code
            ),
            Block::Agenda(b) => format!("{} ({})", b.title, plural(b.items.len(), "item", "items")),
            Block::Html(b) => format!("Page: {}", b.title),
            Block::Mermaid(b) => format!("Diagram: {}", b.title),
            Block::Doc(b) => format!("Doc: {}", b.title),
            Block::Svg(b) => format!("SVG: {}", b.title),
            Block::Code(b) => format!("Code: {}", b.path.as_deref().unwrap_or(&b.title)),
            Block::Table(b) => format!("{} ({})", b.title, plural(b.rows.len(), "row", "rows")),
            Block::Vega(b) => format!("Chart: {}", b.title),
            Block::File(b) => format!("File: {}", b.name),
            Block::Unknown(b) => format!("A {} block", b.kind()),
        }
    }
}

impl Action {
    /// Check that this action can decide `block`: the right kind, and an id the block has.
    pub fn check_target(&self, block: &Block) -> Result<(), FormatError> {
        let has = |items: &[Choice], id: &str| items.iter().any(|c| c.id == id);
        match (self, block) {
            (Action::Approve | Action::Deny, Block::Approval(_)) => Ok(()),
            (Action::Vote { option_id }, Block::Poll(p)) if has(&p.options, option_id) => Ok(()),
            (Action::Vote { .. }, Block::Poll(_)) => {
                fail("body.option_id", "is not an option of this poll")
            }
            (Action::PickSlot { slot_id }, Block::Slots(s))
                if s.slots.iter().any(|x| x.id == *slot_id) =>
            {
                Ok(())
            }
            (Action::PickSlot { .. }, Block::Slots(_)) => {
                fail("body.slot_id", "is not a slot of this block")
            }
            (Action::Check { item_id } | Action::Uncheck { item_id }, Block::Checklist(c))
                if has(&c.items, item_id) =>
            {
                Ok(())
            }
            (Action::Check { .. } | Action::Uncheck { .. }, Block::Checklist(_)) => {
                fail("body.item_id", "is not an item of this checklist")
            }
            (action, _) => fail(
                "body.action",
                format!("{} does not apply to this block", action.name()),
            ),
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Action::Approve => "approve",
            Action::Deny => "deny",
            Action::Vote { .. } => "vote",
            Action::PickSlot { .. } => "pick_slot",
            Action::Check { .. } => "check",
            Action::Uncheck { .. } => "uncheck",
        }
    }

    /// A summary that reads without the block: labels instead of ids. Call after
    /// `check_target`.
    pub fn summary_for(&self, block: &Block) -> String {
        let label = |items: &[Choice], id: &str| {
            items
                .iter()
                .find(|c| c.id == id)
                .map_or_else(|| id.to_owned(), |c| c.label.clone())
        };
        let summary = match (self, block) {
            (Action::Approve, Block::Approval(a)) => format!("Approved: {}", a.command),
            (Action::Deny, Block::Approval(a)) => format!("Denied: {}", a.command),
            (Action::Vote { option_id }, Block::Poll(p)) => {
                format!("Voted for {}", label(&p.options, option_id))
            }
            (Action::PickSlot { slot_id }, Block::Slots(s)) => {
                match s.slots.iter().find(|x| x.id == *slot_id) {
                    Some(slot) => format!("Picked {}", slot.at.to_rfc3339()),
                    None => format!("Picked {slot_id}"),
                }
            }
            (Action::Check { item_id }, Block::Checklist(c)) => {
                format!("Checked {}", label(&c.items, item_id))
            }
            (Action::Uncheck { item_id }, Block::Checklist(c)) => {
                format!("Unchecked {}", label(&c.items, item_id))
            }
            (action, _) => action.default_summary(),
        };
        summary.chars().take(MAX_SUMMARY_CHARS).collect()
    }

    fn validate(&self) -> Result<(), FormatError> {
        match self {
            Action::Approve | Action::Deny => Ok(()),
            Action::Vote { option_id } => text("body.option_id", option_id, ID),
            Action::PickSlot { slot_id } => text("body.slot_id", slot_id, ID),
            Action::Check { item_id } | Action::Uncheck { item_id } => {
                text("body.item_id", item_id, ID)
            }
        }
    }

    fn default_summary(&self) -> String {
        match self {
            Action::Approve => "Approved".into(),
            Action::Deny => "Denied".into(),
            Action::Vote { option_id } => format!("Voted for {option_id}"),
            Action::PickSlot { slot_id } => format!("Picked {slot_id}"),
            Action::Check { item_id } => format!("Checked {item_id}"),
            Action::Uncheck { item_id } => format!("Unchecked {item_id}"),
        }
    }
}
