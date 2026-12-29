//! What is shared: Lattice's saved workspace (its `src/storage.rs` and
//! `src/layout/grid.rs`), checked as far as another Lattice depends on it, and
//! the summary that lists show. The document itself is kept as it was sent.

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::{error::LayoutError, names::one_line, signed};

pub(super) const MAX_BYTES: usize = 256 * 1024;
const MAX_NAME: usize = 48;
const MAX_DESCRIPTION: usize = 280;

const VERSION: u64 = 1;
/// How many columns each of a page's five lists of panes has.
const COLUMNS: [u32; 5] = [8, 16, 24, 40, 48];
/// The list for the widest window. All five hold the same widgets.
const WIDEST: usize = COLUMNS.len() - 1;
const MAX_PAGES: usize = 10;
const MAX_PANES: usize = 60;
const MAX_TABS: usize = 20;
const MAX_ROW: u32 = 5_000;
/// Lattice has 55 kinds. Lists show these, so they must stay small.
const MAX_KINDS: usize = 100;
const MAX_KIND: usize = 40;
/// Readers of JSON give up at about 128. Settings go a few levels deep.
const MAX_DEPTH: usize = 64;
/// A tab without a kind is one.
const UNNAMED: &str = "market-screener";

/// The body of `POST /v1/layouts`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sent<'a> {
    name: String,
    description: Option<String>,
    #[serde(default)]
    public: bool,
    #[serde(borrow)]
    layout: &'a RawValue,
    /// Read on its own, see [`signed`].
    #[serde(borrow)]
    signed: Option<&'a RawValue>,
}

// Numbers of 32 bits: that is what Lattice reads on the web.
#[derive(Deserialize)]
struct Workspace {
    version: u64,
    #[serde(rename = "active_page_id")]
    _active_page_id: u32,
    #[serde(rename = "next_page_id")]
    _next_page_id: u32,
    pages: Vec<Page>,
}

#[derive(Deserialize)]
struct Page {
    #[serde(rename = "id")]
    _id: u32,
    grid: Grid,
}

#[derive(Deserialize)]
struct Grid {
    layouts: Vec<Vec<Pane>>,
    #[serde(rename = "next_id")]
    _next_id: u32,
    #[serde(rename = "next_tab_id")]
    _next_tab_id: u32,
}

#[derive(Deserialize)]
struct Pane {
    #[serde(rename = "id")]
    _id: u32,
    rect: Rect,
    tabs: Vec<Tab>,
    active_tab: u32,
}

#[derive(Deserialize)]
struct Rect {
    x: u32,
    y: u32,
    w: u32,
    h: u32,
}

#[derive(Deserialize)]
struct Tab {
    id: u32,
    #[serde(rename = "title")]
    _title: String,
    kind: Option<String>,
}

impl Tab {
    fn kind(&self) -> &str {
        self.kind.as_deref().unwrap_or(UNNAMED)
    }
}

#[derive(Debug, Serialize)]
struct Preview<'a> {
    columns: u32,
    rows: u32,
    panes: Vec<PreviewPane<'a>>,
}

#[derive(Debug, Serialize)]
struct PreviewPane<'a> {
    x: u32,
    y: u32,
    w: u32,
    h: u32,
    kind: &'a str,
}

/// A layout that may be stored.
#[derive(Debug)]
pub(super) struct Document {
    pub name: String,
    pub description: Option<String>,
    /// The address of the wallet that signed it.
    pub signed_by: Option<String>,
    pub public: bool,
    pub pages: u32,
    pub widget_count: u32,
    /// The kinds of its widgets, as JSON.
    pub widgets: String,
    /// As JSON.
    pub preview: String,
    /// What a search looks at, but for the slug and the code.
    pub search: String,
    /// The layout as it was sent, compressed.
    pub packed: Vec<u8>,
}

fn refused<T>(message: impl Into<String>) -> Result<T, LayoutError> {
    Err(LayoutError::Validation(message.into()))
}

fn unreadable(error: serde_json::Error) -> LayoutError {
    LayoutError::Validation(error.to_string())
}

fn internal(error: impl std::fmt::Display) -> LayoutError {
    LayoutError::Internal(error.to_string())
}

/// `None` for a text with nothing to see in it.
fn text(what: &str, sent: Option<&str>, most: usize) -> Result<Option<String>, LayoutError> {
    let line = one_line(sent.unwrap_or_default());
    if line.chars().count() > most {
        return refused(format!("`{what}` may have {most} characters at most"));
    }
    Ok((!line.is_empty()).then_some(line))
}

/// Checks and packs what was sent at `now`. Takes a few milliseconds for the
/// largest.
pub(super) fn read(body: &[u8], now: i64) -> Result<Document, LayoutError> {
    let sent: Sent = serde_json::from_slice(body).map_err(unreadable)?;
    let raw = sent.layout.get();
    if raw.len() > MAX_BYTES {
        return Err(LayoutError::TooLarge);
    }
    let Some(name) = text("name", Some(&sent.name), MAX_NAME)? else {
        return refused("`name` must have 1 to 48 characters");
    };
    let description = text("description", sent.description.as_deref(), MAX_DESCRIPTION)?;

    // All of it, with the settings: what one reader of JSON refuses would
    // make the whole answer unreadable to whoever opens the layout.
    let whole: serde_json::Value = serde_json::from_str(raw).map_err(unreadable)?;
    if is_deeper(&whole, MAX_DEPTH) {
        return refused(format!("the layout is nested deeper than {MAX_DEPTH}"));
    }
    drop(whole);
    let workspace: Workspace = serde_json::from_str(raw).map_err(unreadable)?;
    check(&workspace)?;

    let pages = workspace
        .pages
        .iter()
        .map(|page| &page.grid.layouts[WIDEST]);
    let tabs: Vec<&Tab> = pages
        .clone()
        .flatten()
        .flat_map(|pane| &pane.tabs)
        .collect();
    let Some(first) = pages.clone().find(|panes| has_widget(panes)) else {
        return refused("the layout has no widget");
    };
    let mut kinds: Vec<&str> = Vec::new();
    for tab in &tabs {
        if !kinds.contains(&tab.kind()) {
            kinds.push(tab.kind());
        }
        if kinds.len() > MAX_KINDS {
            return refused(format!(
                "the layout has more than {MAX_KINDS} kinds of widgets"
            ));
        }
    }
    let signed_by = sent
        .signed
        .map(|signed| signed::signer(signed, &sent.name, sent.public, raw, now))
        .transpose()?;
    let search = [
        &name,
        signed_by.as_deref().unwrap_or_default(),
        &kinds.join(" "),
    ]
    .join("\n");
    Ok(Document {
        public: sent.public,
        pages: workspace.pages.len() as u32,
        widget_count: tabs.len() as u32,
        widgets: serde_json::to_string(&kinds).map_err(internal)?,
        preview: serde_json::to_string(&preview(first)).map_err(internal)?,
        search: search.to_lowercase(),
        packed: zstd::bulk::compress(raw.as_bytes(), zstd::DEFAULT_COMPRESSION_LEVEL)
            .map_err(internal)?,
        name,
        description,
        signed_by,
    })
}

/// What [`Document::packed`] was made of.
pub(super) fn unpack(packed: &[u8]) -> Result<Box<RawValue>, String> {
    let bytes = zstd::bulk::decompress(packed, MAX_BYTES).map_err(|error| error.to_string())?;
    let text = String::from_utf8(bytes).map_err(|error| error.to_string())?;
    RawValue::from_string(text).map_err(|error| error.to_string())
}

/// Goes no deeper than `most`.
fn is_deeper(value: &serde_json::Value, most: usize) -> bool {
    use serde_json::Value::{Array, Object};
    if most == 0 {
        return matches!(value, Array(_) | Object(_));
    }
    match value {
        Array(values) => values.iter().any(|value| is_deeper(value, most - 1)),
        Object(members) => members.values().any(|value| is_deeper(value, most - 1)),
        _ => false,
    }
}

fn check(workspace: &Workspace) -> Result<(), LayoutError> {
    if workspace.version != VERSION {
        return refused(format!("the layout's version must be {VERSION}"));
    }
    if !(1..=MAX_PAGES).contains(&workspace.pages.len()) {
        return refused(format!("a layout has 1 to {MAX_PAGES} pages"));
    }
    for page in &workspace.pages {
        let lists = &page.grid.layouts;
        if lists.len() != COLUMNS.len() {
            return refused("a page has five lists of panes");
        }
        for (panes, columns) in lists.iter().zip(COLUMNS) {
            if panes.len() > MAX_PANES {
                return refused(format!("a page may have {MAX_PANES} panes at most"));
            }
            for pane in panes {
                check_pane(pane, columns)?;
            }
        }
    }
    Ok(())
}

fn check_pane(pane: &Pane, columns: u32) -> Result<(), LayoutError> {
    let Rect { x, y, w, h } = pane.rect;
    if w == 0 || h == 0 {
        return refused("a pane has no size");
    }
    if x.checked_add(w).is_none_or(|right| right > columns) {
        return refused(format!("a pane reaches out of its {columns} columns"));
    }
    if y.checked_add(h).is_none_or(|bottom| bottom > MAX_ROW) {
        return refused(format!("a pane reaches below row {MAX_ROW}"));
    }
    if pane.tabs.len() > MAX_TABS {
        return refused(format!("a pane may have {MAX_TABS} tabs at most"));
    }
    let is_id = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-';
    let is_kind = |kind: &str| (1..=MAX_KIND).contains(&kind.len()) && kind.bytes().all(is_id);
    if !pane.tabs.iter().all(|tab| is_kind(tab.kind())) {
        return refused("a widget's kind is a name such as `market-screener`");
    }
    Ok(())
}

fn has_widget(panes: &[Pane]) -> bool {
    panes.iter().any(|pane| !pane.tabs.is_empty())
}

/// Panes without a widget are left out.
fn preview(panes: &[Pane]) -> Preview<'_> {
    let shown: Vec<_> = panes
        .iter()
        .filter_map(|pane| {
            let active = pane.tabs.iter().find(|tab| tab.id == pane.active_tab);
            let Rect { x, y, w, h } = pane.rect;
            let kind = active.or(pane.tabs.first())?.kind();
            Some(PreviewPane { x, y, w, h, kind })
        })
        .collect();
    Preview {
        columns: COLUMNS[WIDEST],
        rows: shown.iter().map(|pane| pane.y + pane.h).max().unwrap_or(0),
        panes: shown,
    }
}
