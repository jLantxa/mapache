use std::{path::PathBuf, sync::Arc};

use async_trait::async_trait;
use crossterm::event::{KeyCode, KeyEvent, MouseButton, MouseEvent};
use futures::StreamExt;
use ratatui::{
    Frame,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Modifier, Style},
    text::{Line, Span, Text},
    widgets::{List, ListItem, ListState, Paragraph},
};
use tokio::sync::mpsc;

use crate::{
    common::error::{MapacheError, Result},
    fs::tree::{NodeDiff, create_diff_stream},
    repository::{
        repo::Repository,
        snapshot::{DiffCounts, SnapshotEntry, SnapshotEntryList},
    },
    ui::tui::{
        app::{Screen, Transition},
        theme,
        widgets::{
            FilterAction, FilterState, Spinner, StateNavigation, ToastSink, click_to_index,
            impl_attach_toasts,
        },
    },
    utils,
};

enum ChangedKind {
    Content,
    Metadata,
    Type,
}

struct DiffEntry {
    path: PathBuf,
    depth: usize,

    diff: NodeDiff,
    changed_kind: Option<ChangedKind>,

    is_dir: bool,
    has_changes: bool,
    expanded: bool,
}

struct DiffLoadResult {
    entries: Vec<DiffEntry>,
    counts: DiffCounts,
}

pub struct DiffScreen {
    repo: Arc<Repository>,
    snapshots: Arc<SnapshotEntryList>,
    source_idx: usize,
    target_idx: usize,

    entries: Vec<DiffEntry>,
    visible: Vec<usize>,
    list_state: ListState,
    counts: DiffCounts,

    loading: bool,
    error: Option<String>,
    show_all: bool,

    last_height: usize,
    last_tree_area: Rect,

    spinner: Spinner,
    filter: FilterState,
    toasts: ToastSink,

    rx: mpsc::UnboundedReceiver<Result<DiffLoadResult>>,
    diff_task: Option<tokio::task::JoinHandle<()>>,
}

impl DiffScreen {
    pub fn new(
        repo: Arc<Repository>,
        snapshots: Arc<SnapshotEntryList>,
        source_idx: usize,
        target_idx: usize,
    ) -> Self {
        let (_tx, rx) = mpsc::unbounded_channel();
        Self {
            repo,
            snapshots,
            source_idx,
            target_idx,
            entries: Vec::new(),
            visible: Vec::new(),
            list_state: ListState::default(),
            counts: DiffCounts::default(),
            loading: true,
            error: None,
            show_all: false,
            last_height: 0,
            last_tree_area: Rect::default(),
            spinner: Spinner::default(),
            filter: FilterState::new(),
            toasts: ToastSink::default(),
            rx,
            diff_task: None,
        }
    }

    fn source(&self) -> &SnapshotEntry {
        &self.snapshots[self.source_idx]
    }

    fn target(&self) -> &SnapshotEntry {
        &self.snapshots[self.target_idx]
    }

    async fn diff_entries(
        repo: Arc<Repository>,
        snapshots: Arc<SnapshotEntryList>,
        source_idx: usize,
        target_idx: usize,
        toasts: ToastSink,
    ) -> Result<DiffLoadResult> {
        let src_snap = &snapshots[source_idx].snapshot;
        let tgt_snap = &snapshots[target_idx].snapshot;

        let mut diff_stream = create_diff_stream(repo.clone(), src_snap.tree, tgt_snap.tree)
            .await
            .map_err(|e| MapacheError::Internal(format!("failed to create diff stream: {e}")))?;
        let mut entries: Vec<DiffEntry> = Vec::new();
        let mut counts = DiffCounts::default();

        while let Some(res) = diff_stream.next().await {
            match res {
                Ok((path, source, target, diff_type)) => {
                    let source_node = source.transpose().ok().flatten();
                    let target_node = target.transpose().ok().flatten();
                    let is_dir = source_node
                        .as_ref()
                        .or(target_node.as_ref())
                        .map(|sn| sn.node.is_dir())
                        .unwrap_or(false);
                    let changed_kind = if diff_type == NodeDiff::Changed {
                        match (source_node.as_ref(), target_node.as_ref()) {
                            (Some(s), Some(t)) => {
                                if s.node.node_type != t.node.node_type {
                                    Some(ChangedKind::Type)
                                } else if s.node.blobs != t.node.blobs {
                                    Some(ChangedKind::Content)
                                } else {
                                    Some(ChangedKind::Metadata)
                                }
                            }
                            _ => None,
                        }
                    } else {
                        None
                    };
                    counts.increment(is_dir, &diff_type);
                    entries.push(DiffEntry {
                        path,
                        depth: 0,
                        diff: diff_type,
                        changed_kind,
                        is_dir,
                        has_changes: diff_type != NodeDiff::Unchanged,
                        expanded: false,
                    });
                }
                Err(e) => {
                    tracing::warn!("Diff stream error: {}", e);
                    toasts.warning(format!("Diff stream error: {e}"));
                }
            }
        }

        let depth_base = entries
            .iter()
            .map(|e| e.path.components().count())
            .min()
            .unwrap_or(0);

        for entry in &mut entries {
            entry.depth = entry.path.components().count().saturating_sub(depth_base);
        }

        Self::compute_has_changes(&mut entries);
        Self::expand_changed_dirs(&mut entries);

        Ok(DiffLoadResult { entries, counts })
    }

    fn compute_has_changes(entries: &mut [DiffEntry]) {
        for i in (0..entries.len()).rev() {
            if !entries[i].is_dir {
                continue;
            }
            let depth = entries[i].depth;
            let mut j = i + 1;
            while j < entries.len() && entries[j].depth > depth {
                if entries[j].has_changes {
                    entries[i].has_changes = true;
                    break;
                }
                j += 1;
            }
        }
    }

    fn expand_changed_dirs(entries: &mut [DiffEntry]) {
        for entry in entries.iter_mut() {
            if entry.is_dir && entry.has_changes {
                entry.expanded = true;
            }
        }
    }

    /// Marks the entries matching the active filter, together with their
    /// ancestor directories so nested hits stay reachable. Returns `None` when
    /// no filter is active.
    fn filter_matches(&self) -> Option<Vec<bool>> {
        let filter_text = self
            .filter
            .active_text()
            .or_else(|| self.filter.query())
            .unwrap_or("");
        if filter_text.is_empty() {
            return None;
        }
        let q = filter_text.to_lowercase();

        let mut show_entry = vec![false; self.entries.len()];
        for (i, entry) in self.entries.iter().enumerate() {
            if (self.show_all || entry.has_changes)
                && entry.path.to_string_lossy().to_lowercase().contains(&q)
            {
                show_entry[i] = true;
            }
        }

        for i in (0..self.entries.len()).rev() {
            if show_entry[i] {
                let depth = self.entries[i].depth;
                for j in (0..i).rev() {
                    if self.entries[j].depth < depth {
                        show_entry[j] = true;
                        break;
                    }
                }
            }
        }

        Some(show_entry)
    }

    fn expand_filter_dirs(&mut self) {
        let Some(show_entry) = self.filter_matches() else {
            return;
        };

        for i in 0..self.entries.len() {
            if self.entries[i].is_dir && !self.entries[i].expanded {
                let depth = self.entries[i].depth;
                let has_match = (i + 1..self.entries.len())
                    .take_while(|&j| self.entries[j].depth > depth)
                    .any(|j| show_entry[j]);
                if has_match {
                    self.entries[i].expanded = true;
                }
            }
        }
    }

    fn build_visible(&mut self) {
        let matches = self.filter_matches();

        self.visible.clear();

        if let Some(show_entry) = matches {
            let mut i = 0;
            while i < self.entries.len() {
                if show_entry[i] {
                    self.visible.push(i);
                }

                if self.entries[i].is_dir && !self.entries[i].expanded {
                    let depth = self.entries[i].depth;
                    i += 1;
                    while i < self.entries.len() && self.entries[i].depth > depth {
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
        } else {
            let mut i = 0;
            while i < self.entries.len() {
                let entry = &self.entries[i];

                let show = self.show_all || entry.has_changes;

                if show {
                    self.visible.push(i);
                }

                if entry.is_dir && !entry.expanded {
                    let depth = entry.depth;
                    i += 1;
                    while i < self.entries.len() && self.entries[i].depth > depth {
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
        }

        if self.visible.is_empty() {
            self.list_state.select(None);
        } else {
            // Recover from a cleared `None` selection (e.g. a filter that
            // matched nothing) as well as clamping past-the-end indices.
            let current = self.list_state.selected().unwrap_or(0);
            self.list_state
                .select(Some(current.min(self.visible.len() - 1)));
        }
    }

    fn navigate_snapshot(&mut self, direction: i32) {
        let new_src = if direction < 0 {
            if self.source_idx == 0 {
                return;
            }
            self.source_idx - 1
        } else {
            if self.source_idx >= self.snapshots.len().saturating_sub(1) {
                return;
            }
            self.source_idx + 1
        };

        if new_src == self.target_idx {
            return;
        }

        self.source_idx = new_src;
        self.target_idx = if self.source_idx < self.snapshots.len().saturating_sub(1) {
            self.source_idx + 1
        } else if self.source_idx > 0 {
            self.source_idx - 1
        } else {
            return;
        };

        self.loading = true;
        self.entries.clear();
        self.visible.clear();
        self.list_state.select(None);
        self.error = None;
        self.spinner.reset();

        // A new diff supersedes any load still in flight.
        if let Some(handle) = self.diff_task.take() {
            handle.abort();
        }

        let (tx, rx) = mpsc::unbounded_channel();
        self.rx = rx;

        let repo = self.repo.clone();
        let snapshots = self.snapshots.clone();
        let source_idx = self.source_idx;
        let target_idx = self.target_idx;
        let toasts = self.toasts.clone();

        self.diff_task = Some(tokio::spawn(async move {
            let result = Self::diff_entries(repo, snapshots, source_idx, target_idx, toasts).await;
            let _ = tx.send(result);
        }));
    }

    fn selected_entry(&self) -> Option<&DiffEntry> {
        let vis_idx = self.list_state.selected()?;
        let entry_idx = self.visible.get(vis_idx)?;
        self.entries.get(*entry_idx)
    }

    fn toggle_current(&mut self) {
        let Some(entry) = self.selected_entry() else {
            return;
        };

        if !entry.is_dir {
            return;
        }

        let Some(selected) = self.list_state.selected() else {
            return;
        };

        let entry_idx = self.visible[selected];
        self.entries[entry_idx].expanded = !self.entries[entry_idx].expanded;
        self.build_visible();
    }

    fn render_header(&self, frame: &mut Frame, area: Rect) {
        let src = self.source();
        let tgt = self.target();

        let lw = 4;
        let src_size = utils::format_size_binary(src.snapshot.size(), 3);
        let tgt_size = utils::format_size_binary(tgt.snapshot.size(), 3);
        let lines = vec![
            Line::from(vec![
                Span::styled(format!("{:lw$}", "From", lw = lw), theme::THEME.menu_key),
                Span::raw("  "),
                Span::styled(src.id.to_short_hex(12), theme::THEME.snap_id),
                Span::styled(" @ ", Style::default().fg(theme::THEME.subtext)),
                Span::styled(
                    src.snapshot.hostname.as_deref().unwrap_or("?"),
                    theme::THEME.snap_host,
                ),
                Span::raw("  "),
                Span::styled(
                    utils::pretty_print_timestamp(&src.snapshot.timestamp, None),
                    theme::THEME.snap_date,
                ),
                Span::raw("  "),
                Span::styled(src_size, theme::THEME.file_size),
            ]),
            Line::from(vec![
                Span::styled(format!("{:lw$}", "To", lw = lw), theme::THEME.menu_key),
                Span::raw("  "),
                Span::styled(tgt.id.to_short_hex(12), theme::THEME.snap_id),
                Span::styled(" @ ", Style::default().fg(theme::THEME.subtext)),
                Span::styled(
                    tgt.snapshot.hostname.as_deref().unwrap_or("?"),
                    theme::THEME.snap_host,
                ),
                Span::raw("  "),
                Span::styled(
                    utils::pretty_print_timestamp(&tgt.snapshot.timestamp, None),
                    theme::THEME.snap_date,
                ),
                Span::raw("  "),
                Span::styled(tgt_size, theme::THEME.file_size),
            ]),
        ];

        let widget = Paragraph::new(lines).style(Style::new().bg(theme::THEME.surface));
        frame.render_widget(widget, area);
    }

    fn render_summary(&self, frame: &mut Frame, area: Rect) {
        let c = &self.counts;
        let total = c.new_files
            + c.new_dirs
            + c.deleted_files
            + c.deleted_dirs
            + c.changed_files
            + c.changed_dirs;
        let line = Line::from(vec![
            Span::raw("  "),
            Span::styled(
                format!("+{}  ", c.new_files + c.new_dirs),
                theme::THEME.success,
            ),
            Span::styled(
                format!("~{}  ", c.changed_files + c.changed_dirs),
                theme::THEME.warning,
            ),
            Span::styled(
                format!("-{}  ", c.deleted_files + c.deleted_dirs),
                theme::THEME.error,
            ),
            Span::styled(
                format!("{} total", total),
                Style::default().fg(theme::THEME.subtext),
            ),
            Span::raw("  "),
            Span::styled(
                format!("{} visible", self.visible.len()),
                Style::default().fg(theme::THEME.subtext_dim),
            ),
        ]);
        let widget = Paragraph::new(line).style(Style::new().bg(theme::THEME.surface));
        frame.render_widget(widget, area);
    }

    fn render_filter(&self, frame: &mut Frame, area: Rect) {
        self.filter.render(frame, area, "Filter by path");
    }

    fn render_tree(&mut self, frame: &mut Frame, area: Rect) {
        if self.visible.is_empty() {
            let msg = if self.filter.has_query() {
                "No paths match the filter."
            } else if self.show_all || self.entries.is_empty() {
                "No differences found between snapshots."
            } else {
                "No changes found. Press 'u' to show all entries."
            };
            theme::empty_state(frame, area, "Changes", msg);
            return;
        }

        let max_rows = area.height.saturating_sub(2) as usize;
        let display_len = self.visible.len();

        let items: Vec<ListItem<'_>> = self
            .visible
            .iter()
            .map(|&entry_idx| {
                let entry = &self.entries[entry_idx];
                let indent = "  ".repeat(entry.depth);

                let expand = if entry.is_dir {
                    if entry.expanded {
                        " \u{25BC} "
                    } else {
                        " \u{25B6} "
                    }
                } else {
                    "    "
                };

                let (diff_sym, diff_style) = match entry.diff {
                    NodeDiff::New => ("+", theme::THEME.success),
                    NodeDiff::Deleted => ("-", theme::THEME.error),
                    NodeDiff::Changed => match entry.changed_kind {
                        Some(ChangedKind::Type | ChangedKind::Metadata) => (
                            "~",
                            Style::default()
                                .fg(theme::THEME.peach)
                                .add_modifier(Modifier::BOLD),
                        ),
                        _ => ("~", theme::THEME.warning),
                    },
                    NodeDiff::Unchanged => (" ", Style::default().fg(theme::THEME.subtext_dim)),
                };

                let name_style = if entry.is_dir {
                    Style::default()
                        .fg(theme::THEME.dir_fg)
                        .add_modifier(Modifier::BOLD)
                } else {
                    match entry.diff {
                        NodeDiff::New => Style::default().fg(theme::THEME.green),
                        NodeDiff::Deleted => Style::default().fg(theme::THEME.red),
                        NodeDiff::Changed => match entry.changed_kind {
                            Some(ChangedKind::Type | ChangedKind::Metadata) => {
                                Style::default().fg(theme::THEME.peach)
                            }
                            _ => Style::default().fg(theme::THEME.yellow),
                        },
                        NodeDiff::Unchanged => Style::default().fg(theme::THEME.subtext_dim),
                    }
                };

                ListItem::new(Line::from(vec![
                    Span::raw(indent),
                    Span::styled(expand, theme::THEME.subtext_dim),
                    Span::styled(diff_sym, diff_style),
                    Span::raw(" "),
                    Span::styled(entry.path.display().to_string(), name_style),
                ]))
            })
            .collect();

        let title = format!("Changes ({})", display_len);

        let list = List::new(items)
            .block(theme::block(&title))
            .highlight_style(theme::THEME.selection)
            .highlight_symbol("  ");

        frame.render_stateful_widget(list, area, &mut self.list_state);

        if display_len > max_rows {
            theme::render_scrollbar(
                frame,
                area,
                display_len,
                self.list_state.selected().unwrap_or(0),
            );
        }
    }

    fn render_loading(&self, frame: &mut Frame, area: Rect) {
        let spinner = self.spinner.glyph();
        let msg = Paragraph::new(Line::from(Span::styled(
            format!(" {} Computing differences... ", spinner),
            theme::THEME.info,
        )))
        .block(theme::block("Changes"));
        frame.render_widget(msg, area);
    }

    fn render_error(&self, frame: &mut Frame, area: Rect) {
        let err_text = self
            .error
            .clone()
            .unwrap_or_else(|| "Unknown error".to_string());
        let msg = Paragraph::new(Line::from(Span::styled(err_text, theme::THEME.error)))
            .block(theme::block("Error"));
        frame.render_widget(msg, area);
    }

    fn handle_filter_key(&mut self, key: KeyCode) {
        match self.filter.handle_key(key) {
            FilterAction::Cancel => {
                self.build_visible();
            }
            FilterAction::Apply => {
                self.expand_filter_dirs();
                self.build_visible();
            }
            FilterAction::None => {
                // Live update while editing
                if self.filter.is_active() {
                    self.expand_filter_dirs();
                    self.build_visible();
                }
            }
        }
    }
}

#[async_trait]
impl Screen for DiffScreen {
    async fn on_become_active(&mut self) -> Result<()> {
        // A new diff supersedes any load still in flight.
        if let Some(handle) = self.diff_task.take() {
            handle.abort();
        }

        let (tx, rx) = mpsc::unbounded_channel();
        self.rx = rx;

        let repo = self.repo.clone();
        let snapshots = self.snapshots.clone();
        let source_idx = self.source_idx;
        let target_idx = self.target_idx;
        let toasts = self.toasts.clone();

        self.diff_task = Some(tokio::spawn(async move {
            let result = async {
                repo.reload_master_index().await?;
                Self::diff_entries(repo, snapshots, source_idx, target_idx, toasts).await
            }
            .await;
            let _ = tx.send(result);
        }));

        Ok(())
    }

    fn render(&mut self, frame: &mut Frame) {
        self.spinner.tick();

        while let Ok(result) = self.rx.try_recv() {
            match result {
                Ok(loaded) => {
                    self.entries = loaded.entries;
                    self.counts = loaded.counts;
                    self.build_visible();
                    if !self.visible.is_empty() {
                        self.list_state.select(Some(0));
                    }
                    self.loading = false;
                }
                Err(e) => {
                    self.error = Some(format!("{e}"));
                    self.loading = false;
                }
            }
        }

        let inner = frame.area().inner(theme::content_margin());

        let detail_h = if self.loading || self.error.is_some() {
            0
        } else {
            1
        };
        let filter_h = if self.filter.is_active() { 3 } else { 0 };
        let footer = theme::key_hint_lines(&self.help_hints(), inner.width);

        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(1),
                Constraint::Length(2),
                Constraint::Length(detail_h),
                Constraint::Min(3),
                Constraint::Length(filter_h),
                Constraint::Length(footer.len() as u16),
            ])
            .split(inner);

        self.last_height = chunks[3].height.saturating_sub(2) as usize;
        self.last_tree_area = chunks[3];

        frame.render_widget(
            Paragraph::new(Line::from(Span::styled("Diff", theme::THEME.menu_key)))
                .style(Style::new().bg(theme::THEME.surface)),
            chunks[0],
        );

        self.render_header(frame, chunks[1]);

        if self.loading {
            self.render_loading(frame, chunks[3]);
        } else if self.error.is_some() {
            self.render_error(frame, chunks[3]);
        } else {
            self.render_summary(frame, chunks[2]);
            self.render_tree(frame, chunks[3]);
        }

        if self.filter.is_active() {
            self.render_filter(frame, chunks[4]);
        }
        frame.render_widget(Paragraph::new(Text::from(footer)), chunks[5]);
    }

    async fn handle_key(&mut self, key: KeyEvent) -> Option<Transition> {
        if self.loading {
            // Let the user back out of a long diff load; the background task
            // finishes harmlessly once its receiver is dropped.
            return match key.code {
                KeyCode::Esc => Some(Transition::Pop),
                _ => None,
            };
        }

        if self.filter.is_active() {
            self.handle_filter_key(key.code);
            return None;
        }

        match key.code {
            KeyCode::Esc => {
                if self.filter.has_query() {
                    self.filter.clear();
                    self.build_visible();
                    None
                } else {
                    Some(Transition::Pop)
                }
            }
            KeyCode::Enter | KeyCode::Right => {
                self.toggle_current();
                None
            }
            KeyCode::Left | KeyCode::Backspace => {
                let entry = self.selected_entry()?;
                if entry.is_dir && entry.expanded {
                    let selected = self.list_state.selected()?;
                    let entry_idx = self.visible[selected];
                    self.entries[entry_idx].expanded = false;
                    self.build_visible();
                }
                None
            }
            KeyCode::Char('u') => {
                self.show_all = !self.show_all;
                self.build_visible();
                None
            }
            KeyCode::Char('/') => {
                self.filter.open();
                None
            }
            KeyCode::Char(',') | KeyCode::Char('<') => {
                self.navigate_snapshot(-1);
                None
            }
            KeyCode::Char('.') | KeyCode::Char('>') => {
                self.navigate_snapshot(1);
                None
            }
            key if self
                .list_state
                .handle_nav_keys(key, self.visible.len(), self.last_height) =>
            {
                None
            }
            _ => None,
        }
    }

    async fn handle_mouse(&mut self, mouse: MouseEvent) -> bool {
        if self.loading
            || self.error.is_some()
            || self.filter.is_active()
            || !matches!(
                mouse.kind,
                crossterm::event::MouseEventKind::Down(MouseButton::Left)
            )
        {
            return false;
        }
        let Some(idx) = click_to_index(mouse.row, self.list_state.offset(), self.last_tree_area, 0)
        else {
            return false;
        };
        if idx < self.visible.len() {
            self.list_state.select(Some(idx));
            return true;
        }
        false
    }

    fn help_hints(&self) -> Vec<(&'static str, &'static str)> {
        if self.loading {
            return vec![("Esc", "back"), ("q", "back")];
        }
        let mut hints = vec![
            ("Esc", "back"),
            ("\u{2191}\u{2193} j/k", "navigate"),
            ("Enter", "toggle dir"),
            (
                "u",
                if self.show_all {
                    "hide unchanged"
                } else {
                    "show all"
                },
            ),
            ("/", "filter"),
        ];
        if self.source_idx > 0 {
            hints.push(("<", "prev"));
        }
        if self.source_idx < self.snapshots.len().saturating_sub(1) {
            hints.push((">", "next"));
        }
        hints.push(("q", "back"));
        hints
    }

    fn text_input_active(&self) -> bool {
        self.filter.is_active()
    }

    fn request_shutdown(&mut self) {
        if let Some(handle) = self.diff_task.take() {
            handle.abort();
        }
    }

    async fn shutdown(&mut self) {
        self.request_shutdown();
    }

    fn wants_animation(&self) -> bool {
        self.loading
    }

    impl_attach_toasts!(toasts);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        backend::{StorageBackend, mock::MockBackend},
        common::defaults::TEST_REPO_CONFIG,
        repository::repo::{Auth, THIS_REPOSITORY_VERSION},
    };
    use zeroize::Zeroizing;

    async fn test_screen() -> Result<DiffScreen> {
        let auth = Auth {
            username: "test".to_string(),
            password: Zeroizing::new("password".to_string()),
        };
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;
        Ok(DiffScreen::new(repo, Arc::new(Vec::new()), 0, 0))
    }

    #[tokio::test]
    async fn clearing_a_filter_recovers_the_selection() -> Result<()> {
        let mut screen = test_screen().await?;
        screen.entries.push(DiffEntry {
            path: PathBuf::from("file.txt"),
            depth: 0,
            diff: NodeDiff::Unchanged,
            changed_kind: None,
            is_dir: false,
            has_changes: true,
            expanded: false,
        });

        screen.filter.open();
        for ch in ['z', 'z', 'z'] {
            screen.filter.handle_key(KeyCode::Char(ch));
        }
        screen.filter.handle_key(KeyCode::Enter);
        screen.build_visible();
        assert!(screen.visible.is_empty());
        assert_eq!(screen.list_state.selected(), None);

        screen.filter.clear();
        screen.build_visible();
        assert_eq!(screen.visible.len(), 1);
        assert_eq!(
            screen.list_state.selected(),
            Some(0),
            "clearing a no-match filter must reselect the first visible entry"
        );
        Ok(())
    }
}
