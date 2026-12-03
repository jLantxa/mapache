use ratatui::{
    Frame,
    layout::{Constraint, Direction, Layout, Margin, Rect},
    style::Style,
    text::{Line, Span, Text},
    widgets::{Cell, Paragraph, Row, Table},
};

use crate::{
    common::{ID, defaults::SHORT_SNAPSHOT_ID_LEN},
    repository::snapshot::SnapshotSummary,
    ui::tui::{screens::snapshot::progress::SummaryResult, theme, widgets::Toast},
    utils,
};

pub fn render_summary(frame: &mut Frame, summary: &Option<SummaryResult>, dry_run: bool) {
    let area = frame.area();
    let inner = area.inner(theme::content_margin());

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(10), Constraint::Length(1)])
        .split(inner);

    match summary {
        Some(SummaryResult::Success {
            summary,
            snapshot_id,
            duration,
        }) => {
            render_success(
                frame,
                chunks[0],
                summary.as_ref(),
                snapshot_id,
                *duration,
                dry_run,
            );
        }
        Some(SummaryResult::Cancelled) => {
            Toast::with_text(
                "Cancelled",
                theme::THEME.yellow,
                Text::from(vec![
                    Line::from("Snapshot was cancelled."),
                    Line::from(""),
                    Line::from(if dry_run {
                        "No repository data was written."
                    } else {
                        "Some data may have been written to the repository."
                    }),
                    Line::from(if dry_run {
                        "No cleanup is needed."
                    } else {
                        "You may want to run 'clean' to clean up."
                    }),
                ]),
            )
            .render(area, frame);
        }
        Some(SummaryResult::Error(msg)) => {
            Toast::new("Error", theme::THEME.red, msg).render(area, frame);
        }
        Some(SummaryResult::NoChanges) => {
            Toast::with_text(
                "No Changes",
                theme::THEME.blue,
                Text::from(vec![
                    Line::from("No changes detected since parent."),
                    Line::from(""),
                    Line::from("Snapshot was skipped."),
                ]),
            )
            .render(area, frame);
        }
        None => {
            Toast::new(
                "Info",
                theme::THEME.blue,
                "Waiting for snapshot to complete...",
            )
            .render(area, frame);
        }
    }

    render_footer(frame, chunks[1], summary);
}

fn render_success(
    frame: &mut Frame,
    area: Rect,
    summary: &SnapshotSummary,
    snapshot_id: &ID,
    duration: std::time::Duration,
    dry_run: bool,
) {
    let inner = area.inner(Margin::new(1, 1));
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(5),
            Constraint::Length(6),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .split(inner);

    let col_label: u16 = 10;
    let avail = inner.width.saturating_sub(col_label + 4);
    let col_w = (avail / 4).max(6);

    let header = Row::new([
        Cell::from("").style(Style::default()),
        Cell::from("new").style(Style::default().fg(theme::THEME.green).bold()),
        Cell::from("changed").style(Style::default().fg(theme::THEME.yellow).bold()),
        Cell::from("deleted").style(Style::default().fg(theme::THEME.red).bold()),
        Cell::from("unchanged").style(Style::default().bold()),
    ]);

    let files_row = Row::new([
        Cell::from("Files").style(Style::default().bold()),
        Cell::from(summary.diff_counts.new_files.to_string())
            .style(Style::default().fg(theme::THEME.green)),
        Cell::from(summary.diff_counts.changed_files.to_string())
            .style(Style::default().fg(theme::THEME.yellow)),
        Cell::from(summary.diff_counts.deleted_files.to_string())
            .style(Style::default().fg(theme::THEME.red)),
        Cell::from(summary.diff_counts.unchanged_files.to_string()),
    ]);

    let dirs_row = Row::new([
        Cell::from("Dirs").style(Style::default().bold()),
        Cell::from(summary.diff_counts.new_dirs.to_string())
            .style(Style::default().fg(theme::THEME.green)),
        Cell::from(summary.diff_counts.changed_dirs.to_string())
            .style(Style::default().fg(theme::THEME.yellow)),
        Cell::from(summary.diff_counts.deleted_dirs.to_string())
            .style(Style::default().fg(theme::THEME.red)),
        Cell::from(summary.diff_counts.unchanged_dirs.to_string()),
    ]);

    let table = Table::new(
        [header, files_row, dirs_row],
        [
            Constraint::Length(col_label),
            Constraint::Length(col_w),
            Constraint::Length(col_w),
            Constraint::Length(col_w),
            Constraint::Length(col_w),
        ],
    )
    .block(theme::block("Changes since parent snapshot"));
    frame.render_widget(table, chunks[0]);

    let raw_data_str = utils::format_size_binary(summary.raw_bytes, 3);
    let enc_data_str = utils::format_size_binary(summary.encoded_bytes, 3);
    let raw_meta_str = utils::format_size_binary(summary.meta_raw_bytes, 3);
    let enc_meta_str = utils::format_size_binary(summary.meta_encoded_bytes, 3);
    let raw_total_str = utils::format_size_binary(summary.total_raw_bytes, 3);
    let enc_total_str = utils::format_size_binary(summary.total_encoded_bytes, 3);
    let ratio_data_str = utils::format_ratio(summary.raw_bytes, summary.encoded_bytes);
    let ratio_meta_str = utils::format_ratio(summary.meta_raw_bytes, summary.meta_encoded_bytes);
    let ratio_total_str = utils::format_ratio(summary.total_raw_bytes, summary.total_encoded_bytes);

    // Size every column from both its header and its values, so a narrow
    // value (e.g. "1 B") can never truncate a longer header such as
    // "Compressed".
    let column_width = |header: &str, values: &[&str]| -> u16 {
        let content_width = values
            .iter()
            .map(|value| value.len())
            .chain(std::iter::once(header.len()))
            .max()
            .unwrap_or(header.len());
        (content_width + 2) as u16
    };

    let label_w = column_width("", &["Data", "Metadata", "Total"]);
    let raw_col_w = column_width("Raw", &[&raw_data_str, &raw_meta_str, &raw_total_str]);
    let enc_col_w = column_width(
        "Compressed",
        &[&enc_data_str, &enc_meta_str, &enc_total_str],
    );
    let ratio_col_w = column_width(
        "Ratio",
        &[&ratio_data_str, &ratio_meta_str, &ratio_total_str],
    );
    let ratio_style = Style::default().fg(theme::THEME.subtext_dim);

    let data_header = Row::new([
        Cell::from(""),
        Cell::from("Raw").style(Style::default().fg(theme::THEME.yellow).bold()),
        Cell::from("Compressed").style(Style::default().fg(theme::THEME.green).bold()),
        Cell::from("Ratio").style(ratio_style.bold()),
    ]);

    let data_rows = [
        Row::new([
            Cell::from("Data").style(Style::default().bold()),
            Cell::from(raw_data_str).style(Style::default().fg(theme::THEME.yellow)),
            Cell::from(enc_data_str).style(Style::default().fg(theme::THEME.green)),
            Cell::from(ratio_data_str).style(ratio_style),
        ]),
        Row::new([
            Cell::from("Metadata").style(Style::default().bold()),
            Cell::from(raw_meta_str).style(Style::default().fg(theme::THEME.yellow)),
            Cell::from(enc_meta_str).style(Style::default().fg(theme::THEME.green)),
            Cell::from(ratio_meta_str).style(ratio_style),
        ]),
        Row::new([
            Cell::from("Total").style(Style::default().bold()),
            Cell::from(raw_total_str).style(Style::default().fg(theme::THEME.yellow).bold()),
            Cell::from(enc_total_str).style(Style::default().fg(theme::THEME.green).bold()),
            Cell::from(ratio_total_str).style(ratio_style.bold()),
        ]),
    ];

    let data_table = Table::new(
        std::iter::once(data_header).chain(data_rows),
        [
            Constraint::Length(label_w),
            Constraint::Length(raw_col_w),
            Constraint::Length(enc_col_w),
            Constraint::Length(ratio_col_w),
        ],
    )
    .block(theme::block(if dry_run {
        "Dry run: estimated additions"
    } else {
        "This snapshot added"
    }));
    frame.render_widget(data_table, chunks[1]);

    let skipped_suffix = if summary.skipped_items == 0 {
        String::new()
    } else {
        format!("; skipped {} items", summary.skipped_items)
    };
    let stats_line = Line::from(vec![Span::raw(format!(
        "Processed {} and {} items in {}{}",
        utils::format_size_binary(summary.processed_bytes, 3),
        summary.processed_items_count,
        utils::pretty_print_duration(duration),
        skipped_suffix,
    ))]);
    frame.render_widget(Paragraph::new(stats_line), chunks[2]);

    let id_line = if dry_run {
        Line::from("Dry run: no snapshot saved")
    } else {
        Line::from(vec![
            Span::styled("Snapshot ID: ", Style::default().bold()),
            Span::styled(
                snapshot_id.to_short_hex(SHORT_SNAPSHOT_ID_LEN),
                theme::THEME.snap_id,
            ),
        ])
    };
    frame.render_widget(Paragraph::new(id_line), chunks[3]);
}

fn render_footer(frame: &mut Frame, area: Rect, summary: &Option<SummaryResult>) {
    let footer = match summary {
        Some(SummaryResult::Success { .. })
        | Some(SummaryResult::Cancelled)
        | Some(SummaryResult::Error(_))
        | Some(SummaryResult::NoChanges) => {
            theme::key_hint_footer(&[("Enter", "done"), ("Esc", "done"), ("q", "back")])
        }
        _ => theme::key_hint_footer(&[("q", "back")]),
    };
    frame.render_widget(Paragraph::new(footer), area);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ui::tui::test_support;

    #[test]
    fn dry_run_summary_does_not_claim_a_saved_snapshot() {
        let result = Some(SummaryResult::Success {
            summary: Box::default(),
            snapshot_id: ID::default(),
            duration: std::time::Duration::ZERO,
        });
        let text = test_support::render_text(100, 30, |frame| {
            render_summary(frame, &result, true);
        });
        assert!(text.contains("Dry run: no snapshot saved"));
        assert!(!text.contains("Snapshot ID:"));
    }

    #[test]
    fn summary_shows_skipped_item_count() {
        let result = Some(SummaryResult::Success {
            summary: Box::new(SnapshotSummary {
                skipped_items: 3,
                ..Default::default()
            }),
            snapshot_id: ID::default(),
            duration: std::time::Duration::ZERO,
        });
        let text = test_support::render_text(100, 30, |frame| {
            render_summary(frame, &result, false);
        });

        assert!(text.contains("skipped 3 items"));
    }

    #[test]
    fn summary_shows_compression_ratios() {
        let result = Some(SummaryResult::Success {
            summary: Box::new(SnapshotSummary {
                raw_bytes: 300,
                encoded_bytes: 100,
                meta_raw_bytes: 50,
                meta_encoded_bytes: 25,
                total_raw_bytes: 350,
                total_encoded_bytes: 125,
                ..Default::default()
            }),
            snapshot_id: ID::default(),
            duration: std::time::Duration::ZERO,
        });
        let text = test_support::render_text(100, 30, |frame| {
            render_summary(frame, &result, false);
        });

        assert!(text.contains("Compressed"));
        assert!(text.contains("Ratio"));
        assert!(text.contains("3.0x"));
        assert!(text.contains("2.0x"));
        assert!(text.contains("2.8x"));
    }
}
