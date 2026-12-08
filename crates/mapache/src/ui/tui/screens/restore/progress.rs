use std::time::Instant;

use ratatui::{Frame, layout::Rect};

use crate::ui::{
    events::RestoreEvent,
    tui::{
        theme,
        widgets::{TaskProgressState, TaskProgressWidget},
    },
};

pub fn handle_event(state: &mut TaskProgressState, event: RestoreEvent) {
    match event {
        RestoreEvent::NodeVisited(_) => {}
        RestoreEvent::PlanBuilt {
            total_items,
            total_bytes,
        } => {
            state.scanning = false;
            state.processed_items = 0;
            state.start_time = Instant::now();
            state.rate_estimator.reset();
            state.set_expected(total_items, total_bytes);
        }
        RestoreEvent::Stage(stage) => {
            state.set_message(stage.as_str().to_string());
        }
        RestoreEvent::ItemProcessed(_) => {
            state.add_processed_items(1);
        }
        RestoreEvent::BytesProcessed(bytes) => {
            state.add_processed_bytes(bytes);
        }
        RestoreEvent::BlobsSkipped { count: _, bytes } => {
            state.skipped_bytes += bytes;
            state.add_processed_bytes(bytes);
        }
        RestoreEvent::Error(err) => {
            state.add_error(err);
        }
        RestoreEvent::Warning(warn) => {
            state.add_warning(warn);
        }
        RestoreEvent::Log(_) => {}
        RestoreEvent::Finished => {
            state.finish();
        }
    }
}

pub fn render_progress(frame: &mut Frame, area: Rect, state: &TaskProgressState) {
    let widget = TaskProgressWidget::new(state, "Restore");
    let inner = area.inner(theme::content_margin());
    widget.render(frame, inner);
}
