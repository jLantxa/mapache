use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use indicatif::{MultiProgress, ProgressBar, ProgressState, ProgressStyle};
use parking_lot::Mutex;

use crate::{
    common::{defaults::UI_RATE_ESTIMATOR_WINDOW, global::GlobalOpts},
    ui::{
        SPINNER_TICK_CHARS,
        cli::{color::Colorize, with_scan_bar},
        default_bar_draw_target, default_progress_style,
        events::{Event, EventSender, RestoreEvent, RestoreStage},
    },
    utils::{self, rate_estimator::RateEstimator},
};

struct CliRestoreState {
    processed_items_count: Arc<AtomicU64>,
    processed_bytes_count: Arc<AtomicU64>,
    skipped_bytes_count: Arc<AtomicU64>,
    error_counter: Arc<AtomicU64>,
    warning_counter: Arc<AtomicU64>,
    mp: MultiProgress,
    status_bar: ProgressBar,
    progress_bar: ProgressBar,
    companion_bar: ProgressBar,
    num_expected_items: Arc<AtomicU64>,
    num_expected_bytes: Arc<AtomicU64>,
    rate_estimator: Arc<Mutex<RateEstimator>>,
    determined_style: ProgressStyle,
}

impl CliRestoreState {
    fn finalize(&self) {
        self.companion_bar.finish_and_clear();
        self.progress_bar.finish_and_clear();
        self.status_bar.finish_and_clear();
        let _ = self.mp.clear();
    }

    fn set_stage(&self, stage: RestoreStage) {
        self.status_bar.set_message(stage.as_str().to_string());

        if matches!(
            stage,
            RestoreStage::CreatingHardlinks | RestoreStage::RestoringMetadata
        ) {
            // File data copy is done; stop showing ETA/rate which no longer apply.
            let done_style = default_progress_style()
                .tick_chars(SPINNER_TICK_CHARS)
                .with_key(
                    "custom_elapsed",
                    |_state: &ProgressState, w: &mut dyn std::fmt::Write| {
                        let _ = w.write_str(&utils::pretty_print_duration(_state.elapsed()));
                    },
                )
                .with_key(
                    "processed_bytes_fmt",
                    move |state: &ProgressState, w: &mut dyn std::fmt::Write| {
                        let current = state.pos();
                        let total = state.len().unwrap_or(0);
                        let _ = w.write_str(&utils::format_size_binary(current, 3));
                        if total > current {
                            let _ = write!(w, " / {}", utils::format_size_binary(total, 3));
                        }
                    },
                )
                .template("[{percent} %] [{bar:20.cyan/white}] [{custom_elapsed}] [{processed_bytes_fmt}]")
                .expect("Invalid progress bar template for restore post-copy");
            self.progress_bar.set_style(done_style);
        }
    }

    fn set_visited_nodes(&self, _count: u64) {
        // Intentionally no-op: NodeVisited events were overwriting the
        // processed-items counter when interleaved with ItemProcessed events
        // from batched restore_packs flushes.
    }

    fn resize_workload(&self, num_expected_items: u64, num_expected_bytes: u64) {
        self.num_expected_items
            .store(num_expected_items, Ordering::Relaxed);
        self.num_expected_bytes
            .store(num_expected_bytes, Ordering::Relaxed);
        self.progress_bar.set_length(num_expected_bytes);
        self.processed_items_count.store(0, Ordering::Relaxed);
        self.skipped_bytes_count.store(0, Ordering::Relaxed);
        self.rate_estimator.lock().reset();
        self.progress_bar.set_style(self.determined_style.clone());
    }

    fn processed_item(&self, _path: &Path) {
        let total = self.processed_items_count.fetch_add(1, Ordering::Relaxed) + 1;
        let expected = self.num_expected_items.load(Ordering::Relaxed);
        if total.is_multiple_of(10) || total == expected {
            self.companion_bar.set_position(total);
        }
    }

    fn processed_bytes(&self, bytes: u64) {
        self.processed_bytes_count
            .fetch_add(bytes, Ordering::Relaxed);
        self.progress_bar.inc(bytes);
        let pos = self.progress_bar.position() as f64;
        self.rate_estimator.lock().observe(pos);
    }

    fn skipped_bytes(&self, bytes: u64) {
        self.skipped_bytes_count.fetch_add(bytes, Ordering::Relaxed);
    }

    fn error(&self, msg: &str) {
        self.error_counter.fetch_add(1, Ordering::Relaxed);
        let _ = self.mp.println(format!("{} {msg}", "Error:".bold().red()));
    }

    fn warning(&self, msg: &str) {
        self.warning_counter.fetch_add(1, Ordering::Relaxed);
        let _ = self
            .mp
            .println(format!("{} {msg}", "Warning:".bold().yellow()));
    }

    fn log(&self, msg: String) {
        let _ = self.mp.println(msg);
    }
}

impl Drop for CliRestoreState {
    fn drop(&mut self) {
        self.finalize();
    }
}

#[allow(clippy::type_complexity)]
pub(crate) fn make_event_sender(
    num_expected_items: Option<u64>,
    num_expected_bytes: Option<u64>,
) -> (
    EventSender,
    Arc<AtomicU64>,
    Arc<AtomicU64>,
    Arc<AtomicU64>,
    Arc<AtomicU64>,
    Arc<AtomicU64>,
) {
    let refresh_interval = GlobalOpts::progress_refresh_interval();
    let mp = MultiProgress::with_draw_target(default_bar_draw_target());

    let processed_items_count = Arc::new(AtomicU64::new(0));
    let processed_bytes_count = Arc::new(AtomicU64::new(0));
    let skipped_bytes_count = Arc::new(AtomicU64::new(0));
    let error_counter = Arc::new(AtomicU64::new(0));
    let warning_counter = Arc::new(AtomicU64::new(0));
    let num_expected_items_atom = Arc::new(AtomicU64::new(num_expected_items.unwrap_or(0)));
    let num_expected_bytes_atom = Arc::new(AtomicU64::new(num_expected_bytes.unwrap_or(0)));

    let rate_estimator = Arc::new(Mutex::new(RateEstimator::new(UI_RATE_ESTIMATOR_WINDOW)));

    let progress_bar = if num_expected_items.is_none() || num_expected_bytes.is_none() {
        mp.add(ProgressBar::no_length())
    } else {
        mp.add(ProgressBar::new(num_expected_bytes.unwrap_or(0)))
    };

    let companion_bar = mp.add(ProgressBar::no_length());

    let base_style = default_progress_style()
        .tick_chars(SPINNER_TICK_CHARS)
        .with_key(
            "custom_elapsed",
            |_state: &ProgressState, w: &mut dyn std::fmt::Write| {
                let _ = w.write_str(&utils::pretty_print_duration(_state.elapsed()));
            },
        )
        .with_key(
            "processed_bytes_fmt",
            move |state: &ProgressState, w: &mut dyn std::fmt::Write| {
                let current = state.pos();
                let total = state.len().unwrap_or(0);
                let _ = w.write_str(&utils::format_size_binary(current, 3));
                if total > current {
                    let _ = write!(w, " / {}", utils::format_size_binary(total, 3));
                }
            },
        )
        .with_key("custom_eta", {
            let re = rate_estimator.clone();
            move |state: &ProgressState, w: &mut dyn std::fmt::Write| {
                let pos = state.pos() as f64;
                let total = state.len().map(|l| l as f64);
                match re.lock().eta(pos, total.unwrap_or(pos)) {
                    Some(d) => {
                        let _ = w.write_str(&utils::pretty_print_duration(d));
                    }
                    None => {
                        let _ = w.write_str("--");
                    }
                }
            }
        })
        .with_key("data_rate", {
            let re = rate_estimator.clone();
            move |_state: &ProgressState, w: &mut dyn std::fmt::Write| {
                let rate = re.lock().rate().floor() as u64;
                let _ = w.write_str(&utils::format_size_binary(rate, 2));
            }
        });
    let determined_style = base_style
        .clone()
        .template("[{percent} %] [{bar:20.cyan/white}] [{custom_elapsed}] [{processed_bytes_fmt}] [{data_rate}/s] [ETA: {custom_eta}]")
        .expect("Invalid progress bar template for restore progress");
    let scanning_style = with_scan_bar(
        base_style
            .template("[{scan_bar}] [{custom_elapsed}] [{processed_bytes_fmt}]")
            .expect("Invalid progress bar template for restore scan"),
    );
    progress_bar.set_style(
        if num_expected_items.is_some() && num_expected_bytes.is_some() {
            determined_style.clone()
        } else {
            scanning_style
        },
    );
    progress_bar.enable_steady_tick(refresh_interval);

    let items_clone = processed_items_count.clone();
    let num_items_clone = num_expected_items_atom.clone();
    let err_clone = error_counter.clone();
    let warn_clone = warning_counter.clone();
    let skipped_clone = skipped_bytes_count.clone();
    companion_bar.set_style(
        default_progress_style()
            .template("[{processed_items_fmt}] {skipped_fmt}[{errors} errors, {warnings} warnings]")
            .expect("Invalid progress bar template for restore companion bar")
            .with_key(
                "processed_items_fmt",
                move |_state: &ProgressState, w: &mut dyn std::fmt::Write| {
                    let items = items_clone.load(Ordering::Relaxed);
                    let total = num_items_clone.load(Ordering::Relaxed);

                    if items < total {
                        let _ = write!(w, "{items} / {total} items");
                    } else {
                        let _ = write!(w, "{items} items");
                    }
                },
            )
            .with_key(
                "skipped_fmt",
                move |_state: &ProgressState, w: &mut dyn std::fmt::Write| {
                    let skipped = skipped_clone.load(Ordering::Relaxed);
                    if skipped > 0 {
                        let _ = write!(w, "[skipped {}]", utils::format_size_binary(skipped, 3));
                    }
                },
            )
            .with_key(
                "errors",
                move |_state: &ProgressState, w: &mut dyn std::fmt::Write| {
                    let _ = write!(w, "{}", err_clone.load(Ordering::Relaxed));
                },
            )
            .with_key(
                "warnings",
                move |_state: &ProgressState, w: &mut dyn std::fmt::Write| {
                    let _ = write!(w, "{}", warn_clone.load(Ordering::Relaxed));
                },
            ),
    );
    companion_bar.enable_steady_tick(refresh_interval);

    let status_bar = mp.add(ProgressBar::no_length());
    status_bar.set_style(
        ProgressStyle::default_spinner()
            .template("{spinner:.cyan} {msg}")
            .expect("Invalid progress bar template for restore status")
            .tick_chars(SPINNER_TICK_CHARS),
    );
    status_bar.set_message("Planning restore...".to_string());
    status_bar.enable_steady_tick(refresh_interval);

    let state = Arc::new(CliRestoreState {
        processed_items_count: processed_items_count.clone(),
        processed_bytes_count: processed_bytes_count.clone(),
        skipped_bytes_count: skipped_bytes_count.clone(),
        error_counter: error_counter.clone(),
        warning_counter: warning_counter.clone(),
        mp,
        status_bar,
        progress_bar,
        companion_bar,
        num_expected_items: num_expected_items_atom,
        num_expected_bytes: num_expected_bytes_atom,
        rate_estimator,
        determined_style,
    });

    let sender: EventSender = Arc::new(move |event: Event| {
        let Event::Restore(ev) = event else { return };
        match ev {
            RestoreEvent::NodeVisited(_count) => {
                state.set_visited_nodes(_count);
            }
            RestoreEvent::PlanBuilt {
                total_items: t,
                total_bytes: b,
            } => {
                state.resize_workload(t, b);
            }
            RestoreEvent::Stage(stage) => {
                state.set_stage(stage);
            }
            RestoreEvent::ItemProcessed(ref path) => {
                state.processed_item(path);
            }
            RestoreEvent::BytesProcessed(bytes) => {
                state.processed_bytes(bytes);
            }
            RestoreEvent::BlobsSkipped { count: _, bytes } => {
                state.processed_bytes(bytes);
                state.skipped_bytes(bytes);
            }
            RestoreEvent::Warning(ref msg) => {
                state.warning(msg);
            }
            RestoreEvent::Error(ref msg) => {
                state.error(msg);
            }
            RestoreEvent::Log(ref msg) => {
                state.log(msg.clone());
            }
            RestoreEvent::Finished => {
                state.finalize();
            }
        }
    });

    (
        sender,
        error_counter,
        warning_counter,
        processed_items_count,
        processed_bytes_count,
        skipped_bytes_count,
    )
}
