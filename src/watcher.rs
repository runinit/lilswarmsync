//! Filesystem event monitoring. Wraps the `notify` crate with debouncing,
//! a polling fallback, and filtering of access-only and state-dir events.

use notify::{
    Config as NotifyConfig, Event, RecommendedWatcher, RecursiveMode, Watcher as _,
    event::{AccessKind, AccessMode, EventKind},
};
use std::io;
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{Sender, error::TrySendError};

const IGNORED_DIR_NAMES: &[&str] = &[".lil"];

pub fn spawn(
    root: PathBuf,
    debounce_ms: u64,
    poll: bool,
    tx: Sender<Vec<PathBuf>>,
) -> io::Result<thread::JoinHandle<()>> {
    if poll {
        Ok(thread::spawn(move || run_polling(debounce_ms, tx)))
    } else {
        spawn_watcher(root, debounce_ms, tx)
    }
}

fn spawn_watcher(
    root: PathBuf,
    debounce_ms: u64,
    tx: Sender<Vec<PathBuf>>,
) -> io::Result<thread::JoinHandle<()>> {
    let (watch_tx, watch_rx) = mpsc::channel();
    let mut watcher = RecommendedWatcher::new(
        move |result| {
            let _ = watch_tx.send(result);
        },
        NotifyConfig::default(),
    )
    .map_err(io::Error::other)?;

    watcher
        .watch(&root, RecursiveMode::Recursive)
        .map_err(io::Error::other)?;

    let debounce = Duration::from_millis(debounce_ms.max(20));
    Ok(thread::spawn(move || {
        let rescan_pending = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _watcher = watcher;
        while let Ok(result) = watch_rx.recv() {
            let mut batch = Batch::default();
            batch.add(result);
            drain_debounce_window(&watch_rx, debounce, &mut batch);
            // An empty path list asks the daemon for a full rescan.
            if batch.needs_rescan {
                send_batch(&tx, &rescan_pending, Vec::new());
                continue;
            }
            let mut paths = batch.paths;
            paths.retain(|path| !is_ignored_event_path(path));
            paths.sort();
            paths.dedup();
            if !paths.is_empty() {
                send_batch(&tx, &rescan_pending, paths);
            }
        }
    }))
}

#[derive(Default)]
struct Batch {
    paths: Vec<PathBuf>,
    needs_rescan: bool,
}

impl Batch {
    fn add(&mut self, result: notify::Result<Event>) {
        match result {
            Ok(event) => {
                tracing::debug!("filesystem event: {:?}", event.kind);
                // The OS dropped events (e.g. inotify queue overflow): the
                // individual paths can no longer be trusted to be complete.
                if event.need_rescan() {
                    tracing::warn!("filesystem events were dropped; scheduling full rescan");
                    self.needs_rescan = true;
                } else if is_relevant_event(&event) {
                    self.paths.extend(event.paths);
                }
            }
            Err(err) => {
                tracing::warn!("filesystem watch error: {err}; scheduling full rescan");
                self.needs_rescan = true;
            }
        }
    }
}

fn drain_debounce_window(
    rx: &mpsc::Receiver<notify::Result<Event>>,
    debounce: Duration,
    batch: &mut Batch,
) {
    let deadline = Instant::now() + debounce;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return;
        }

        match rx.recv_timeout(remaining) {
            Ok(result) => batch.add(result),
            Err(mpsc::RecvTimeoutError::Timeout) => return,
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
    }
}

fn is_relevant_event(event: &Event) -> bool {
    !matches!(
        event.kind,
        EventKind::Access(
            AccessKind::Any
                | AccessKind::Read
                | AccessKind::Open(_)
                | AccessKind::Close(AccessMode::Read)
                | AccessKind::Close(AccessMode::Execute)
                | AccessKind::Close(AccessMode::Other)
                | AccessKind::Other
        )
    )
}

fn is_ignored_event_path(path: &std::path::Path) -> bool {
    path.components().any(|component| {
        let name = component.as_os_str().to_string_lossy();
        IGNORED_DIR_NAMES.contains(&name.as_ref())
    })
}

fn run_polling(interval_ms: u64, tx: Sender<Vec<PathBuf>>) {
    let interval = Duration::from_millis(interval_ms.max(50));
    loop {
        thread::sleep(interval);
        // Poll ticks are full rescans and repeat every interval, so a
        // full queue (daemon still scanning) just skips this tick.
        match tx.try_send(Vec::new()) {
            Ok(()) | Err(TrySendError::Full(_)) => {}
            Err(TrySendError::Closed(_)) => return,
        }
    }
}

/// Send one batch without blocking the watcher thread. If the bounded
/// queue is full, the batch's individual paths are dropped but a full
/// rescan is queued behind everything else (from a helper thread, at
/// most one at a time), so nothing is lost: the rescan observes every
/// dropped path.
fn send_batch(
    tx: &Sender<Vec<PathBuf>>,
    rescan_pending: &std::sync::Arc<std::sync::atomic::AtomicBool>,
    batch: Vec<PathBuf>,
) {
    use std::sync::atomic::Ordering;
    match tx.try_send(batch) {
        Ok(()) | Err(TrySendError::Closed(_)) => {}
        Err(TrySendError::Full(_)) => {
            if !rescan_pending.swap(true, Ordering::SeqCst) {
                let tx = tx.clone();
                let rescan_pending = std::sync::Arc::clone(rescan_pending);
                thread::spawn(move || {
                    let _ = tx.blocking_send(Vec::new());
                    rescan_pending.store(false, Ordering::SeqCst);
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn ignores_state_dir_events() {
        assert!(is_ignored_event_path(Path::new(
            "/tmp/root/.lil/entries.bin"
        )));
        assert!(is_ignored_event_path(Path::new(".lil/recv-file")));
        assert!(!is_ignored_event_path(Path::new("/tmp/root/file.txt")));
    }

    #[test]
    fn dropped_events_and_errors_request_rescan() {
        let mut batch = Batch::default();
        batch.add(Ok(Event::new(EventKind::Modify(
            notify::event::ModifyKind::Any,
        ))
        .add_path("/tmp/root/a.txt".into())));
        assert!(!batch.needs_rescan);
        assert_eq!(batch.paths.len(), 1);

        batch.add(Ok(
            Event::new(EventKind::Other).set_flag(notify::event::Flag::Rescan)
        ));
        assert!(batch.needs_rescan);

        let mut batch = Batch::default();
        batch.add(Err(notify::Error::generic("queue overflow")));
        assert!(batch.needs_rescan);
    }

    #[tokio::test]
    async fn full_queue_collapses_to_a_full_rescan() {
        use std::sync::{Arc, atomic::AtomicBool};
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<PathBuf>>(1);
        let pending = Arc::new(AtomicBool::new(false));

        send_batch(&tx, &pending, vec![PathBuf::from("/a")]);
        // Queue is now full: this batch is dropped, but a rescan
        // (empty vec) must be queued behind the first batch.
        send_batch(&tx, &pending, vec![PathBuf::from("/b")]);
        send_batch(&tx, &pending, vec![PathBuf::from("/c")]);

        assert_eq!(rx.recv().await.unwrap(), vec![PathBuf::from("/a")]);
        let rescan = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("rescan batch arrives")
            .expect("channel open");
        assert!(rescan.is_empty(), "overflow collapses to a full rescan");
    }

    #[test]
    fn ignores_read_access_events() {
        let read = Event::new(EventKind::Access(AccessKind::Close(AccessMode::Read)));
        let write = Event::new(EventKind::Access(AccessKind::Close(AccessMode::Write)));
        let modify = Event::new(EventKind::Modify(notify::event::ModifyKind::Data(
            notify::event::DataChange::Any,
        )));

        assert!(!is_relevant_event(&read));
        assert!(is_relevant_event(&write));
        assert!(is_relevant_event(&modify));
    }
}
