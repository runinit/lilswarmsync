#![cfg(unix)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

const BINARY: &str = env!("CARGO_BIN_EXE_lilswarmsync");

fn wait_until(description: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {description}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

struct RunningDaemon(PathBuf);

impl Drop for RunningDaemon {
    fn drop(&mut self) {
        let _ = Command::new(BINARY).arg("stop").arg(&self.0).output();
    }
}

fn start(folder: &Path) {
    assert!(
        Command::new(BINARY)
            .arg("start")
            .arg(folder)
            .arg("--poll")
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn fresh_start_duplicate_start_and_stop_preserve_pid_ownership() {
    let tmp = tempfile::tempdir().unwrap();
    let folder = tmp.path().join("fresh-folder");
    let state = folder.join(".lil");
    let pid_path = state.join("daemon.pid");
    let _cleanup = RunningDaemon(folder.clone());
    start(&folder);
    wait_until("daemon startup", || {
        pid_path.exists() && state.join("port").exists()
    });
    let pid = fs::read_to_string(&pid_path).unwrap();
    assert!(pid.parse::<u32>().unwrap() > 0);

    start(&folder);
    wait_until("duplicate start rejection", || {
        fs::read_to_string(state.join("sync.log"))
            .is_ok_and(|log| log.contains("another lilswarmsync instance is already running"))
    });
    assert_eq!(fs::read_to_string(&pid_path).unwrap(), pid);
    let status = Command::new(BINARY)
        .arg("status")
        .arg(&folder)
        .output()
        .unwrap();
    assert!(status.status.success());
    assert!(
        String::from_utf8(status.stdout)
            .unwrap()
            .contains(&format!("pid {pid}"))
    );

    let stopped = Command::new(BINARY)
        .arg("stop")
        .arg(&folder)
        .output()
        .unwrap();
    assert!(
        stopped.status.success(),
        "{}",
        String::from_utf8_lossy(&stopped.stderr)
    );
    let lock = fs::OpenOptions::new()
        .write(true)
        .open(state.join("daemon.lock"))
        .unwrap();
    wait_until("daemon shutdown", || lock.try_lock().is_ok());
    assert!(!pid_path.exists());
}
