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

fn command(name: &str, folder: &Path) -> bool {
    Command::new(BINARY)
        .arg(name)
        .arg(folder)
        .output()
        .unwrap()
        .status
        .success()
}

fn start_and_read_pid(folder: &Path) -> String {
    start(folder);
    let record = folder.join(".lil/daemon.pid");
    wait_until("background control socket", || {
        record.exists() && command("ping", folder)
    });
    fs::read_to_string(record).unwrap()
}

#[test]
fn stop_is_bound_to_the_folder_and_running_instance() {
    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("a");
    let b = tmp.path().join("b");
    let alias = tmp.path().join("wrong");
    let _cleanup_a = RunningDaemon(a.clone());
    let _cleanup_b = RunningDaemon(b.clone());
    let old = start_and_read_pid(&a);
    let other = start_and_read_pid(&b);
    let pid_file = a.join(".lil/daemon.pid");

    // The stale PID names a live instance of the very same executable.
    fs::write(&pid_file, &other).unwrap();
    let accepted = command("stop", &a);
    let record = fs::read_to_string(&pid_file);
    fs::write(&pid_file, &old).unwrap();
    assert!(!accepted);
    assert_eq!(record.unwrap(), other);
    assert!(command("ping", &a) && command("ping", &b));

    // Even redirecting the entire state directory, including the right
    // PID and the live socket, must not stop a different volume.
    fs::create_dir(&alias).unwrap();
    std::os::unix::fs::symlink(b.join(".lil"), alias.join(".lil")).unwrap();
    assert!(!command("stop", &alias));
    assert!(command("ping", &b));

    assert!(command("stop", &a));
    wait_until("original lock release", || {
        !pid_file.exists()
            && fs::OpenOptions::new()
                .write(true)
                .open(a.join(".lil/daemon.lock"))
                .unwrap()
                .try_lock()
                .is_ok()
    });
    let replacement = start_and_read_pid(&a);
    fs::write(&pid_file, &old).unwrap();
    let accepted = command("stop", &a);
    fs::write(&pid_file, &replacement).unwrap();
    assert_ne!(old, replacement);
    assert!(!accepted);
    assert!(command("ping", &a) && command("ping", &b));
    assert!(command("stop", &a));
    assert!(command("stop", &b));
    wait_until("both PID records removed by their owners", || {
        !pid_file.exists() && !b.join(".lil/daemon.pid").exists()
    });
}
