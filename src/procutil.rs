//! Best-effort detection of what feeds stdin, for the initial group name
//! (`procutil.get_stdin_source`). None on any failure.

use std::os::unix::fs::{FileTypeExt, MetadataExt};

pub fn stdin_source() -> Option<String> {
    let st = std::fs::metadata("/dev/fd/0").ok()?;
    if st.file_type().is_file() {
        return resolve_file();
    }
    if st.file_type().is_fifo() {
        if cfg!(target_os = "linux") {
            return linux_pipe_peer(st.ino());
        }
        return pgrp_pipe_peer();
    }
    None
}

fn usable(p: &str) -> bool {
    p.starts_with('/') && !p.starts_with("/dev/") && !p.contains("(deleted)")
}

fn resolve_file() -> Option<String> {
    let t = std::fs::read_link("/proc/self/fd/0").ok()?;
    let t = t.to_string_lossy().into_owned();
    usable(&t).then_some(t)
}

fn linux_pipe_peer(ino: u64) -> Option<String> {
    let me = std::process::id();
    for e in std::fs::read_dir("/proc").ok()?.flatten() {
        let Some(pid) = e.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else { continue };
        if pid == me {
            continue;
        }
        let Ok(fds) = std::fs::read_dir(format!("/proc/{pid}/fd")) else { continue };
        for fd in fds.flatten() {
            if std::fs::metadata(fd.path()).is_ok_and(|m| m.ino() == ino) {
                return cmdline(pid);
            }
        }
    }
    None
}

fn cmdline(pid: u32) -> Option<String> {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    if raw.is_empty() {
        return None;
    }
    let s = String::from_utf8_lossy(&raw).replace('\0', " ");
    Some(s.trim().to_string())
}

/// macOS and others: a process in our process group that isn't us.
fn pgrp_pipe_peer() -> Option<String> {
    let me = std::process::id().to_string();
    let pgrp = std::process::Command::new("ps")
        .args(["-o", "pgid=", "-p", &me])
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    let pgrp = String::from_utf8_lossy(&pgrp.stdout).trim().to_string();
    let out = std::process::Command::new("ps")
        .args(["-eo", "pgid,pid,command="])
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        let mut parts = line.trim().splitn(3, char::is_whitespace);
        let (Some(g), Some(p), Some(c)) = (parts.next(), parts.next(), parts.next()) else { continue };
        if g == pgrp && p != me && p.chars().all(|c| c.is_ascii_digit()) {
            return Some(c.trim().to_string());
        }
    }
    None
}
