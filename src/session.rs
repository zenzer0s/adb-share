use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};

/// Runtime session info written by `adb-share connect` so `adb-share flash` and `adb-share fb`
/// auto-discover the active local listeners without requiring `-s tcp:...` flags.
#[derive(Debug, Clone)]
pub struct ActiveSession {
    pub adb_addr: SocketAddr,
    pub fastboot_addr: SocketAddr,
    pub prefetch_addr: SocketAddr,
    pub pid: u32,
}

pub fn cache_base_dir() -> PathBuf {
    if let Ok(custom) = std::env::var("ADB_SHARE_CACHE_DIR") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    if let Ok(xdg) = std::env::var("XDG_CACHE_HOME") {
        let trimmed = xdg.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed).join("adb-share");
        }
    }
    #[cfg(windows)]
    if let Ok(local) = std::env::var("LOCALAPPDATA") {
        let trimmed = local.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed).join("adb-share");
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let trimmed = home.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed).join(".cache").join("adb-share");
        }
    }
    std::env::temp_dir().join("adb-share")
}

pub fn session_file_path() -> PathBuf {
    cache_base_dir().join("session")
}

impl ActiveSession {
    pub fn write(&self) -> Result<()> {
        let path = session_file_path();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("failed to create session directory {}", parent.display())
            })?;
        }
        let body = format!(
            "adb={}\nfastboot={}\nprefetch={}\npid={}\n",
            self.adb_addr, self.fastboot_addr, self.prefetch_addr, self.pid
        );
        std::fs::write(&path, body)
            .with_context(|| format!("failed to write session file {}", path.display()))?;
        Ok(())
    }

    pub fn load() -> Result<Self> {
        let path = session_file_path();
        let text = std::fs::read_to_string(&path).with_context(|| {
            format!(
                "no active adb-share session found (expected {}). Run `adb-share connect <CODE>` first.",
                path.display()
            )
        })?;

        let mut adb_addr = None;
        let mut fastboot_addr = None;
        let mut prefetch_addr = None;
        let mut pid = 0u32;

        for line in text.lines() {
            let Some((k, v)) = line.split_once('=') else {
                continue;
            };
            match k.trim() {
                "adb" => adb_addr = v.trim().parse().ok(),
                "fastboot" => fastboot_addr = v.trim().parse().ok(),
                "prefetch" => prefetch_addr = v.trim().parse().ok(),
                "pid" => pid = v.trim().parse().unwrap_or(0),
                _ => {}
            }
        }

        match (adb_addr, fastboot_addr, prefetch_addr) {
            (Some(adb_addr), Some(fastboot_addr), Some(prefetch_addr)) => Ok(Self {
                adb_addr,
                fastboot_addr,
                prefetch_addr,
                pid,
            }),
            _ => bail!(
                "corrupted adb-share session file at {}; reconnect with `adb-share connect <CODE>`",
                path.display()
            ),
        }
    }

    pub fn clear_if_owner(pid: u32) {
        if let Ok(current) = Self::load() {
            if current.pid == pid {
                let _ = std::fs::remove_file(session_file_path());
            }
        }
    }
}
