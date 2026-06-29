use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Output, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Setup,
    Teardown,
}

impl Mode {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "setup" => Some(Self::Setup),
            "teardown" => Some(Self::Teardown),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct RunConfig {
    pub mode: Mode,
    pub event_name: String,
    pub event_json: String,
    pub state_dir: PathBuf,
}

#[derive(Debug, Clone)]
pub struct OpenSetupLogConfig {
    pub state_dir: PathBuf,
    pub cwd: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunStatus {
    Dispatched,
    SkippedInvalidEvent,
    SkippedNoop,
    SkippedMissingPrimary,
    SkippedMissingWrapper,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunReport {
    pub status: RunStatus,
    pub success: bool,
}

#[derive(Debug)]
pub struct PluginError(String);

impl std::fmt::Display for PluginError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PluginError {}

impl From<io::Error> for PluginError {
    fn from(value: io::Error) -> Self {
        Self(value.to_string())
    }
}

impl From<serde_json::Error> for PluginError {
    fn from(value: serde_json::Error) -> Self {
        Self(value.to_string())
    }
}

pub fn run_with_config(config: RunConfig) -> Result<RunReport, PluginError> {
    let envelope: EventEnvelope = match serde_json::from_str(&config.event_json) {
        Ok(envelope) => envelope,
        Err(err) => {
            eprintln!("herdr-worktree-lifecycle: invalid HERDR_PLUGIN_EVENT_JSON: {err}");
            return Ok(RunReport {
                status: RunStatus::SkippedInvalidEvent,
                success: true,
            });
        }
    };
    let (payload_kind, payload) = match envelope.into_payload() {
        Ok(payload) => payload,
        Err(err) => {
            eprintln!("herdr-worktree-lifecycle: invalid HERDR_PLUGIN_EVENT_JSON: {err}");
            return Ok(RunReport {
                status: RunStatus::SkippedInvalidEvent,
                success: true,
            });
        }
    };
    if !config.event_name.is_empty() && config.event_name != payload_kind.dot_name() {
        eprintln!(
            "herdr-worktree-lifecycle: HERDR_PLUGIN_EVENT={} does not match payload event {}; continuing",
            config.event_name,
            payload_kind.dot_name()
        );
    }

    if payload_kind == EventKind::Opened && payload.already_open {
        eprintln!(
            "herdr-worktree-lifecycle: worktree {} is already open; no-op",
            payload.worktree_path
        );
        return Ok(RunReport {
            status: RunStatus::SkippedNoop,
            success: true,
        });
    }

    let worktree_identity = match PathIdentity::from_path(&payload.worktree_path) {
        Ok(identity) => identity,
        Err(err) => {
            eprintln!("herdr-worktree-lifecycle: invalid HERDR_PLUGIN_EVENT_JSON: {err}");
            return Ok(RunReport {
                status: RunStatus::SkippedInvalidEvent,
                success: true,
            });
        }
    };

    if let Err(err) = fs::create_dir_all(&config.state_dir) {
        eprintln!(
            "herdr-worktree-lifecycle: failed to create HERDR_PLUGIN_STATE_DIR {}: {err}; continuing without reliable state",
            config.state_dir.display()
        );
    }

    let path_lock = match acquire_path_lock(&config.state_dir, &worktree_identity.hash) {
        Ok(lock) => Some(lock),
        Err(err) => {
            eprintln!(
                "herdr-worktree-lifecycle: failed to acquire state lock for {}: {err}; continuing without lock",
                payload.worktree_path
            );
            None
        }
    };

    let sidecar_primary = if payload.primary.is_none() {
        read_primary_sidecar(
            &config.state_dir,
            &worktree_identity.hash,
            &worktree_identity.normalized,
        )
    } else {
        None
    };
    let Some(primary) = payload.primary.clone().or(sidecar_primary) else {
        eprintln!(
            "herdr-worktree-lifecycle: no primary repo_root for {}; skipping {}",
            payload.worktree_path,
            config.mode.as_str()
        );
        if config.mode == Mode::Setup {
            write_setup_status(
                &config.state_dir,
                &worktree_identity.hash,
                "failed",
                &config.event_name,
                &payload.worktree_path,
                "",
                "missing primary repo_root",
            );
        }
        return Ok(RunReport {
            status: RunStatus::SkippedMissingPrimary,
            success: true,
        });
    };
    let primary_normalized = match normalize_absolute_path_lexically(&primary) {
        Ok(path) => path,
        Err(err) => {
            eprintln!("herdr-worktree-lifecycle: invalid primary repo_root {primary}: {err}");
            if config.mode == Mode::Setup {
                write_setup_status(
                    &config.state_dir,
                    &worktree_identity.hash,
                    "failed",
                    &config.event_name,
                    &payload.worktree_path,
                    &primary,
                    "invalid primary repo_root",
                );
            }
            return Ok(RunReport {
                status: RunStatus::SkippedInvalidEvent,
                success: true,
            });
        }
    };

    if worktree_identity.normalized == primary_normalized {
        eprintln!(
            "herdr-worktree-lifecycle: worktree is primary {}; no-op",
            payload.worktree_path
        );
        if config.mode == Mode::Setup {
            write_setup_status(
                &config.state_dir,
                &worktree_identity.hash,
                "ok",
                &config.event_name,
                &payload.worktree_path,
                &primary,
                "worktree is primary",
            );
        }
        return Ok(RunReport {
            status: RunStatus::SkippedNoop,
            success: true,
        });
    }

    if config.mode == Mode::Setup {
        if let Err(err) = write_primary_sidecar(
            &config.state_dir,
            &worktree_identity.hash,
            &worktree_identity.normalized,
            &primary,
        ) {
            eprintln!(
                "herdr-worktree-lifecycle: failed to write primary sidecar for {}: {err}; continuing",
                payload.worktree_path
            );
        }
        write_setup_status(
            &config.state_dir,
            &worktree_identity.hash,
            "in-progress",
            &config.event_name,
            &payload.worktree_path,
            &primary,
            "dispatching setup",
        );
    }

    let script_name = match config.mode {
        Mode::Setup => "worktree-setup",
        Mode::Teardown => "worktree-teardown",
    };
    let wrapper = Path::new(&primary).join("scripts").join(script_name);
    if !wrapper.is_file() {
        eprintln!(
            "herdr-worktree-lifecycle: {} missing; repo is not onboarded, skipping",
            wrapper.display()
        );
        if config.mode == Mode::Setup {
            write_setup_status(
                &config.state_dir,
                &worktree_identity.hash,
                "ok",
                &config.event_name,
                &payload.worktree_path,
                &primary,
                "missing wrapper script; skipped",
            );
        }
        return Ok(RunReport {
            status: RunStatus::SkippedMissingWrapper,
            success: true,
        });
    }

    eprintln!(
        "herdr-worktree-lifecycle: running {} {} {} {}",
        wrapper.display(),
        payload.branch,
        payload.worktree_path,
        primary
    );
    let lock_state = if path_lock.is_some() {
        "held"
    } else {
        "unavailable"
    };
    let setup_attempt = if config.mode == Mode::Setup {
        Some(SetupAttempt::new(
            &config.state_dir,
            &worktree_identity.hash,
            &payload,
            &primary,
            &wrapper,
            lock_state,
        ))
    } else {
        None
    };
    let ui_pane = if config.mode == Mode::Setup && path_lock.is_some() {
        resolve_herdr_pane(&payload)
    } else {
        None
    };
    if let Some(pane_id) = ui_pane.as_deref() {
        report_setup_status(pane_id, "setup...");
    }

    let status = match run_wrapper(&wrapper, &payload, &primary, setup_attempt.as_ref()) {
        Ok(status) => status,
        Err(err) => {
            eprintln!(
                "herdr-worktree-lifecycle: failed to run {}: {err}",
                wrapper.display()
            );
            if let Some(attempt) = setup_attempt.as_ref() {
                let finished_unix_ms = unix_millis_now();
                let duration_ms = finished_unix_ms.saturating_sub(attempt.started_unix_ms);
                write_setup_status_extra(
                    &config.state_dir,
                    SetupStatusFields {
                        path_hash: &worktree_identity.hash,
                        state: "failed",
                        event: &config.event_name,
                        worktree: &payload.worktree_path,
                        primary: &primary,
                        detail: "failed to spawn setup wrapper",
                        extra: &[
                            ("log", attempt.log_path.display().to_string()),
                            ("started_unix_ms", attempt.started_unix_ms.to_string()),
                            ("finished_unix_ms", finished_unix_ms.to_string()),
                            ("duration_ms", duration_ms.to_string()),
                            ("exit_code", "spawn_failed".to_string()),
                        ],
                    },
                );
                write_attempt_metadata(
                    attempt,
                    "failed",
                    finished_unix_ms,
                    duration_ms,
                    "spawn_failed",
                );
                retain_setup_logs(
                    &config.state_dir,
                    &worktree_identity.hash,
                    Some(&attempt.log_path),
                );
                if let Some(pane_id) = ui_pane.as_deref() {
                    report_setup_status(pane_id, "setup failed");
                    show_setup_completion_toast(&payload, false, duration_ms);
                }
            } else if config.mode == Mode::Setup {
                write_setup_status(
                    &config.state_dir,
                    &worktree_identity.hash,
                    "failed",
                    &config.event_name,
                    &payload.worktree_path,
                    &primary,
                    "failed to spawn setup wrapper",
                );
            }
            return Ok(RunReport {
                status: RunStatus::Dispatched,
                success: true,
            });
        }
    };
    let success = status.success();
    if config.mode == Mode::Setup {
        if let Some(attempt) = setup_attempt.as_ref() {
            let finished_unix_ms = unix_millis_now();
            let duration_ms = finished_unix_ms.saturating_sub(attempt.started_unix_ms);
            let exit_code = exit_code_label(&status);
            write_setup_status_extra(
                &config.state_dir,
                SetupStatusFields {
                    path_hash: &worktree_identity.hash,
                    state: if success { "ok" } else { "failed" },
                    event: &config.event_name,
                    worktree: &payload.worktree_path,
                    primary: &primary,
                    detail: if success {
                        "setup completed"
                    } else {
                        "setup wrapper failed"
                    },
                    extra: &[
                        ("log", attempt.log_path.display().to_string()),
                        ("started_unix_ms", attempt.started_unix_ms.to_string()),
                        ("finished_unix_ms", finished_unix_ms.to_string()),
                        ("duration_ms", duration_ms.to_string()),
                        ("exit_code", exit_code.clone()),
                    ],
                },
            );
            write_attempt_metadata(
                attempt,
                if success { "ok" } else { "failed" },
                finished_unix_ms,
                duration_ms,
                &exit_code,
            );
            retain_setup_logs(
                &config.state_dir,
                &worktree_identity.hash,
                Some(&attempt.log_path),
            );
            if let Some(pane_id) = ui_pane.as_deref() {
                if success {
                    clear_setup_status(pane_id);
                } else {
                    report_setup_status(pane_id, "setup failed");
                }
                show_setup_completion_toast(&payload, success, duration_ms);
            }
        }
    }
    if !success {
        eprintln!(
            "herdr-worktree-lifecycle: {} exited with status {}",
            wrapper.display(),
            status
        );
    }
    Ok(RunReport {
        status: RunStatus::Dispatched,
        success: true,
    })
}

#[derive(Debug)]
struct SetupAttempt {
    log_path: PathBuf,
    metadata_path: PathBuf,
    started_unix_ms: u128,
    worktree: String,
    primary: String,
    branch: String,
    wrapper: PathBuf,
    lock: String,
}

impl SetupAttempt {
    fn new(
        state_dir: &Path,
        path_hash: &str,
        payload: &WorktreePayload,
        primary: &str,
        wrapper: &Path,
        lock: &str,
    ) -> Self {
        let started_unix_ms = unix_millis_now();
        let stem = format!("setup-{started_unix_ms}-{}", std::process::id());
        let dir = state_dir.join("setup-logs").join(path_hash);
        Self {
            log_path: dir.join(format!("{stem}.log")),
            metadata_path: dir.join(format!("{stem}.meta")),
            started_unix_ms,
            worktree: payload.worktree_path.clone(),
            primary: primary.to_string(),
            branch: payload.branch.clone(),
            wrapper: wrapper.to_path_buf(),
            lock: lock.to_string(),
        }
    }
}

fn run_wrapper(
    wrapper: &Path,
    payload: &WorktreePayload,
    primary: &str,
    setup_attempt: Option<&SetupAttempt>,
) -> io::Result<ExitStatus> {
    match setup_attempt {
        Some(attempt) => run_setup_wrapper_logged(wrapper, payload, primary, attempt),
        None => Command::new(wrapper)
            .arg(&payload.branch)
            .arg(&payload.worktree_path)
            .arg(primary)
            .status(),
    }
}

fn run_setup_wrapper_logged(
    wrapper: &Path,
    payload: &WorktreePayload,
    primary: &str,
    attempt: &SetupAttempt,
) -> io::Result<ExitStatus> {
    let mut log = match open_private_log(&attempt.log_path) {
        Ok(mut log) => {
            write_log_header(&mut log, attempt)?;
            Some(log)
        }
        Err(err) => {
            eprintln!(
                "herdr-worktree-lifecycle: failed to open setup log {}: {err}; running without capture",
                attempt.log_path.display()
            );
            None
        }
    };

    if log.is_none() {
        return Command::new(wrapper)
            .arg(&payload.branch)
            .arg(&payload.worktree_path)
            .arg(primary)
            .status();
    }

    let mut child = Command::new(wrapper)
        .arg(&payload.branch)
        .arg(&payload.worktree_path)
        .arg(primary)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let (tx, rx) = mpsc::channel::<Vec<u8>>();
    let mut readers = Vec::new();
    if let Some(stdout) = child.stdout.take() {
        readers.push(spawn_pipe_reader(stdout, tx.clone()));
    }
    if let Some(stderr) = child.stderr.take() {
        readers.push(spawn_pipe_reader(stderr, tx.clone()));
    }
    drop(tx);

    let mut writer_failed = false;
    let mut log = log.take().unwrap();
    for chunk in rx {
        if !writer_failed && log.write_all(&chunk).is_err() {
            writer_failed = true;
            eprintln!(
                "herdr-worktree-lifecycle: failed to write setup log {}; continuing to drain output",
                attempt.log_path.display()
            );
        }
    }
    for reader in readers {
        let _ = reader.join();
    }
    let _ = log.flush();
    child.wait()
}

fn spawn_pipe_reader<R>(mut reader: R, sender: mpsc::Sender<Vec<u8>>) -> thread::JoinHandle<()>
where
    R: Read + Send + 'static,
{
    thread::spawn(move || {
        let mut buffer = [0_u8; 8192];
        loop {
            match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => {
                    if sender.send(buffer[..n].to_vec()).is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
    })
}

fn open_private_log(path: &Path) -> io::Result<File> {
    let Some(parent) = path.parent() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "setup log path has no parent",
        ));
    };
    fs::create_dir_all(parent)?;
    set_private_dir_permissions(parent);

    let mut options = OpenOptions::new();
    options.create(true).truncate(true).write(true);
    #[cfg(unix)]
    options.mode(0o600);
    options.open(path)
}

fn set_private_dir_permissions(path: &Path) {
    #[cfg(unix)]
    {
        if let Ok(metadata) = fs::metadata(path) {
            let mut permissions = metadata.permissions();
            permissions.set_mode(0o700);
            let _ = fs::set_permissions(path, permissions);
        }
    }
}

fn write_log_header(log: &mut File, attempt: &SetupAttempt) -> io::Result<()> {
    writeln!(log, "wrapper={}", attempt.wrapper.display())?;
    writeln!(log, "branch={}", attempt.branch)?;
    writeln!(log, "worktree={}", attempt.worktree)?;
    writeln!(log, "primary={}", attempt.primary)?;
    writeln!(log, "started_unix_ms={}", attempt.started_unix_ms)?;
    writeln!(log)?;
    Ok(())
}

fn write_attempt_metadata(
    attempt: &SetupAttempt,
    state: &str,
    finished_unix_ms: u128,
    duration_ms: u128,
    exit_code: &str,
) {
    let content = format!(
        "state={state}\nworktree={}\nprimary={}\nbranch={}\nstarted_unix_ms={}\nfinished_unix_ms={finished_unix_ms}\nduration_ms={duration_ms}\nexit_code={exit_code}\nlog={}\nlock={}\n",
        attempt.worktree,
        attempt.primary,
        attempt.branch,
        attempt.started_unix_ms,
        attempt.log_path.display(),
        attempt.lock,
    );
    if let Err(err) = atomic_write(&attempt.metadata_path, content.as_bytes()) {
        eprintln!(
            "herdr-worktree-lifecycle: failed to write setup attempt metadata {}: {err}",
            attempt.metadata_path.display()
        );
    }
}

fn retain_setup_logs(state_dir: &Path, path_hash: &str, preserve_log: Option<&Path>) {
    let dir = state_dir.join("setup-logs").join(path_hash);
    let Ok(entries) = fs::read_dir(&dir) else {
        return;
    };
    let mut attempts = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("meta") {
            continue;
        }
        let metadata = read_kv_file(&path);
        let finished = metadata
            .get("finished_unix_ms")
            .and_then(|value| value.parse::<u128>().ok())
            .unwrap_or(0);
        let log = metadata.get("log").map(PathBuf::from);
        attempts.push((finished, path, log));
    }
    attempts.sort_by_key(|attempt| std::cmp::Reverse(attempt.0));
    for (_, metadata_path, log_path) in attempts.into_iter().skip(20) {
        if preserve_log
            .zip(log_path.as_deref())
            .is_some_and(|(preserve, log)| preserve == log)
        {
            continue;
        }
        if let Some(log_path) = log_path {
            let _ = fs::remove_file(log_path);
        }
        let _ = fs::remove_file(metadata_path);
    }
}

pub fn select_setup_log(state_dir: &Path, cwd: Option<&Path>) -> Option<PathBuf> {
    if let Some(cwd) = cwd {
        if let Some(log) = select_setup_log_for_cwd(state_dir, cwd) {
            return Some(log);
        }
        if let Some(git_root) = git_worktree_root(cwd) {
            if let Ok(identity) = PathIdentity::from_path(&git_root) {
                let status = read_kv_file(&state_dir.join("setup-status").join(identity.hash));
                if let Some(log) = status.get("log").filter(|log| !log.is_empty()) {
                    return Some(PathBuf::from(log));
                }
            }
        }
    }
    latest_failed_setup_log(state_dir)
}

pub fn open_setup_log_with_config(config: OpenSetupLogConfig) -> Result<bool, PluginError> {
    let cwd = match config.cwd {
        Some(cwd) => Some(cwd),
        None => current_herdr_pane_cwd(),
    };
    let Some(log) = select_setup_log(&config.state_dir, cwd.as_deref()) else {
        eprintln!("herdr-worktree-lifecycle: no setup log found");
        return Ok(false);
    };
    open_setup_log_pane(&log);
    Ok(true)
}

fn current_herdr_pane_cwd() -> Option<PathBuf> {
    if !herdr_enabled() {
        return std::env::current_dir().ok();
    }
    let output = run_herdr_output(&["pane", "current", "--current"], Duration::from_secs(2))?;
    if !output.status.success() {
        return std::env::current_dir().ok();
    }
    let response: PaneCurrentResponse = serde_json::from_slice(&output.stdout).ok()?;
    response
        .result
        .pane
        .foreground_cwd
        .or(response.result.pane.cwd)
        .map(PathBuf::from)
        .or_else(|| std::env::current_dir().ok())
}

fn open_setup_log_pane(log: &Path) {
    let log = log.display().to_string();
    let _ = run_herdr_status(
        &[
            "plugin",
            "pane",
            "open",
            "--plugin",
            "io.qdentity.worktree-lifecycle",
            "--entrypoint",
            "setup-log",
            "--placement",
            "tab",
            "--focus",
            "--env",
            &format!("HERDR_WORKTREE_SETUP_LOG={log}"),
        ],
        Duration::from_secs(2),
    );
}

pub fn run_setup_log_viewer_from_env() -> Result<(), PluginError> {
    let log = std::env::var("HERDR_WORKTREE_SETUP_LOG").map_err(|err| {
        PluginError(format!(
            "missing HERDR_WORKTREE_SETUP_LOG for setup-log pane: {err}"
        ))
    })?;
    run_setup_log_viewer(Path::new(&log))
}

pub fn run_setup_log_viewer(log: &Path) -> Result<(), PluginError> {
    if command_exists("less") {
        let status = Command::new("less").arg("+F").arg(log).status()?;
        if status.success() {
            return Ok(());
        }
    }
    let content = fs::read_to_string(log)?;
    print!("{content}");
    println!();
    println!("Press Enter to close.");
    let mut line = String::new();
    let _ = io::stdin().read_line(&mut line);
    Ok(())
}

fn command_exists(command: &str) -> bool {
    std::env::var_os("PATH").is_some_and(|paths| {
        std::env::split_paths(&paths).any(|path| {
            let candidate = path.join(command);
            candidate.is_file()
        })
    })
}

fn select_setup_log_for_cwd(state_dir: &Path, cwd: &Path) -> Option<PathBuf> {
    let cwd = normalize_absolute_path_lexically(cwd.to_str()?).ok()?;
    let status_dir = state_dir.join("setup-status");
    let mut best: Option<(usize, PathBuf)> = None;
    for entry in fs::read_dir(status_dir).ok()?.flatten() {
        let status = read_kv_file(&entry.path());
        let worktree = status.get("worktree")?;
        let log = status.get("log")?;
        if log.is_empty() {
            continue;
        }
        let worktree = normalize_absolute_path_lexically(worktree).ok()?;
        if path_contains(&worktree, &cwd) {
            let len = worktree.len();
            if best.as_ref().is_none_or(|(best_len, _)| len > *best_len) {
                best = Some((len, PathBuf::from(log)));
            }
        }
    }
    best.map(|(_, log)| log)
}

fn latest_failed_setup_log(state_dir: &Path) -> Option<PathBuf> {
    let logs_dir = state_dir.join("setup-logs");
    let mut best: Option<(u128, PathBuf)> = None;
    for worktree_entry in fs::read_dir(logs_dir).ok()?.flatten() {
        let Ok(attempts) = fs::read_dir(worktree_entry.path()) else {
            continue;
        };
        for attempt in attempts.flatten() {
            if attempt.path().extension().and_then(|ext| ext.to_str()) != Some("meta") {
                continue;
            }
            let metadata = read_kv_file(&attempt.path());
            if metadata.get("state").map(String::as_str) != Some("failed") {
                continue;
            }
            let finished = metadata
                .get("finished_unix_ms")
                .and_then(|value| value.parse::<u128>().ok())
                .unwrap_or(0);
            let Some(log) = metadata.get("log").filter(|log| !log.is_empty()) else {
                continue;
            };
            if best
                .as_ref()
                .is_none_or(|(best_finished, _)| finished > *best_finished)
            {
                best = Some((finished, PathBuf::from(log)));
            }
        }
    }
    best.map(|(_, log)| log)
}

fn read_kv_file(path: &Path) -> std::collections::HashMap<String, String> {
    let mut values = std::collections::HashMap::new();
    let Ok(content) = fs::read_to_string(path) else {
        return values;
    };
    for line in content.lines() {
        if let Some((key, value)) = line.split_once('=') {
            values.insert(key.to_string(), value.to_string());
        }
    }
    values
}

fn path_contains(parent: &str, child: &str) -> bool {
    if parent == child {
        return true;
    }
    child
        .strip_prefix(parent)
        .is_some_and(|suffix| suffix.starts_with('/'))
}

fn git_worktree_root(cwd: &Path) -> Option<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .arg("rev-parse")
        .arg("--show-toplevel")
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let root = String::from_utf8(output.stdout).ok()?;
    let root = root.trim();
    (!root.is_empty()).then(|| root.to_string())
}

fn herdr_enabled() -> bool {
    std::env::var_os("HERDR_WORKTREE_LIFECYCLE_ENABLE_HERDR").is_some()
        || std::env::var_os("HERDR_PLUGIN_ID").is_some()
}

fn herdr_bin() -> String {
    std::env::var("HERDR_BIN_PATH").unwrap_or_else(|_| "herdr".to_string())
}

fn resolve_herdr_pane(payload: &WorktreePayload) -> Option<String> {
    if !herdr_enabled() {
        return None;
    }
    let workspace = payload
        .open_workspace_id
        .as_deref()
        .or(payload.workspace_id.as_deref())?;
    let output = run_herdr_output(
        &["pane", "list", "--workspace", workspace],
        Duration::from_secs(2),
    )?;
    if !output.status.success() {
        return None;
    }
    let panes: PaneListResponse = serde_json::from_slice(&output.stdout).ok()?;
    let target_tab = payload.active_tab_id.as_deref();
    panes
        .result
        .panes
        .iter()
        .find(|pane| target_tab.is_none_or(|tab| pane.tab_id.as_deref() == Some(tab)))
        .or_else(|| panes.result.panes.first())
        .map(|pane| pane.pane_id.clone())
}

fn report_setup_status(pane_id: &str, status: &str) {
    let _ = run_herdr_status(
        &[
            "pane",
            "report-metadata",
            pane_id,
            "--source",
            "worktree-lifecycle",
            "--custom-status",
            status,
        ],
        Duration::from_secs(2),
    );
}

fn clear_setup_status(pane_id: &str) {
    let _ = run_herdr_status(
        &[
            "pane",
            "report-metadata",
            pane_id,
            "--source",
            "worktree-lifecycle",
            "--clear-custom-status",
        ],
        Duration::from_secs(2),
    );
}

fn show_setup_completion_toast(payload: &WorktreePayload, success: bool, duration_ms: u128) {
    let title = if success {
        "Worktree setup complete"
    } else {
        "Worktree setup failed"
    };
    let label = if payload.branch.is_empty() {
        payload.worktree_path.as_str()
    } else {
        payload.branch.as_str()
    };
    let body = format!("{label} in {}", format_duration(duration_ms));
    let _ = run_herdr_status(
        &[
            "notification",
            "show",
            title,
            "--body",
            &body,
            "--position",
            "top-right",
            "--sound",
            if success { "done" } else { "request" },
        ],
        Duration::from_secs(2),
    );
}

fn run_herdr_output(args: &[&str], timeout: Duration) -> Option<Output> {
    let child = Command::new(herdr_bin())
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    wait_with_timeout(child, timeout)
}

fn run_herdr_status(args: &[&str], timeout: Duration) -> Option<ExitStatus> {
    let child = Command::new(herdr_bin())
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    wait_status_with_timeout(child, timeout)
}

fn wait_status_with_timeout(
    mut child: std::process::Child,
    timeout: Duration,
) -> Option<ExitStatus> {
    let deadline = SystemTime::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) => {
                if SystemTime::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                thread::sleep(Duration::from_millis(25));
            }
            Err(_) => return None,
        }
    }
}

fn wait_with_timeout(mut child: std::process::Child, timeout: Duration) -> Option<Output> {
    let deadline = SystemTime::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return child.wait_with_output().ok(),
            Ok(None) => {
                if SystemTime::now() >= deadline {
                    let _ = child.kill();
                    return child.wait_with_output().ok();
                }
                thread::sleep(Duration::from_millis(25));
            }
            Err(_) => return None,
        }
    }
}

fn format_duration(duration_ms: u128) -> String {
    if duration_ms < 1000 {
        format!("{duration_ms}ms")
    } else {
        format!("{:.1}s", duration_ms as f64 / 1000.0)
    }
}

#[derive(Debug, Deserialize)]
struct PaneListResponse {
    result: PaneListResult,
}

#[derive(Debug, Deserialize)]
struct PaneListResult {
    panes: Vec<PaneInfo>,
}

#[derive(Debug, Deserialize)]
struct PaneInfo {
    pane_id: String,
    #[serde(default)]
    tab_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PaneCurrentResponse {
    result: PaneCurrentResult,
}

#[derive(Debug, Deserialize)]
struct PaneCurrentResult {
    pane: PaneCurrentInfo,
}

#[derive(Debug, Deserialize)]
struct PaneCurrentInfo {
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    foreground_cwd: Option<String>,
}

fn exit_code_label(status: &ExitStatus) -> String {
    status
        .code()
        .map(|code| code.to_string())
        .unwrap_or_else(|| "signal".to_string())
}

fn unix_millis_now() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0)
}

impl Mode {
    fn as_str(self) -> &'static str {
        match self {
            Mode::Setup => "setup",
            Mode::Teardown => "teardown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum EventKind {
    #[serde(rename = "worktree_created")]
    Created,
    #[serde(rename = "worktree_opened")]
    Opened,
    #[serde(rename = "worktree_removed")]
    Removed,
}

impl EventKind {
    fn dot_name(self) -> &'static str {
        match self {
            Self::Created => "worktree.created",
            Self::Opened => "worktree.opened",
            Self::Removed => "worktree.removed",
        }
    }
}

#[derive(Debug, Deserialize)]
struct EventEnvelope {
    event: EventKind,
    data: EventData,
}

impl EventEnvelope {
    fn into_payload(self) -> Result<(EventKind, WorktreePayload), PluginError> {
        let (data_kind, payload) = self.data.into_payload();
        if self.event != data_kind {
            return Err(PluginError(format!(
                "event payload mismatch: top-level {:?}, data {:?}",
                self.event, data_kind
            )));
        }
        Ok((data_kind, payload))
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum EventData {
    #[serde(rename = "worktree_created")]
    Created {
        #[serde(default)]
        workspace: WorkspaceInfo,
        worktree: WorktreeInfo,
    },
    #[serde(rename = "worktree_opened")]
    Opened {
        #[serde(default)]
        workspace: WorkspaceInfo,
        worktree: WorktreeInfo,
        #[serde(default)]
        already_open: bool,
    },
    #[serde(rename = "worktree_removed")]
    Removed {
        #[serde(default)]
        workspace_id: String,
        #[serde(default)]
        workspace: Option<WorkspaceInfo>,
        worktree: WorktreeInfo,
        #[serde(default)]
        forced: bool,
    },
}

impl EventData {
    fn into_payload(self) -> (EventKind, WorktreePayload) {
        match self {
            Self::Created {
                workspace,
                worktree,
            } => (
                EventKind::Created,
                WorktreePayload::from_parts(workspace, worktree, false),
            ),
            Self::Opened {
                workspace,
                worktree,
                already_open,
            } => (
                EventKind::Opened,
                WorktreePayload::from_parts(workspace, worktree, already_open),
            ),
            Self::Removed {
                workspace_id: _workspace_id,
                workspace,
                worktree,
                forced: _forced,
            } => (
                EventKind::Removed,
                WorktreePayload::from_parts(workspace.unwrap_or_default(), worktree, false),
            ),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct WorkspaceInfo {
    #[serde(default)]
    workspace_id: String,
    #[serde(default)]
    active_tab_id: String,
    #[serde(default)]
    worktree: Option<WorkspaceWorktreeInfo>,
}

#[derive(Debug, Deserialize)]
struct WorkspaceWorktreeInfo {
    repo_root: String,
}

#[derive(Debug, Deserialize)]
struct WorktreeInfo {
    path: String,
    #[serde(default)]
    branch: Option<String>,
    #[serde(default)]
    open_workspace_id: Option<String>,
}

#[derive(Debug)]
struct WorktreePayload {
    worktree_path: String,
    branch: String,
    primary: Option<String>,
    already_open: bool,
    workspace_id: Option<String>,
    active_tab_id: Option<String>,
    open_workspace_id: Option<String>,
}

impl WorktreePayload {
    fn from_parts(workspace: WorkspaceInfo, worktree: WorktreeInfo, already_open: bool) -> Self {
        let workspace_id = (!workspace.workspace_id.is_empty()).then_some(workspace.workspace_id);
        let active_tab_id =
            (!workspace.active_tab_id.is_empty()).then_some(workspace.active_tab_id);
        Self {
            worktree_path: worktree.path,
            branch: worktree.branch.unwrap_or_default(),
            primary: workspace.worktree.map(|worktree| worktree.repo_root),
            already_open,
            workspace_id,
            active_tab_id,
            open_workspace_id: worktree.open_workspace_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PathIdentity {
    normalized: String,
    hash: String,
}

impl PathIdentity {
    fn from_path(path: &str) -> Result<Self, PluginError> {
        let normalized = normalize_absolute_path_lexically(path)?;
        let hash = stable_path_hash(&normalized);
        Ok(Self { normalized, hash })
    }
}

fn normalize_absolute_path_lexically(path: &str) -> Result<String, PluginError> {
    if !path.starts_with('/') {
        return Err(PluginError(format!(
            "path must be absolute; refusing to resolve relative path from plugin cwd: {path}"
        )));
    }

    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            value => parts.push(value),
        }
    }

    if parts.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

fn stable_path_hash(normalized_path: &str) -> String {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in normalized_path.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

struct PathLock {
    file: File,
}

impl Drop for PathLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

fn acquire_path_lock(state_dir: &Path, path_hash: &str) -> Result<PathLock, PluginError> {
    let dir = state_dir.join("locks");
    fs::create_dir_all(&dir)?;
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(dir.join(format!("{path_hash}.lock")))?;
    file.lock_exclusive()?;
    Ok(PathLock { file })
}

#[derive(Debug, Serialize, Deserialize)]
struct PrimarySidecar {
    worktree: String,
    primary: String,
}

fn write_primary_sidecar(
    state_dir: &Path,
    path_hash: &str,
    normalized_worktree: &str,
    primary: &str,
) -> Result<(), PluginError> {
    let path = primary_sidecar_path(state_dir, path_hash);
    let contents = serde_json::to_vec_pretty(&PrimarySidecar {
        worktree: normalized_worktree.to_string(),
        primary: primary.to_string(),
    })?;
    atomic_write(&path, &contents)?;
    Ok(())
}

fn read_primary_sidecar(
    state_dir: &Path,
    path_hash: &str,
    normalized_worktree: &str,
) -> Option<String> {
    let path = primary_sidecar_path(state_dir, path_hash);
    let content = match fs::read_to_string(&path) {
        Ok(content) => content,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return None,
        Err(err) => {
            eprintln!(
                "herdr-worktree-lifecycle: failed to read primary sidecar {}: {err}; continuing without sidecar",
                path.display()
            );
            return None;
        }
    };
    let sidecar: PrimarySidecar = match serde_json::from_str(&content) {
        Ok(sidecar) => sidecar,
        Err(err) => {
            eprintln!(
                "herdr-worktree-lifecycle: invalid sidecar {}; skipping: {err}",
                path.display()
            );
            return None;
        }
    };
    if sidecar.worktree != normalized_worktree {
        eprintln!(
            "herdr-worktree-lifecycle: sidecar {} belongs to {}; expected {}; skipping",
            path.display(),
            sidecar.worktree,
            normalized_worktree
        );
        return None;
    }
    Some(sidecar.primary)
}

fn primary_sidecar_path(state_dir: &Path, path_hash: &str) -> PathBuf {
    state_dir.join("primary").join(format!("{path_hash}.json"))
}

fn write_setup_status(
    state_dir: &Path,
    path_hash: &str,
    state: &str,
    event: &str,
    worktree: &str,
    primary: &str,
    detail: &str,
) {
    write_setup_status_extra(
        state_dir,
        SetupStatusFields {
            path_hash,
            state,
            event,
            worktree,
            primary,
            detail,
            extra: &[],
        },
    );
}

struct SetupStatusFields<'a> {
    path_hash: &'a str,
    state: &'a str,
    event: &'a str,
    worktree: &'a str,
    primary: &'a str,
    detail: &'a str,
    extra: &'a [(&'a str, String)],
}

fn write_setup_status_extra(state_dir: &Path, fields: SetupStatusFields<'_>) {
    let path = state_dir.join("setup-status").join(fields.path_hash);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().to_string())
        .unwrap_or_else(|_| "0".to_string());
    let state = fields.state;
    let event = fields.event;
    let worktree = fields.worktree;
    let primary = fields.primary;
    let detail = fields.detail;
    let mut content = format!(
        "state={state}\nevent={event}\nworktree={worktree}\nprimary={primary}\nupdated_unix_ms={now}\ndetail={detail}\n"
    );
    for (key, value) in fields.extra {
        content.push_str(key);
        content.push('=');
        content.push_str(value);
        content.push('\n');
    }
    if let Err(err) = atomic_write(&path, content.as_bytes()) {
        eprintln!(
            "herdr-worktree-lifecycle: failed to write setup status {}: {err}",
            path.display()
        );
    }
}

fn atomic_write(path: &Path, contents: &[u8]) -> io::Result<()> {
    let Some(parent) = path.parent() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "atomic write path has no parent",
        ));
    };
    fs::create_dir_all(parent)?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("state");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let temp_path = parent.join(format!(".{file_name}.tmp.{}.{}", std::process::id(), nanos));
    fs::write(&temp_path, contents)?;
    match fs::rename(&temp_path, path) {
        Ok(()) => Ok(()),
        Err(err) => {
            let _ = fs::remove_file(&temp_path);
            Err(err)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;

    static NEXT_TEMP: AtomicUsize = AtomicUsize::new(0);
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn temp_dir(name: &str) -> PathBuf {
        let id = NEXT_TEMP.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "herdr-worktree-lifecycle-test-{}-{name}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn fixture(name: &str, worktree: &Path, primary: &Path) -> String {
        let raw = match name {
            "created" => include_str!("../tests/fixtures/worktree-created.json"),
            "opened-no-branch" => include_str!("../tests/fixtures/worktree-opened-no-branch.json"),
            "removed-no-workspace" => {
                include_str!("../tests/fixtures/worktree-removed-no-workspace.json")
            }
            _ => panic!("unknown fixture {name}"),
        };
        raw.replace("$WORKTREE", &json_path(worktree))
            .replace("$PRIMARY", &json_path(primary))
    }

    fn fixture_value(name: &str, worktree: &Path, primary: &Path) -> serde_json::Value {
        serde_json::from_str(&fixture(name, worktree, primary)).unwrap()
    }

    fn json_path(path: &Path) -> String {
        path.display().to_string().replace('\\', "\\\\")
    }

    fn write_wrapper(primary: &Path, phase: &str) -> io::Result<()> {
        write_wrapper_body(
            primary,
            phase,
            "#!/bin/sh\n{\nprintf '%s\\n' \"$1\"\nprintf '%s\\n' \"$2\"\nprintf '%s\\n' \"$3\"\n} > \"$(dirname \"$0\")/../args.txt\"\n",
        )
    }

    fn write_wrapper_body(primary: &Path, phase: &str, body: &str) -> io::Result<()> {
        let scripts = primary.join("scripts");
        fs::create_dir_all(&scripts)?;
        let wrapper = scripts.join(format!("worktree-{phase}"));
        fs::write(&wrapper, body)?;
        let mut permissions = fs::metadata(&wrapper)?.permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(wrapper, permissions)
    }

    fn run(mode: Mode, event_name: &str, event_json: String, state_dir: PathBuf) -> RunReport {
        run_with_config(RunConfig {
            mode,
            event_name: event_name.to_string(),
            event_json,
            state_dir,
        })
        .unwrap()
    }

    fn status_value<'a>(status: &'a str, key: &str) -> Option<&'a str> {
        status
            .lines()
            .find_map(|line| line.strip_prefix(&format!("{key}=")))
    }

    #[test]
    fn parses_created_opened_and_removed_payloads() {
        let root = temp_dir("parse");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&primary).unwrap();
        fs::create_dir_all(&worktree).unwrap();
        let state = root.join("state");

        let created = run(
            Mode::Setup,
            "worktree.created",
            fixture("created", &worktree, &primary),
            state.clone(),
        );
        let opened = run(
            Mode::Setup,
            "worktree.opened",
            fixture("opened-no-branch", &worktree, &primary),
            state.clone(),
        );
        let removed = run(
            Mode::Teardown,
            "worktree.removed",
            fixture("removed-no-workspace", &worktree, &primary),
            state,
        );

        assert_eq!(created.status, RunStatus::SkippedMissingWrapper);
        assert_eq!(opened.status, RunStatus::SkippedMissingWrapper);
        assert_eq!(removed.status, RunStatus::SkippedMissingWrapper);
    }

    #[test]
    fn noops_when_worktree_is_primary() {
        let root = temp_dir("noop");
        let primary = root.join("repo");
        fs::create_dir_all(&primary).unwrap();

        let report = run(
            Mode::Setup,
            "worktree.created",
            fixture("created", &primary, &primary),
            root.join("state"),
        );

        assert_eq!(report.status, RunStatus::SkippedNoop);
    }

    #[test]
    fn noops_when_opened_payload_is_already_open() {
        let root = temp_dir("already-open");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&worktree).unwrap();
        write_wrapper(&primary, "setup").unwrap();
        let mut payload = fixture_value("opened-no-branch", &worktree, &primary);
        payload["data"]["already_open"] = serde_json::Value::Bool(true);

        let report = run(
            Mode::Setup,
            "worktree.opened",
            payload.to_string(),
            root.join("state"),
        );

        assert_eq!(report.status, RunStatus::SkippedNoop);
        assert!(!primary.join("args.txt").exists());
    }

    #[test]
    fn defaults_incidental_payload_fields() {
        let root = temp_dir("payload-defaults");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&worktree).unwrap();
        write_wrapper(&primary, "setup").unwrap();

        let mut opened = fixture_value("opened-no-branch", &worktree, &primary);
        opened["data"]
            .as_object_mut()
            .unwrap()
            .remove("already_open");
        let opened_report = run(
            Mode::Setup,
            "worktree.opened",
            opened.to_string(),
            root.join("opened-state"),
        );
        assert_eq!(opened_report.status, RunStatus::Dispatched);

        let mut created = fixture_value("created", &worktree, &primary);
        created["data"].as_object_mut().unwrap().remove("workspace");
        let created_report = run(
            Mode::Setup,
            "worktree.created",
            created.to_string(),
            root.join("created-state"),
        );
        assert_eq!(created_report.status, RunStatus::SkippedMissingPrimary);
        assert!(created_report.success);

        let mut removed = fixture_value("removed-no-workspace", &worktree, &primary);
        let removed_data = removed["data"].as_object_mut().unwrap();
        removed_data.remove("workspace_id");
        removed_data.remove("forced");
        let removed_report = run(
            Mode::Teardown,
            "worktree.removed",
            removed.to_string(),
            root.join("removed-state"),
        );
        assert_eq!(removed_report.status, RunStatus::SkippedMissingPrimary);
        assert!(removed_report.success);
    }

    #[test]
    fn invalid_event_json_is_recoverable_success() {
        let root = temp_dir("invalid-json");

        let report = run_with_config(RunConfig {
            mode: Mode::Setup,
            event_name: "worktree.created".to_string(),
            event_json: "{".to_string(),
            state_dir: root.join("state"),
        })
        .unwrap();

        assert!(report.success);
    }

    #[test]
    fn sidecar_round_trips_primary_for_removed_payload_without_workspace() {
        let root = temp_dir("sidecar");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&primary).unwrap();
        fs::create_dir_all(&worktree).unwrap();
        write_wrapper(&primary, "teardown").unwrap();
        let state = root.join("state");

        let setup = run(
            Mode::Setup,
            "worktree.created",
            fixture("created", &worktree, &primary),
            state.clone(),
        );
        let teardown = run(
            Mode::Teardown,
            "worktree.removed",
            fixture("removed-no-workspace", &worktree, &primary),
            state,
        );

        assert_eq!(setup.status, RunStatus::SkippedMissingWrapper);
        assert_eq!(teardown.status, RunStatus::Dispatched);
        let args = fs::read_to_string(primary.join("args.txt")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            vec![
                "dvic/feature",
                worktree.to_str().unwrap(),
                primary.to_str().unwrap()
            ]
        );
    }

    #[test]
    fn missing_wrapper_script_is_successful_skip() {
        let root = temp_dir("missing-wrapper");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&primary).unwrap();
        fs::create_dir_all(&worktree).unwrap();

        let report = run(
            Mode::Setup,
            "worktree.created",
            fixture("created", &worktree, &primary),
            root.join("state"),
        );

        assert_eq!(report.status, RunStatus::SkippedMissingWrapper);
        assert!(report.success);
    }

    #[test]
    fn state_dir_and_sidecar_failures_are_best_effort_before_dispatch() {
        let root = temp_dir("state-best-effort");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&worktree).unwrap();
        write_wrapper(&primary, "setup").unwrap();
        let state_file = root.join("state-is-file");
        fs::write(&state_file, "not a directory").unwrap();

        let report = run(
            Mode::Setup,
            "worktree.created",
            fixture("created", &worktree, &primary),
            state_file,
        );

        assert_eq!(report.status, RunStatus::Dispatched);
        assert!(report.success);
        assert!(primary.join("args.txt").exists());
    }

    #[test]
    fn dispatches_setup_args_as_branch_worktree_primary() {
        let root = temp_dir("dispatch-setup");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&worktree).unwrap();
        write_wrapper(&primary, "setup").unwrap();

        let report = run(
            Mode::Setup,
            "worktree.created",
            fixture("created", &worktree, &primary),
            root.join("state"),
        );

        assert_eq!(report.status, RunStatus::Dispatched);
        let args = fs::read_to_string(primary.join("args.txt")).unwrap();
        assert_eq!(
            args.lines().collect::<Vec<_>>(),
            vec![
                "dvic/feature",
                worktree.to_str().unwrap(),
                primary.to_str().unwrap()
            ]
        );
    }

    #[test]
    fn branch_absent_dispatches_empty_string() {
        let root = temp_dir("empty-branch");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&worktree).unwrap();
        write_wrapper(&primary, "setup").unwrap();

        let report = run(
            Mode::Setup,
            "worktree.opened",
            fixture("opened-no-branch", &worktree, &primary),
            root.join("state"),
        );

        assert_eq!(report.status, RunStatus::Dispatched);
        let args = fs::read_to_string(primary.join("args.txt")).unwrap();
        let lines = args.split('\n').collect::<Vec<_>>();
        assert_eq!(lines[0], "");
        assert_eq!(lines[1], worktree.to_str().unwrap());
        assert_eq!(lines[2], primary.to_str().unwrap());
    }

    #[test]
    fn setup_status_marker_records_wrapper_failure() {
        let root = temp_dir("status-failed");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&worktree).unwrap();
        write_wrapper_body(
            &primary,
            "setup",
            "#!/bin/sh\nprintf 'stdout line\\n'\nprintf 'stderr line\\n' >&2\nexit 7\n",
        )
        .unwrap();
        let state = root.join("state");

        let report = run(
            Mode::Setup,
            "worktree.created",
            fixture("created", &worktree, &primary),
            state.clone(),
        );

        assert_eq!(report.status, RunStatus::Dispatched);
        assert!(report.success);
        let identity = PathIdentity::from_path(worktree.to_str().unwrap()).unwrap();
        let status = fs::read_to_string(state.join("setup-status").join(identity.hash)).unwrap();
        assert!(status.contains("state=failed\n"));
        assert!(status.contains("detail=setup wrapper failed\n"));
        assert!(status.contains("exit_code=7\n"));
        assert!(status.contains("duration_ms="));
        let log = status_value(&status, "log").expect("status should record setup log path");
        let log_content = fs::read_to_string(log).unwrap();
        assert!(log_content.contains("wrapper="));
        assert!(log_content.contains("stdout line\n"));
        assert!(log_content.contains("stderr line\n"));
        #[cfg(unix)]
        {
            let log_path = Path::new(log);
            let log_mode = fs::metadata(log_path).unwrap().permissions().mode() & 0o777;
            let dir_mode = fs::metadata(log_path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(log_mode, 0o600);
            assert_eq!(dir_mode, 0o700);
        }
    }

    #[test]
    fn setup_log_selection_prefers_current_worktree_then_latest_failed_attempt() {
        let root = temp_dir("select-log");
        let state = root.join("state");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(worktree.join("nested")).unwrap();
        let identity = PathIdentity::from_path(worktree.to_str().unwrap()).unwrap();
        let log = state
            .join("setup-logs")
            .join(&identity.hash)
            .join("setup-current.log");
        fs::create_dir_all(log.parent().unwrap()).unwrap();
        fs::write(&log, "current").unwrap();
        write_setup_status_extra(
            &state,
            SetupStatusFields {
                path_hash: &identity.hash,
                state: "ok",
                event: "worktree.created",
                worktree: worktree.to_str().unwrap(),
                primary: "/primary",
                detail: "setup completed",
                extra: &[("log", log.display().to_string())],
            },
        );

        assert_eq!(
            select_setup_log(&state, Some(&worktree.join("nested"))).unwrap(),
            log
        );

        let failed_dir = state.join("setup-logs").join("failedhash");
        fs::create_dir_all(&failed_dir).unwrap();
        let old_failed = failed_dir.join("old.log");
        let new_failed = failed_dir.join("new.log");
        fs::write(&old_failed, "old").unwrap();
        fs::write(&new_failed, "new").unwrap();
        fs::write(
            failed_dir.join("old.meta"),
            format!(
                "state=failed\nfinished_unix_ms=10\nlog={}\n",
                old_failed.display()
            ),
        )
        .unwrap();
        fs::write(
            failed_dir.join("new.meta"),
            format!(
                "state=failed\nfinished_unix_ms=20\nlog={}\n",
                new_failed.display()
            ),
        )
        .unwrap();

        assert_eq!(select_setup_log(&state, None).unwrap(), new_failed);
    }

    #[test]
    fn setup_log_retention_keeps_latest_twenty_attempts() {
        let root = temp_dir("retention");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&worktree).unwrap();
        write_wrapper_body(&primary, "setup", "#!/bin/sh\nprintf 'attempt\\n'\n").unwrap();
        let state = root.join("state");

        for _ in 0..22 {
            let report = run(
                Mode::Setup,
                "worktree.created",
                fixture("created", &worktree, &primary),
                state.clone(),
            );
            assert_eq!(report.status, RunStatus::Dispatched);
            std::thread::sleep(std::time::Duration::from_millis(1));
        }

        let identity = PathIdentity::from_path(worktree.to_str().unwrap()).unwrap();
        let log_dir = state.join("setup-logs").join(identity.hash);
        let logs = fs::read_dir(&log_dir)
            .unwrap()
            .flatten()
            .filter(|entry| entry.path().extension().and_then(|ext| ext.to_str()) == Some("log"))
            .count();
        let metadata = fs::read_dir(&log_dir)
            .unwrap()
            .flatten()
            .filter(|entry| entry.path().extension().and_then(|ext| ext.to_str()) == Some("meta"))
            .count();

        assert_eq!(logs, 20);
        assert_eq!(metadata, 20);
    }

    #[test]
    fn setup_reports_status_and_completion_toast_when_herdr_is_available() {
        let _env_lock = ENV_LOCK.lock().unwrap();
        let root = temp_dir("herdr-ui");
        let primary = root.join("repo");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(&worktree).unwrap();
        write_wrapper_body(&primary, "setup", "#!/bin/sh\nprintf 'ok\\n'\n").unwrap();
        let fake_herdr = root.join("herdr");
        let fake_log = root.join("herdr-calls.log");
        fs::write(
            &fake_herdr,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nif [ \"$1 $2\" = 'pane list' ]; then printf '%s\\n' '{{\"result\":{{\"panes\":[{{\"pane_id\":\"w_1:p1\",\"tab_id\":\"w_1:t1\"}}]}}}}'; fi\n",
                fake_log.display()
            ),
        )
        .unwrap();
        let mut permissions = fs::metadata(&fake_herdr).unwrap().permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&fake_herdr, permissions).unwrap();

        std::env::set_var("HERDR_WORKTREE_LIFECYCLE_ENABLE_HERDR", "1");
        std::env::set_var("HERDR_BIN_PATH", &fake_herdr);
        let report = run(
            Mode::Setup,
            "worktree.created",
            fixture("created", &worktree, &primary),
            root.join("state"),
        );
        std::env::remove_var("HERDR_BIN_PATH");
        std::env::remove_var("HERDR_WORKTREE_LIFECYCLE_ENABLE_HERDR");

        assert_eq!(report.status, RunStatus::Dispatched);
        let calls = fs::read_to_string(fake_log).unwrap();
        assert!(calls.contains("pane list --workspace w_1"));
        assert!(calls.contains(
            "pane report-metadata w_1:p1 --source worktree-lifecycle --custom-status setup..."
        ));
        assert!(calls.contains(
            "pane report-metadata w_1:p1 --source worktree-lifecycle --clear-custom-status"
        ));
        assert!(calls.contains("notification show Worktree setup complete"));
    }

    #[test]
    fn open_setup_log_action_opens_selected_log_in_new_tab() {
        let _env_lock = ENV_LOCK.lock().unwrap();
        let root = temp_dir("open-log-action");
        let state = root.join("state");
        let worktree = root.join("repo-feature");
        fs::create_dir_all(worktree.join("nested")).unwrap();
        let identity = PathIdentity::from_path(worktree.to_str().unwrap()).unwrap();
        let log = state
            .join("setup-logs")
            .join(&identity.hash)
            .join("setup-current.log");
        fs::create_dir_all(log.parent().unwrap()).unwrap();
        fs::write(&log, "current").unwrap();
        write_setup_status_extra(
            &state,
            SetupStatusFields {
                path_hash: &identity.hash,
                state: "failed",
                event: "worktree.created",
                worktree: worktree.to_str().unwrap(),
                primary: "/primary",
                detail: "setup failed",
                extra: &[("log", log.display().to_string())],
            },
        );

        let fake_herdr = root.join("herdr");
        let fake_log = root.join("herdr-calls.log");
        fs::write(
            &fake_herdr,
            format!(
                "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\n",
                fake_log.display()
            ),
        )
        .unwrap();
        let mut permissions = fs::metadata(&fake_herdr).unwrap().permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&fake_herdr, permissions).unwrap();

        std::env::set_var("HERDR_WORKTREE_LIFECYCLE_ENABLE_HERDR", "1");
        std::env::set_var("HERDR_BIN_PATH", &fake_herdr);
        let opened = open_setup_log_with_config(OpenSetupLogConfig {
            state_dir: state,
            cwd: Some(worktree.join("nested")),
        })
        .unwrap();
        std::env::remove_var("HERDR_BIN_PATH");
        std::env::remove_var("HERDR_WORKTREE_LIFECYCLE_ENABLE_HERDR");

        assert!(opened);
        let calls = fs::read_to_string(fake_log).unwrap();
        assert!(calls.contains(
            "plugin pane open --plugin io.qdentity.worktree-lifecycle --entrypoint setup-log --placement tab --focus --env HERDR_WORKTREE_SETUP_LOG="
        ));
        assert!(calls.contains(log.to_str().unwrap()));
    }
}
