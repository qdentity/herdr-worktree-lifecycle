use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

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

    let _lock = match acquire_path_lock(&config.state_dir, &worktree_identity.hash) {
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
    let Some(primary) = payload.primary.or(sidecar_primary) else {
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
    let status = match Command::new(&wrapper)
        .arg(&payload.branch)
        .arg(&payload.worktree_path)
        .arg(&primary)
        .status()
    {
        Ok(status) => status,
        Err(err) => {
            eprintln!(
                "herdr-worktree-lifecycle: failed to run {}: {err}",
                wrapper.display()
            );
            if config.mode == Mode::Setup {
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
        write_setup_status(
            &config.state_dir,
            &worktree_identity.hash,
            if success { "ok" } else { "failed" },
            &config.event_name,
            &payload.worktree_path,
            &primary,
            if success {
                "setup completed"
            } else {
                "setup wrapper failed"
            },
        );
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
                WorktreePayload::from_parts(workspace.worktree, worktree, false),
            ),
            Self::Opened {
                workspace,
                worktree,
                already_open,
            } => (
                EventKind::Opened,
                WorktreePayload::from_parts(workspace.worktree, worktree, already_open),
            ),
            Self::Removed {
                workspace_id: _workspace_id,
                workspace,
                worktree,
                forced: _forced,
            } => (
                EventKind::Removed,
                WorktreePayload::from_parts(
                    workspace.and_then(|workspace| workspace.worktree),
                    worktree,
                    false,
                ),
            ),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct WorkspaceInfo {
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
}

#[derive(Debug)]
struct WorktreePayload {
    worktree_path: String,
    branch: String,
    primary: Option<String>,
    already_open: bool,
}

impl WorktreePayload {
    fn from_parts(
        workspace_worktree: Option<WorkspaceWorktreeInfo>,
        worktree: WorktreeInfo,
        already_open: bool,
    ) -> Self {
        Self {
            worktree_path: worktree.path,
            branch: worktree.branch.unwrap_or_default(),
            primary: workspace_worktree.map(|worktree| worktree.repo_root),
            already_open,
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
    let path = state_dir.join("setup-status").join(path_hash);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().to_string())
        .unwrap_or_else(|_| "0".to_string());
    let content = format!(
        "state={state}\nevent={event}\nworktree={worktree}\nprimary={primary}\nupdated_unix_ms={now}\ndetail={detail}\n"
    );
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

    static NEXT_TEMP: AtomicUsize = AtomicUsize::new(0);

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
        write_wrapper_body(&primary, "setup", "#!/bin/sh\nexit 7\n").unwrap();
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
    }
}
