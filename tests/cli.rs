use std::fs;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT_TEMP: AtomicUsize = AtomicUsize::new(0);

fn temp_dir(name: &str) -> std::path::PathBuf {
    let id = NEXT_TEMP.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!(
        "herdr-worktree-lifecycle-cli-test-{}-{name}-{id}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn invalid_event_json_exits_successfully() {
    let output = Command::new(env!("CARGO_BIN_EXE_herdr-worktree-lifecycle"))
        .arg("setup")
        .env("HERDR_PLUGIN_EVENT", "worktree.created")
        .env("HERDR_PLUGIN_EVENT_JSON", "{")
        .env("HERDR_PLUGIN_STATE_DIR", temp_dir("invalid-json"))
        .output()
        .unwrap();

    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid HERDR_PLUGIN_EVENT_JSON"));
}
