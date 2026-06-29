use std::path::PathBuf;
use std::process::ExitCode;

use herdr_worktree_lifecycle::{
    open_setup_log_with_config, run_setup_log_viewer_from_env, run_with_config, Mode,
    OpenSetupLogConfig, RunConfig,
};

fn main() -> ExitCode {
    let Some(mode_arg) = std::env::args().nth(1) else {
        eprintln!(
            "herdr-worktree-lifecycle: missing mode argument: setup, teardown, open-setup-log, or setup-log"
        );
        return ExitCode::from(2);
    };

    if mode_arg == "setup-log" {
        if let Err(err) = run_setup_log_viewer_from_env() {
            eprintln!("herdr-worktree-lifecycle: {err}");
            return ExitCode::from(2);
        }
        return ExitCode::SUCCESS;
    }

    if mode_arg == "open-setup-log" {
        let state_dir = match std::env::var("HERDR_PLUGIN_STATE_DIR") {
            Ok(value) => PathBuf::from(value),
            Err(err) => {
                eprintln!("herdr-worktree-lifecycle: missing HERDR_PLUGIN_STATE_DIR: {err}");
                return ExitCode::SUCCESS;
            }
        };
        if let Err(err) = open_setup_log_with_config(OpenSetupLogConfig {
            state_dir,
            cwd: None,
        }) {
            eprintln!("herdr-worktree-lifecycle: {err}");
        }
        return ExitCode::SUCCESS;
    }

    let mode = match Mode::parse(&mode_arg) {
        Some(mode) => mode,
        None => {
            eprintln!(
                "herdr-worktree-lifecycle: invalid mode '{mode_arg}': expected setup, teardown, open-setup-log, or setup-log"
            );
            return ExitCode::from(2);
        }
    };

    let event_name = std::env::var("HERDR_PLUGIN_EVENT").unwrap_or_default();
    let event_json = match std::env::var("HERDR_PLUGIN_EVENT_JSON") {
        Ok(value) => value,
        Err(err) => {
            eprintln!("herdr-worktree-lifecycle: missing HERDR_PLUGIN_EVENT_JSON: {err}");
            return ExitCode::SUCCESS;
        }
    };
    let state_dir = match std::env::var("HERDR_PLUGIN_STATE_DIR") {
        Ok(value) => PathBuf::from(value),
        Err(err) => {
            eprintln!("herdr-worktree-lifecycle: missing HERDR_PLUGIN_STATE_DIR: {err}");
            return ExitCode::SUCCESS;
        }
    };

    if let Err(err) = run_with_config(RunConfig {
        mode,
        event_name,
        event_json,
        state_dir,
    }) {
        eprintln!("herdr-worktree-lifecycle: {err}");
    }
    ExitCode::SUCCESS
}
