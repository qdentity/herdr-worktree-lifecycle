use std::path::PathBuf;
use std::process::ExitCode;

use herdr_worktree_lifecycle::{run_with_config, Mode, RunConfig};

fn main() -> ExitCode {
    let Some(mode_arg) = std::env::args().nth(1) else {
        eprintln!("herdr-worktree-lifecycle: missing mode argument: setup or teardown");
        return ExitCode::from(2);
    };
    let mode = match Mode::parse(&mode_arg) {
        Some(mode) => mode,
        None => {
            eprintln!(
                "herdr-worktree-lifecycle: invalid mode '{mode_arg}': expected setup or teardown"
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

    match run_with_config(RunConfig {
        mode,
        event_name,
        event_json,
        state_dir,
    }) {
        Ok(report) if report.success => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(err) => {
            eprintln!("herdr-worktree-lifecycle: {err}");
            ExitCode::FAILURE
        }
    }
}
