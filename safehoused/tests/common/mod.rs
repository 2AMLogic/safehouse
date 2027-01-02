use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

/// A minimal valid config pointing at `state_dir` and `homeserver`.
pub fn write_config(dir: &Path, state_dir: &Path, homeserver: &str) -> PathBuf {
    write_config_with(dir, state_dir, homeserver, "")
}

/// Append the test's TOML verbatim, including any deliberately invalid settings.
pub fn write_config_with(dir: &Path, state_dir: &Path, homeserver: &str, extra: &str) -> PathBuf {
    let fields = BTreeMap::from([
        ("homeserver", homeserver),
        ("username", "safehoused"),
        ("password", "pw"),
        ("state_dir", state_dir.to_str().unwrap()),
        ("store_passphrase", "sp"),
        ("recovery_passphrase", "rp"),
    ]);
    let mut config = toml::to_string(&fields).unwrap();
    config.push_str(extra);
    let path = dir.join("config.toml");
    fs::write(&path, config).unwrap();
    path
}
