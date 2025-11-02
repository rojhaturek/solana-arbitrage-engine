#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::de::DeserializeOwned;

fn fixtures_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

pub fn load_fixture(relative: &str) -> Result<String> {
    let path = fixtures_root().join(relative);
    fs::read_to_string(&path).with_context(|| format!("Failed to read fixture file {:?}", path))
}

pub fn load_json_fixture<T>(relative: &str) -> Result<T>
where
    T: DeserializeOwned,
{
    let raw = load_fixture(relative)?;
    serde_json::from_str(&raw)
        .with_context(|| format!("Failed to deserialize fixture {:?}", relative))
}
