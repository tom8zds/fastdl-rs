//! Shared credential lookup for the CLI and the web daemon.
use anyhow::{Context, Result, ensure};
use std::{env, fs, path::PathBuf};

pub(crate) fn read() -> Result<String> {
    let path = match env::var_os("FASTDL_RS_TOKEN_FILE") {
        Some(path) => PathBuf::from(path),
        None => PathBuf::from(env::var_os("HOME").context("HOME is missing")?)
            .join(".local/share/fastdl-web/access-token"),
    };
    let contents = fs::read_to_string(path).map_err(|_| {
        anyhow::anyhow!("could not read the FastDL token file, check FASTDL_RS_TOKEN_FILE")
    })?;
    let token = contents.trim();
    ensure!(
        token.len() >= 16 && !token.chars().any(char::is_whitespace),
        "use a random RPC token of at least 16 characters"
    );
    Ok(token.to_owned())
}
