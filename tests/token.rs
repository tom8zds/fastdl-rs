use std::{fs, io, path::Path, process::Command};

fn token_command(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_fastdl-rs"));
    cmd.env_clear()
        .env("HOME", home)
        .env("PATH", "")
        .arg("token");
    cmd
}

#[test]
fn default_token_is_trimmed_and_printed_alone_without_config() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path().join(".local/share/fastdl-web");
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("access-token"), "  fake-default-123456\r\n")?;
    let output = token_command(home.path()).output()?;
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert!(output.stdout == b"fake-default-123456\n");
    Ok(())
}

#[test]
fn override_wins_and_help_never_shows_the_token() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let dir = home.path().join(".local/share/fastdl-web");
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("access-token"), "fake-default-123456")?;
    let path = home.path().join("other token");
    fs::write(&path, "fake-override-123456\n")?;
    let mut cmd = token_command(home.path());
    cmd.env("FASTDL_RS_TOKEN_FILE", path);
    let output = cmd.output()?;
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    assert!(output.stdout == b"fake-override-123456\n");
    let help = cmd.arg("--help").output()?;
    assert!(help.status.success());
    assert!(help.stderr.is_empty());
    assert!(!String::from_utf8_lossy(&help.stdout).contains("fake-"));
    Ok(())
}

#[test]
fn missing_or_invalid_tokens_fail_without_disclosure() -> io::Result<()> {
    let home = tempfile::tempdir()?;
    let mut cmd = token_command(home.path());
    let missing = cmd.output()?;
    assert!(!missing.status.success());
    assert!(missing.stdout.is_empty());
    let path = home.path().join("fake-token-file");
    cmd.env("FASTDL_RS_TOKEN_FILE", &path);
    for value in [
        b"fake-short".as_slice(),
        b"fake-contains- space",
        b"fake-bad-utf8-\xff",
        b"\n",
    ] {
        fs::write(&path, value)?;
        let output = cmd.output()?;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&output.stderr).contains("fake-"));
    }
    Ok(())
}
