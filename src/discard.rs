//! Explicit, opt-in deletion of one web job's private partial file. A missing
//! stage is idempotent. Never traverse the job's output file or remove a tree.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};
use rustix::{
    fs::{AtFlags, CWD, Mode, OFlags, ResolveFlags, openat, openat2, unlinkat},
    io::Errno,
};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, Metadata},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::{Component, Path},
};

const FILES: [&str; 3] = ["data.part", "resume.db", "format-v1"];

fn stage_name(name: &str) -> String {
    let hash = hex::encode(Sha256::digest(name.as_bytes()));
    format!(".fastdl-rs-{}", &hash[..32])
}

fn private_file(stage: &File, name: &str, uid: u32) -> Result<File> {
    // O_PATH allows metadata checks without opening devices or blocking on FIFOs.
    let file = File::from(openat(
        stage,
        name,
        OFlags::PATH | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?);
    let m = file.metadata()?;
    ensure!(
        m.is_file() && m.uid() == uid && m.mode() & 0o7777 == 0o600 && m.nlink() == 1,
        "unrecognized private partial download"
    );
    Ok(file)
}

fn same(parent: &File, name: &str, file: &File) -> Result<()> {
    let current = rustix::fs::statat(parent, name, AtFlags::SYMLINK_NOFOLLOW)?;
    let expected = file.metadata()?;
    ensure!(
        (expected.dev(), expected.ino()) == (current.st_dev, current.st_ino),
        "partial download changed during removal"
    );
    Ok(())
}

fn verify_owner(db_fd: &File, data: &Metadata, id: &str) -> Result<()> {
    // Never recover journals, create sidecars, or write into the inspected DB.
    let uri = format!("file:/proc/self/fd/{}?immutable=1", db_fd.as_raw_fd());
    let db = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON;")?;
    let table: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='owner'
         AND sql LIKE 'CREATE TABLE %')",
        [],
        |r| r.get(0),
    )?;
    ensure!(table, "no job ownership record");
    let mut stmt = db.prepare("SELECT slot, job_id, dev, ino FROM main.owner LIMIT 2")?;
    let mut rows = stmt.query([])?;
    let row = rows.next()?.context("missing job ownership record")?;
    ensure!(
        row.get::<_, i64>(0)? == 1
            && row.get::<_, String>(1)? == id
            && row.get::<_, String>(2)? == data.dev().to_string()
            && row.get::<_, String>(3)? == data.ino().to_string()
            && rows.next()?.is_none(),
        "partial download belongs to another job or file"
    );
    Ok(())
}

pub(crate) fn remove(dir: &Path, filename: &str, job_id: &str) -> Result<()> {
    ensure!(
        dir.is_absolute()
            && dir != Path::new("/")
            && dir
                .components()
                .all(|c| matches!(c, Component::RootDir | Component::Normal(_)))
            && !filename.is_empty()
            && filename.len() <= 255
            && !filename.starts_with('.')
            && !filename.contains(['/', '\\'])
            && !filename.chars().any(char::is_control)
            && job_id.len() == 32
            && job_id.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid partial download identity"
    );
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW;
    let parent = File::from(
        openat2(CWD, dir, flags, Mode::empty(), ResolveFlags::NO_SYMLINKS)
            .context("cannot verify destination directory")?,
    );
    let name = stage_name(filename);
    let stage = match openat(&parent, name.as_str(), flags, Mode::empty()) {
        Err(Errno::NOENT) => return Ok(()),
        other => File::from(other.context("cannot open private staging directory")?),
    };
    stage
        .try_lock()
        .context("partial download is still in use")?;
    let m = stage.metadata()?;
    // SAFETY: geteuid() takes no arguments, reads no pointers and always succeeds.
    let uid = unsafe { libc::geteuid() };
    ensure!(
        m.uid() == uid && m.mode() & 0o7777 == 0o700 && (1..=2).contains(&m.nlink()),
        "staging directory is not private"
    );
    for entry in fs::read_dir(format!("/proc/self/fd/{}", stage.as_raw_fd()))? {
        let item = entry?.file_name();
        ensure!(
            FILES.iter().any(|name| item == *name),
            "unexpected file in staging directory"
        );
    }
    let data = private_file(&stage, FILES[0], uid)?;
    let db = private_file(&stage, FILES[1], uid)?;
    let marker = private_file(&stage, FILES[2], uid)?;
    ensure!(marker.metadata()?.len() == 0, "unrecognized staging marker");
    verify_owner(&db, &data.metadata()?, job_id)
        .context("could not verify partial download ownership")?;
    // All checks precede the first unlink. Use the same exclusive lock and
    // directory descriptor through removal, even if the destination moves.
    same(&parent, &name, &stage)?;
    let pinned = [&data, &db, &marker];
    for (name, fd) in FILES.into_iter().zip(pinned) {
        same(&stage, name, fd)?;
    }
    for (name, fd) in FILES.into_iter().zip(pinned) {
        same(&stage, name, fd)?;
        unlinkat(&stage, name, AtFlags::empty())?;
    }
    same(&parent, &name, &stage)?;
    unlinkat(&parent, name.as_str(), AtFlags::REMOVEDIR)?;
    parent.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::path::PathBuf;
    use tempfile::TempDir;

    const JOB: &str = "8888aaaa5555cccc00001111ffffffff";
    const NAME: &str = "download with spaces.bin";

    fn fixture() -> Result<(TempDir, PathBuf)> {
        let root = tempfile::tempdir()?;
        let stage = root.path().join(stage_name(NAME));
        fs::create_dir(&stage)?;
        fs::set_permissions(&stage, fs::Permissions::from_mode(0o700))?;
        let data = stage.join("data.part");
        fs::write(&data, b"partial")?;
        fs::write(stage.join("format-v1"), [])?;
        let metadata = data.metadata()?;
        let db = Connection::open(stage.join("resume.db"))?;
        db.execute_batch("CREATE TABLE owner(slot INTEGER PRIMARY KEY,job_id TEXT NOT NULL,dev TEXT NOT NULL,ino TEXT NOT NULL);")?;
        db.execute(
            "INSERT INTO owner VALUES(1,?1,?2,?3)",
            (JOB, metadata.dev().to_string(), metadata.ino().to_string()),
        )?;
        drop(db);
        for entry in FILES {
            fs::set_permissions(stage.join(entry), fs::Permissions::from_mode(0o600))?;
        }
        Ok((root, stage))
    }

    #[test]
    fn deletes_only_an_owned_partial_and_is_idempotent() -> Result<()> {
        let (root, stage) = fixture()?;
        let final_file = root.path().join(NAME);
        fs::write(&final_file, b"existing output")?;
        remove(root.path(), NAME, JOB)?;
        assert!(!stage.exists());
        assert_eq!(fs::read(&final_file)?, b"existing output");
        remove(root.path(), NAME, JOB)
    }

    #[test]
    fn refuses_locked_replaced_unowned_and_unrecognized_stages() -> Result<()> {
        let (root, stage) = fixture()?;
        let remove_it = || remove(root.path(), NAME, JOB);
        let lock = File::open(&stage)?;
        lock.try_lock()?;
        assert!(remove_it().is_err());
        drop(lock);
        assert!(remove(root.path(), NAME, &"9".repeat(32)).is_err());
        assert!(remove(root.path(), "../bad", JOB).is_err());
        let extra = stage.join("unrelated");
        fs::write(&extra, b"keep")?;
        assert!(remove_it().is_err());
        assert_eq!(fs::read(&extra)?, b"keep");
        fs::remove_file(extra)?;
        let part = stage.join("data.part");
        let moved = root.path().join("original");
        fs::rename(&part, &moved)?;
        fs::write(&part, b"other")?;
        fs::set_permissions(&part, fs::Permissions::from_mode(0o600))?;
        assert!(remove_it().is_err());
        assert_eq!(fs::read(&part)?, b"other");
        fs::remove_file(&part)?;
        fs::rename(&moved, &part)?;
        let db = Connection::open(stage.join("resume.db"))?;
        db.execute_batch("DROP TABLE owner;")?;
        drop(db);
        assert!(remove_it().is_err());
        assert_eq!(fs::read(&part)?, b"partial");
        Ok(())
    }

    #[test]
    fn refuses_symlinks_hardlinks_bad_markers_and_modes() -> Result<()> {
        let (root, stage) = fixture()?;
        let part = stage.join("data.part");
        let moved = root.path().join("original");
        fs::rename(&part, &moved)?;
        symlink(&moved, &part)?;
        assert!(remove(root.path(), NAME, JOB).is_err());
        fs::remove_file(&part)?;
        fs::hard_link(&moved, &part)?;
        assert!(remove(root.path(), NAME, JOB).is_err());
        fs::remove_file(&part)?;
        fs::rename(&moved, &part)?;
        fs::set_permissions(&part, fs::Permissions::from_mode(0o644))?;
        assert!(remove(root.path(), NAME, JOB).is_err());
        fs::set_permissions(&part, fs::Permissions::from_mode(0o600))?;
        fs::write(stage.join("format-v1"), b"unexpected")?;
        assert!(remove(root.path(), NAME, JOB).is_err());
        let real = root.path().join("saved");
        fs::rename(&stage, &real)?;
        symlink(&real, &stage)?;
        assert!(remove(root.path(), NAME, JOB).is_err());
        assert_eq!(fs::read(real.join("data.part"))?, b"partial");
        Ok(())
    }
}
