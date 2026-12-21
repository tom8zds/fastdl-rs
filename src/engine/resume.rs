//! Private per-destination staging. SQLite can only claim data already on disk.
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

fn absent(path: &Path) -> Result<()> {
    // try_exists() follows symlinks, including dangling ones.
    match fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => anyhow::bail!("output already exists"),
    }
}

pub(super) struct Stage {
    target: PathBuf,
    pub path: PathBuf,
    dir: PathBuf,
    pub(super) lock: File,
    pub(super) file: File,
    fresh_data: bool,
    job_id: String,
}

impl Stage {
    pub fn open(output: &Path) -> Result<Self> {
        let id = std::env::var("FASTDL_JOB_ID").unwrap_or_default();
        Self::for_job(output, &id)
    }

    // Keep the discard authorization attached to this exact file and job.
    // Concurrent daemon transfers cannot share a process environment variable.
    pub fn for_job(output: &Path, job_id: &str) -> Result<Self> {
        ensure!(
            job_id.is_empty()
                || (job_id.len() == 32 && job_id.bytes().all(|b| b.is_ascii_hexdigit())),
            "invalid job id"
        );
        let name = output.file_name().context("invalid output name")?;
        let parent = output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let parent = parent
            .canonicalize()
            .context("output directory must exist")?;
        let target = parent.join(name);
        absent(&target)?;
        let hash = hex::encode(Sha256::digest(name.as_encoded_bytes()));
        let dir = parent.join(format!(".fastdl-rs-{}", &hash[..32]));
        ensure!(
            dir.to_str()
                .is_some_and(|s| !s.contains([',', '\n', '\r', '"'])),
            "unsupported characters in output directory"
        );
        let fresh = match DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => true,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => false,
            Err(e) => return Err(e.into()),
        };
        let lock = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
            .open(&dir)?;
        lock.try_lock().context("destination is busy")?;
        let owner = lock.metadata()?;
        // SAFETY: geteuid() takes no arguments and always succeeds on Linux.
        ensure!(
            owner.uid() == unsafe { libc::geteuid() } && owner.mode() & 0o077 == 0,
            "staging directory must be private"
        );
        let marker = dir.join("format-v1");
        if fresh {
            let file = OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(&marker)?;
            file.sync_all()?;
        }
        ensure!(
            fs::symlink_metadata(&marker)?.is_file(),
            "invalid staging directory"
        );
        let path = dir.join("data.part");
        let mut opts = OpenOptions::new();
        opts.mode(0o600)
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let (file, fresh_data) = match opts.create_new(true).open(&path) {
            Ok(file) => (file, true),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                (opts.create_new(false).open(&path)?, false)
            }
            Err(e) => return Err(e.into()),
        };
        let m = file.metadata()?;
        ensure!(
            m.is_file() && m.nlink() == 1 && m.uid() == owner.uid() && m.mode() & 0o077 == 0,
            "invalid private partial file"
        );
        lock.sync_all()?;
        let stage = Self {
            target,
            path,
            dir,
            lock,
            file,
            fresh_data,
            job_id: job_id.to_owned(),
        };
        // A new web download can be cancelled during its probe. Make this
        // otherwise-empty stage identifiable without claiming an old partial.
        if fresh_data && !job_id.is_empty() {
            drop(stage.open_database()?);
        }
        Ok(stage)
    }

    pub fn write_tiny(&self, body: &[u8]) -> Result<()> {
        use std::os::unix::fs::FileExt;
        self.file.write_all_at(body, 0)?;
        Ok(())
    }

    fn open_database(&self) -> Result<Connection> {
        let db_path = self.dir.join("resume.db");
        {
            use std::os::unix::fs::PermissionsExt;
            let handle = OpenOptions::new()
                .read(true)
                .write(true)
                .mode(0o600)
                .create(true)
                .truncate(false)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(&db_path)?;
            let meta = handle.metadata()?;
            ensure!(
                meta.is_file() && meta.nlink() == 1 && meta.uid() == self.file.metadata()?.uid(),
                "invalid private resume database"
            );
            if meta.mode() & 0o777 != 0o600 {
                handle.set_permissions(fs::Permissions::from_mode(0o600))?;
            }
        }
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NOFOLLOW;
        let db = Connection::open_with_flags(&db_path, flags)?;
        db.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS object(slot INTEGER PRIMARY KEY, identity BLOB NOT NULL, complete BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS owner(slot INTEGER PRIMARY KEY,job_id TEXT NOT NULL,dev TEXT NOT NULL,ino TEXT NOT NULL);")?;
        let m = self.file.metadata()?;
        // Revoke the previous job's discard right before touching any bytes.
        // A manual CLI resume intentionally takes over with an empty job ID.
        db.execute(
            "INSERT OR REPLACE INTO owner(slot,job_id,dev,ino) VALUES(1,?1,?2,?3)",
            (&self.job_id, m.dev().to_string(), m.ino().to_string()),
        )?;
        Ok(db)
    }
    pub fn prepare(
        &self,
        url: &str,
        validator: Option<&str>,
        size: Option<u64>,
        chunk: u64,
        count: usize,
    ) -> Result<(Checkpoint, Vec<u8>)> {
        let db = self.open_database()?;
        let m = self.file.metadata()?;
        // Preserve only exact identity matches. For v0.1, the old 4/16 MiB
        // completion bitmap is also authoritative for its constituent blocks.
        let identity = |piece: u64| -> Result<Vec<u8>> {
            Ok(Sha256::digest(serde_json::to_vec(&(
                url,
                validator,
                size,
                piece,
                m.dev(),
                m.ino(),
            ))?)
            .to_vec())
        };
        let id = identity(chunk)?;
        let load = |key: &[u8], n: usize| -> Result<Option<Vec<u8>>> {
            Ok(db.query_row(
                "SELECT complete FROM object WHERE slot=1 AND identity=?1 AND length(complete)=?2",
                (key,n.div_ceil(8)), |row| row.get(0)
            ).optional()?)
        };
        let mut done = vec![b'0'; count];
        let mut matched = false;
        if !self.fresh_data && validator.is_some() && size == Some(m.len()) {
            let old = if m.len() > 500 * super::MIB { 16 } else { 4 } * super::MIB;
            for width in [chunk, old] {
                if width != chunk && (!width.is_multiple_of(chunk) || chunk < super::MIB) {
                    continue;
                }
                let n = m.len().div_ceil(width) as usize;
                if let Some(bits) = load(&identity(width)?, n)? {
                    let ratio = (width / chunk) as usize;
                    for (i, s) in done.iter_mut().enumerate() {
                        let source = i / ratio;
                        if bits[source / 8] & (1 << (source % 8)) != 0 {
                            *s = b'2';
                        }
                    }
                    if width != chunk {
                        // Replace both fields atomically. Before or after a crash,
                        // one valid generation describes exactly the same bytes.
                        ensure!(
                            db.execute(
                                "UPDATE object SET identity=?1, complete=?2 WHERE slot=1",
                                (&id, completion_mask(&done)),
                            )? == 1,
                            "resume migration failed"
                        );
                    }
                    matched = true;
                    break;
                }
            }
        }
        if !matched {
            // Invalidate the previous generation before any bytes can change.
            db.execute(
                "INSERT OR REPLACE INTO object VALUES (1, ?1, zeroblob(?2))",
                (&id, count.div_ceil(8)),
            )?;
            self.file.set_len(0)?;
            if let Some(n) = size {
                self.file.set_len(n)?;
            }
            self.file.sync_data()?;
            self.lock.sync_all()?;
        }
        Ok((
            Checkpoint {
                db,
                file: self.file.try_clone()?,
            },
            done,
        ))
    }

    pub fn publish(self, total: u64) -> Result<()> {
        let m = self.file.metadata()?;
        let src = fs::symlink_metadata(&self.path)?;
        ensure!(
            src.is_file()
                && m.nlink() == 1
                && (m.dev(), m.ino()) == (src.dev(), src.ino())
                && m.len() == total,
            "staging file changed or incomplete"
        );
        self.file.sync_all()?;
        // Atomic publication on the same volume without replacing a concurrent file.
        use rustix::{
            fs::{CWD, RenameFlags, renameat_with},
            io::Errno,
        };
        match renameat_with(
            &self.lock,
            "data.part",
            CWD,
            &self.target,
            RenameFlags::NOREPLACE,
        ) {
            Ok(()) => (),
            Err(Errno::NOSYS | Errno::INVAL | Errno::NOTSUP) => {
                fs::hard_link(&self.path, &self.target)
                    .context("could not publish without overwrite")?;
                fs::remove_file(&self.path)?;
            }
            Err(e) => return Err(e).context("could not publish without overwrite"),
        }
        File::open(self.target.parent().context("no output parent")?)?.sync_all()?;
        for item in ["resume.db", "format-v1"] {
            if let Err(e) = fs::remove_file(self.dir.join(item)) {
                eprintln!("staging cleanup failed for {item}: {e}");
            }
        }
        if let Err(e) = fs::remove_dir(&self.dir) {
            eprintln!("staging directory retained: {e}");
        }
        Ok(())
    }
}

pub(super) struct Checkpoint {
    db: Connection,
    file: File,
}

fn completion_mask(states: &[u8]) -> Vec<u8> {
    let mut mask = vec![0u8; states.len().div_ceil(8)];
    for (i, state) in states.iter().enumerate() {
        if *state == b'2' {
            mask[i / 8] |= 1 << (i % 8);
        }
    }
    mask
}
impl Checkpoint {
    pub fn flush(&self, states: &[u8]) -> Result<()> {
        let mask = completion_mask(states);
        self.file.sync_data()?;
        ensure!(
            self.db
                .execute("UPDATE object SET complete=?1 WHERE slot=1", [mask])?
                == 1,
            "resume state missing"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{FileExt, symlink};

    #[test]
    fn concurrent_stages_retain_independent_discard_owners() -> Result<()> {
        let root = tempfile::tempdir()?;
        let owner = |stage: &Stage| -> Result<String> {
            let db = Connection::open_with_flags(
                stage.dir.join("resume.db"),
                OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            Ok(
                db.query_row("SELECT job_id FROM owner WHERE slot=1", [], |row| {
                    row.get(0)
                })?,
            )
        };
        let one = "1".repeat(32);
        let two = "2".repeat(32);
        let stages = [
            Stage::for_job(&root.path().join("a"), &one)?,
            Stage::for_job(&root.path().join("b"), &two)?,
        ];
        assert_eq!(owner(&stages[0])?, one);
        assert_eq!(owner(&stages[1])?, two);
        for stage in stages.iter().rev() {
            stage.prepare("fixture", Some("v1"), Some(1), 1, 1)?;
        }
        assert_eq!(owner(&stages[0])?, one);
        assert_eq!(owner(&stages[1])?, two);
        assert!(Stage::for_job(&root.path().join("c"), "invalid owner").is_err());
        Ok(())
    }

    #[test]
    fn checkpoint_validates_url_and_counts_only_committed_chunks() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("target");
        let secret = "https://example.invalid/model?private_value";
        {
            let stage = Stage::open(&path)?;
            let (c, state) = stage.prepare(secret, Some("\"v1\""), Some(19), 2, 10)?;
            assert_eq!(state, b"0000000000");
            stage.file.write_all_at(b"AB", 0)?;
            stage.file.write_all_at(b"Z", 18)?;
            c.flush(b"2100000002")?;
            let data = fs::read(stage.dir.join("resume.db"))?;
            assert!(!data.windows(13).any(|w| w == b"private_value"));
        }
        {
            let stage = Stage::open(&path)?;
            let (_, state) = stage.prepare(secret, Some("\"v1\""), Some(19), 2, 10)?;
            assert_eq!(state, b"2000000002");
            assert_eq!(fs::read(&stage.path)?[18], b'Z');
        }
        {
            let stage = Stage::open(&path)?;
            let (_, state) = stage.prepare(
                "https://example.invalid/other",
                Some("\"v1\""),
                Some(19),
                2,
                10,
            )?;
            assert_eq!(state, b"0000000000");
            assert_eq!(fs::read(&stage.path)?, [0; 19]);
        }
        Ok(())
    }

    #[test]
    fn previously_completed_job_cannot_resume_missing_data() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("target");
        let file = {
            let stage = Stage::open(&path)?;
            let (c, _) = stage.prepare("test", Some("version"), Some(1), 1, 1)?;
            c.flush(b"2")?;
            stage.path.clone()
        };
        fs::remove_file(file)?;
        let stage = Stage::open(&path)?;
        let (_, state) = stage.prepare("test", Some("version"), Some(1), 1, 1)?;
        assert_eq!(state, b"0");
        Ok(())
    }

    #[test]
    fn private_staging_rejects_concurrent_use_and_symlinks() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("target");
        let file = {
            let stage = Stage::open(&path)?;
            assert!(Stage::open(&path).is_err());
            stage.path.clone()
        };
        let victim = root.path().join("unrelated");
        fs::write(&victim, b"unchanged")?;
        fs::remove_file(&file)?;
        symlink(&victim, &file)?;
        assert!(Stage::open(&path).is_err());
        fs::remove_file(&file)?;
        fs::hard_link(&victim, &file)?;
        assert!(Stage::open(&path).is_err());
        assert_eq!(fs::read(&victim)?, b"unchanged");
        Ok(())
    }

    #[test]
    fn migrates_legacy_ranges_atomically_and_rejects_stale_validators() -> Result<()> {
        const M: u64 = super::super::MIB;
        for (mb, legacy) in [(13, 4 * M), (507, 16 * M)] {
            let root = tempfile::tempdir()?;
            let path = root.path().join("transfer");
            let len = mb * M + 19;
            let n = len.div_ceil(legacy) as usize;
            let mut complete = vec![b'0'; n];
            complete[0] = b'2';
            complete[n - 1] = b'2';
            {
                let stage = Stage::open(&path)?;
                let (db, _) = stage.prepare("fixture", Some("v1"), Some(len), legacy, n)?;
                stage.file.write_all_at(b"a", 0)?;
                stage.file.write_all_at(b"b", len - 1)?;
                db.flush(&complete)?;
            }
            let count = len.div_ceil(M) as usize;
            for _ in 0..2 {
                let stage = Stage::open(&path)?;
                let (_, bits) = stage.prepare("fixture", Some("v1"), Some(len), M, count)?;
                for (i, bit) in bits.into_iter().enumerate() {
                    assert_eq!(bit, complete[i / (legacy / M) as usize]);
                }
                let mut byte = [0];
                stage.file.read_exact_at(&mut byte, len - 1)?;
                assert_eq!(&byte, b"b");
            }
            let stage = Stage::open(&path)?;
            let (_, bits) = stage.prepare("fixture", Some("v2"), Some(len), M, count)?;
            assert!(bits.iter().all(|&bit| bit == b'0'));
        }
        Ok(())
    }
}
