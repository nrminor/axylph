//! Append-only, checksummed history. The checkpoint identifies the last
//! synchronized non-receipt row independently of the journal's current length.
use super::{Header, invalid, record::Record, regular_file};
use crate::Progress;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs::{self, File},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::Arc,
};

const FRAME: u64 = 65_536;
const MAX_BYTES: u64 = i64::MAX.unsigned_abs();

// Enforce the limit while serializing, before any part of a row reaches disk.
struct Frame(Vec<u8>);

impl Write for Frame {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let len = self.0.len().saturating_add(bytes.len());
        if u64::try_from(len).map_err(io::Error::other)? > FRAME {
            return Err(invalid("journal record exceeds 65536 bytes"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
pub(super) struct Position {
    rows: u64,
    bytes: u64,
    crc: u32,
}

impl Position {
    fn advance(&mut self, len: usize, crc: u32) -> io::Result<()> {
        let len = u64::try_from(len).map_err(io::Error::other)?;
        let bytes = self.bytes.saturating_add(len);
        if bytes > MAX_BYTES || len > FRAME {
            return Err(invalid("journal file offset or frame limit exceeded"));
        }
        self.bytes = bytes;
        self.rows = self.rows.saturating_add(1);
        self.crc = crc;
        Ok(())
    }

    fn checksum(self, payload: &[u8]) -> u32 {
        let mut hash = crc32fast::Hasher::new_with_initial(self.crc);
        hash.update(payload);
        hash.finalize()
    }

    fn read<T: DeserializeOwned + Serialize>(
        &mut self,
        reader: &mut BufReader<File>,
    ) -> io::Result<Option<T>> {
        let mut frame = Vec::new();
        if reader.take(FRAME).read_until(b'\n', &mut frame)? == 0 {
            return Ok(None);
        }
        let (tag, payload) = frame
            .strip_suffix(b"\n")
            .and_then(|f| f.split_at_checked(9))
            .ok_or_else(|| invalid("torn or oversized journal row"))?;
        let crc = self.checksum(payload);
        if format!("{crc:08x} ").as_bytes() != tag {
            return Err(invalid("invalid journal checksum"));
        }
        let (row, value): (u64, T) = serde_json::from_slice(payload)?;
        if row != self.rows || serde_json::to_vec(&(row, &value))? != payload {
            return Err(invalid("wrong row number or noncanonical journal record"));
        }
        self.advance(frame.len(), crc)?;
        Ok(Some(value))
    }
}

// The sole writer passes a copy of its cursor into each blocking append.
// Shared file handles keep both locks alive even if the waiter is cancelled.
#[derive(Clone)]
pub(super) struct Journal {
    path: Arc<Path>,
    directory: Arc<File>,
    log: Arc<File>,
    end: Position,
    boundary: Position,
    // Only a final non-receipt may have survived ahead of its checkpoint.
    previous: Option<Position>,
}

impl Journal {
    pub(super) fn acquire(path: PathBuf, create: bool) -> io::Result<Self> {
        // A lock on the journal alone would not exclude a second owner if
        // another process replaced the directory entry while the file was open.
        let directory = File::options()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&path)?;
        directory.try_lock()?;
        let log = File::options()
            .read(true)
            .append(true)
            .create_new(create)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path.join("journal"))?;
        log.try_lock()?;
        let m = log.metadata()?;
        if !m.is_file() || m.nlink() != 1 || m.len() > MAX_BYTES {
            return Err(invalid(
                "expected a single-link regular journal within the file offset limit",
            ));
        }
        Ok(Self {
            path: path.into(),
            directory: Arc::new(directory),
            log: Arc::new(log),
            end: Position::default(),
            boundary: Position::default(),
            previous: None,
        })
    }

    fn verify(&self) -> io::Result<()> {
        for (path, handle) in [
            (self.path.as_ref(), &self.directory),
            (&self.path.join("journal"), &self.log),
        ] {
            let named = fs::symlink_metadata(path)?;
            let held = handle.metadata()?;
            if (named.dev(), named.ino()) != (held.dev(), held.ino())
                || (held.is_file() && held.nlink() != 1)
            {
                return Err(invalid("watcher storage replaced or linked"));
            }
        }
        if self.log.metadata()?.len() != self.end.bytes {
            return Err(invalid("journal length changed"));
        }
        Ok(())
    }

    fn mark(&self, pos: Position) -> io::Result<String> {
        let file = self.log.metadata()?;
        Ok(format!(
            "{:016x} {:016x} {:016x} {:016x} {:08x}\n",
            file.dev(),
            file.ino(),
            pos.rows,
            pos.bytes,
            pos.crc
        ))
    }

    fn checkpoint_current(&self) -> io::Result<bool> {
        self.verify()?;
        let expected = self.mark(self.boundary)?;
        let checkpoint = regular_file(&self.path.join("checkpoint"))?;
        let metadata = checkpoint.metadata()?;
        if metadata.nlink() != 1
            || metadata.len() != u64::try_from(expected.len()).map_err(io::Error::other)?
        {
            return Err(invalid("linked or incomplete checkpoint"));
        }
        let mut saved = vec![0; expected.len()];
        checkpoint.read_exact_at(&mut saved, 0)?;
        if saved == expected.as_bytes() {
            return Ok(true);
        }
        if let Some(previous) = self.previous
            && saved == self.mark(previous)?.as_bytes()
        {
            return Ok(false);
        }
        Err(invalid("journal disagrees with its durable checkpoint"))
    }

    pub(super) fn check_checkpoint(&self) -> io::Result<()> {
        if self.checkpoint_current()? {
            Ok(())
        } else {
            Err(invalid("checkpoint fell behind during recording"))
        }
    }

    fn publish_checkpoint(&self) -> io::Result<()> {
        self.verify()?;
        let nonce = getrandom::u64().map_err(io::Error::other)?;
        let staging = self.path.join(format!(".checkpoint-{nonce:016x}"));
        let mut file = File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&staging)?;
        file.write_all(self.mark(self.boundary)?.as_bytes())?;
        file.sync_all()?;
        fs::rename(staging, self.path.join("checkpoint"))?;
        self.directory.sync_all()
    }

    fn sync_parent(&self) -> io::Result<()> {
        let parent = self
            .path
            .parent()
            .ok_or_else(|| invalid("run needs a parent"))?;
        File::open(parent)?.sync_all()
    }

    pub(super) fn start(&mut self, header: &Header) -> io::Result<()> {
        self.write(header)?;
        self.boundary = self.end;
        self.publish_checkpoint()?;
        self.sync_parent()?;
        self.check_checkpoint()
    }

    fn write(&mut self, value: &impl Serialize) -> io::Result<()> {
        let mut frame = Frame(Vec::with_capacity(128));
        frame.write_all(b"00000000 ")?;
        serde_json::to_writer(&mut frame, &(self.end.rows, value))?;
        let (mut tag, data) = frame
            .0
            .split_at_mut_checked(9)
            .ok_or_else(|| invalid("missing frame header"))?;
        let crc = self.end.checksum(data);
        write!(tag, "{crc:08x} ")?;
        frame.write_all(b"\n")?;
        self.end.advance(frame.0.len(), crc)?;
        self.log.as_ref().write_all(&frame.0)?;
        self.log.sync_all()
    }

    // Leave arithmetic room for recovery. This cannot reserve physical disk space.
    pub(super) fn check_capacity(&self, rows: u64) -> io::Result<()> {
        if self.end.bytes.saturating_add(rows.saturating_mul(FRAME)) > MAX_BYTES {
            return Err(invalid("journal file-offset limit reached"));
        }
        Ok(())
    }

    pub(super) fn append(&mut self, record: &Record) -> io::Result<()> {
        match record {
            // Intent, first batch receipt, complete receipt, outcome and decision.
            Record::Attempt(_) => self.check_capacity(5)?,
            Record::Changed(changes) => {
                let count = u64::try_from(changes.len()).map_err(io::Error::other)?;
                self.check_capacity(count.saturating_add(1))?;
            },
            _ => {},
        }
        self.check_checkpoint()?;
        self.write(record)?;
        if !matches!(record, Record::Receipt(_)) {
            self.boundary = self.end;
            self.publish_checkpoint()?;
        }
        self.check_checkpoint()
    }

    pub(super) const fn position(&self) -> Position {
        self.end
    }

    pub(super) const fn row(&self) -> u64 {
        self.end.rows
    }

    pub(super) fn header(&mut self) -> io::Result<(Header, BufReader<File>)> {
        let mut reader = BufReader::new(self.log.try_clone()?);
        let header = self
            .end
            .read(&mut reader)?
            .ok_or_else(|| invalid("missing header"))?;
        self.boundary = self.end;
        Ok((header, reader))
    }

    pub(super) fn next(&mut self, reader: &mut BufReader<File>) -> io::Result<Option<Record>> {
        let record = self.end.read(reader)?;
        match record {
            // A receipt proves the preceding intent had to be checkpointed.
            Some(Record::Receipt(_)) => self.previous = None,
            Some(_) => {
                self.previous = Some(self.boundary);
                self.boundary = self.end;
            },
            None => {},
        }
        Ok(record)
    }

    pub(super) fn resync(&mut self) -> io::Result<()> {
        let current = self.checkpoint_current()?;
        self.log.sync_all()?;
        if current {
            regular_file(&self.path.join("checkpoint"))?.sync_all()?;
        } else {
            self.publish_checkpoint()?;
        }
        self.previous = None;
        self.directory.sync_all()?;
        self.sync_parent()?;
        self.check_checkpoint()
    }

    pub(super) fn receipts(
        &self,
        mut position: Position,
        skip: u64,
        count: u64,
    ) -> io::Result<Vec<Progress>> {
        // Seek independently of the locked appender and verify the chain from
        // the closest bookmark, including any rows before the requested offset.
        let mut file = regular_file(&self.path.join("journal"))?;
        let named = file.metadata()?;
        let held = self.log.metadata()?;
        if (named.dev(), named.ino()) != (held.dev(), held.ino()) || named.len() != self.end.bytes {
            return Err(invalid("indexed journal replaced or resized"));
        }
        file.seek(SeekFrom::Start(position.bytes))?;
        let mut reader = BufReader::new(file);
        let mut receipts = Vec::new();
        for i in 0..skip.saturating_add(count) {
            let Some(Record::Receipt(p)) = position.read(&mut reader)? else {
                return Err(invalid("missing indexed receipt"));
            };
            if i >= skip {
                receipts.push(p);
            }
        }
        Ok(receipts)
    }
}
