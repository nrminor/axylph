//! Complete scans discover work. Only a checked, component-wise open supplies bytes.
use super::{
    FileStamp, Header, Observation, UploadPauseId, WatchError, WatchSettings, index::HistoryIndex,
    invalid, random_id, record::ChangedFile,
};
use std::{
    collections::BTreeMap,
    ffi::CString,
    fs::{self, File},
    io,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    },
    path::{Component, Path, PathBuf},
};

impl Observation {
    pub(super) fn matches(&self, file: &File, header: &Header) -> io::Result<bool> {
        let opened = FileStamp::read(&file.metadata()?)?;
        let Some(named) = header.open_source(&self.path)? else {
            return Ok(false);
        };
        Ok(opened == self.stamp && FileStamp::read(&named.metadata()?)? == self.stamp)
    }
}

impl Header {
    // O_NOFOLLOW on a full path only protects its final component. Descend one
    // component at a time from the saved input root, never from a producer link.
    pub(super) fn open_source(&self, path: &Path) -> io::Result<Option<File>> {
        let file = self.settings.open_input()?;
        let root = file.metadata()?;
        if (root.dev(), root.ino()) != self.input_identity {
            return Err(invalid("input directory replaced"));
        }
        let relative = path
            .strip_prefix(&self.settings.input)
            .map_err(|_| invalid("outside input"))?;
        open_beneath(file, relative)
    }
}

#[expect(
    unsafe_code,
    reason = "std lacks descriptor-relative open with O_NOFOLLOW"
)]
fn open_beneath(mut file: File, relative: &Path) -> io::Result<Option<File>> {
    let mut components = relative.components().peekable();
    while let Some(component) = components.next() {
        let Component::Normal(name) = component else {
            return Err(invalid("invalid input path"));
        };
        let name = CString::new(name.as_bytes())?;
        let mut flags = libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK;
        if components.peek().is_some() {
            flags |= libc::O_DIRECTORY;
        }
        // SAFETY: file and the NUL-terminated name stay live for the call.
        // No flag requests creation, so openat needs no mode argument.
        let fd = unsafe { libc::openat(file.as_raw_fd(), name.as_ptr(), flags) };
        if fd < 0 {
            let error = io::Error::last_os_error();
            if matches!(
                error.raw_os_error(),
                Some(libc::ENOENT | libc::ENOTDIR | libc::ELOOP)
            ) {
                return Ok(None);
            }
            return Err(error);
        }
        // SAFETY: successful openat returned a fresh, owned descriptor.
        // Transfer it once, before the previous directory handle is dropped.
        file = unsafe { File::from_raw_fd(fd) };
    }
    Ok(file.metadata()?.is_file().then_some(file))
}

#[derive(Default)]
pub(super) struct Scan {
    pub(super) pending: BTreeMap<PathBuf, FileStamp>,
    pub(super) changes: Vec<ChangedFile>,
}

impl WatchSettings {
    pub(super) fn open_input(&self) -> io::Result<File> {
        File::options()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&self.input)
    }
}

impl Scan {
    pub(super) fn read(
        settings: &WatchSettings,
        identity: (u64, u64),
        index: &HistoryIndex,
    ) -> Result<Self, WatchError> {
        let mut pending = vec![settings.input.clone()];
        let mut found = Self::default();
        let mut budget = 16_384_usize;
        while let Some(dir) = pending.pop() {
            let input = |source| WatchError::Input {
                path: dir.clone(),
                source,
            };
            let metadata = fs::symlink_metadata(&dir).map_err(input)?;
            if !metadata.is_dir()
                || (dir == settings.input && (metadata.dev(), metadata.ino()) != identity)
            {
                return Err(input(invalid("input directory replaced")));
            }
            for entry in fs::read_dir(&dir).map_err(input)? {
                budget = budget
                    .checked_sub(1)
                    .ok_or_else(|| input(invalid("scan limit of 16384 entries reached")))?;
                let entry = entry.map_err(input)?;
                if entry.file_name().as_bytes().starts_with(b".") {
                    continue;
                }
                let path = entry.path();
                let m = match fs::symlink_metadata(&path) {
                    Ok(m) => m,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                    Err(source) => return Err(WatchError::Input { path, source }),
                };
                if m.is_dir() && settings.recursive {
                    pending.push(path);
                    continue;
                }
                if !m.is_file() || !Observation::eligible(&path) {
                    continue;
                }

                let observation = Observation {
                    path,
                    stamp: FileStamp::read(&m).map_err(input)?,
                };
                if index.seen(&observation)? {
                    continue;
                }
                if index.known(&observation)? {
                    found.changes.push(ChangedFile {
                        pause: UploadPauseId(random_id()?),
                        observation,
                    });
                } else {
                    found.pending.insert(observation.path, observation.stamp);
                }
            }
        }
        found
            .changes
            .sort_unstable_by(|a, b| a.observation.path.cmp(&b.observation.path));
        Ok(found)
    }
}
