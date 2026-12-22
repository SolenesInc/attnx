use std::ffi::OsString;
use std::fs::Metadata;
use std::io::{Error, ErrorKind};
use std::path::{Path, PathBuf};

use attnx_tools::{Bytes, FileError, Files};
use futures::future::LocalBoxFuture;
use futures::{FutureExt, StreamExt, stream};
use tokio::fs;
use tokio::io::AsyncReadExt;

/// How much of a file is read at once.
const PIECE: usize = 64 * 1024;

/// The files of this machine.
pub struct LocalFiles;

impl Files for LocalFiles {
    fn resolve<'a>(
        &'a self,
        cwd: Option<&'a str>,
        path: &'a str,
    ) -> LocalBoxFuture<'a, Result<String, FileError>> {
        async move {
            let path = match path.strip_prefix("~/") {
                Some(rest) => std::env::home_dir().unwrap_or_default().join(rest),
                None => Path::new(cwd.unwrap_or(".")).join(path),
            };
            let path = std::path::absolute(path).map_err(failed)?;
            let real = real_path(path).await.map_err(failed)?;
            let real = real.into_os_string().into_string();
            real.map_err(|_| FileError::Other("its path is not UTF-8".into()))
        }
        .boxed_local()
    }

    fn read<'a>(&'a self, path: &'a str) -> LocalBoxFuture<'a, Result<Bytes, FileError>> {
        async move {
            match fs::metadata(path).await {
                // What the path calls a folder is a file.
                Err(error) if error.kind() == ErrorKind::NotADirectory => {
                    return Err(FileError::NotFound);
                }
                found => must_be_file(&found.map_err(failed)?)?,
            }
            let file = fs::File::open(path).await.map_err(failed)?;
            let pieces = stream::try_unfold(file, |mut file| async move {
                let mut piece = Vec::with_capacity(PIECE);
                let read = file.read_buf(&mut piece).await.map_err(failed)?;
                Ok((read > 0).then_some((piece, file)))
            });
            Ok(pieces.boxed_local())
        }
        .boxed_local()
    }

    fn list<'a>(&'a self, path: &'a str) -> LocalBoxFuture<'a, Result<Vec<String>, FileError>> {
        async move {
            let mut folder = fs::read_dir(path).await.map_err(failed)?;
            let mut names = Vec::new();
            while let Some(entry) = folder.next_entry().await.map_err(failed)? {
                names.extend(entry.file_name().into_string().ok());
            }
            Ok(names)
        }
        .boxed_local()
    }

    fn write<'a>(
        &'a self,
        path: &'a str,
        content: &'a [u8],
    ) -> LocalBoxFuture<'a, Result<(), FileError>> {
        async move {
            match fs::metadata(path).await {
                Ok(old) => must_be_file(&old)?,
                Err(_) => {
                    let folder = Path::new(path).parent().unwrap_or(Path::new("/"));
                    fs::create_dir_all(folder).await.map_err(failed)?;
                }
            }
            fs::write(path, content).await.map_err(failed)
        }
        .boxed_local()
    }
}

/// Opening a pipe or a device can wait for ever.
fn must_be_file(found: &Metadata) -> Result<(), FileError> {
    match (found.is_file(), found.is_dir()) {
        (true, _) => Ok(()),
        (_, true) => Err(FileError::Other("it is a folder".into())),
        _ => Err(FileError::Other("it is no regular file".into())),
    }
}

/// Follows the links in the part of the path that exists.
async fn real_path(path: PathBuf) -> Result<PathBuf, Error> {
    let mut missing: Vec<OsString> = Vec::new();
    let mut there = path.as_path();
    loop {
        match fs::canonicalize(there).await {
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let (Some(parent), Some(name)) = (there.parent(), there.file_name()) else {
                    return Ok(path);
                };
                missing.push(name.into());
                there = parent;
            }
            Err(error) => return Err(error),
            Ok(mut real) => {
                real.extend(missing.iter().rev());
                return Ok(real);
            }
        }
    }
}

fn failed(error: Error) -> FileError {
    match error.kind() {
        ErrorKind::NotFound => FileError::NotFound,
        _ => FileError::Other(error.to_string()),
    }
}
