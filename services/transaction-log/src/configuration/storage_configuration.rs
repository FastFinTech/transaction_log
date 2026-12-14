use std::fs;
use std::io;
use std::path::{self, Path, PathBuf};

use super::StorageOptions;

/// Storage settings with an absolute root checked at construction.
#[derive(Debug)]
pub struct StorageConfiguration {
    root_directory: PathBuf,
}

impl StorageConfiguration {
    /// Borrows the absolute storage root.
    pub fn root_directory(&self) -> &Path {
        &self.root_directory
    }
}

impl TryFrom<&StorageOptions> for StorageConfiguration {
    type Error = io::Error;

    /// Resolves the configured path and checks that it refers to a directory.
    ///
    /// Relative paths are anchored to the working directory at conversion.
    /// The metadata check follows symlinks and the stored path retains them.
    ///
    /// # Errors
    ///
    /// Returns the underlying error from path resolution or metadata access.
    /// Returns [`io::ErrorKind::NotADirectory`] for a non-directory target.
    fn try_from(options: &StorageOptions) -> io::Result<Self> {
        let root_directory = path::absolute(options.storage_directory())?;
        if !fs::metadata(&root_directory)?.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotADirectory,
                format!(
                    "storage root is not a directory: {}",
                    root_directory.display()
                ),
            ));
        }

        Ok(Self { root_directory })
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;

    use conf::Conf;

    use super::*;

    fn storage_options(path: &Path) -> StorageOptions {
        StorageOptions::try_parse_from(
            [
                OsStr::new("transaction-log"),
                OsStr::new("--storage-directory"),
                path.as_os_str(),
            ],
            [] as [(&str, &str); 0],
        )
        .unwrap()
    }

    #[test]
    fn resolves_an_existing_relative_directory() {
        let options = storage_options(Path::new("."));
        let configuration = StorageConfiguration::try_from(&options).unwrap();

        assert_eq!(
            configuration.root_directory(),
            std::env::current_dir().unwrap()
        );
    }

    #[test]
    fn accepts_an_empty_directory_without_creating_storage() {
        let temporary = tempfile::tempdir().unwrap();
        let options = storage_options(temporary.path());
        let configuration = StorageConfiguration::try_from(&options).unwrap();

        assert_eq!(configuration.root_directory(), temporary.path());
        assert_eq!(fs::read_dir(temporary.path()).unwrap().count(), 0);
    }

    #[test]
    fn rejects_a_missing_directory_and_a_regular_file() {
        let temporary = tempfile::tempdir().unwrap();
        let missing = temporary.path().join("missing");
        let file = temporary.path().join("file");
        fs::write(&file, []).unwrap();

        for (path, expected) in [
            (&missing, io::ErrorKind::NotFound),
            (&file, io::ErrorKind::NotADirectory),
        ] {
            let error = StorageConfiguration::try_from(&storage_options(path)).unwrap_err();
            assert_eq!(error.kind(), expected);
        }

        assert!(!missing.exists());
        assert!(file.is_file());
    }
}
