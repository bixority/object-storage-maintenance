//! Runs the program on local files.

use async_compression::tokio::bufread::XzDecoder;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime};
use std::{collections::BTreeMap, error::Error, io::Read, thread::sleep};
use tokio::io::AsyncReadExt;

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

/// Later than the files of a test, but earlier than what is written during a run.
const CUTOFF: &str = "2025-01-01T00:00:00Z";
const ARCHIVE: &str = "archive_20250101_000000.tar.xz";

/// A directory with the directories of a test.
struct Directory(PathBuf);

impl Directory {
    fn new(test: &str) -> Result<Self> {
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(test);
        if path.exists() {
            fs::remove_dir_all(&path)?;
        }
        fs::create_dir_all(path.join("out"))?;
        Ok(Self(path.canonicalize()?))
    }

    /// Writes files that are older than the cutoff.
    fn write(&self, files: &[(&str, &[u8])]) -> Result {
        for (name, content) in files {
            let path = self.0.join(name);
            fs::create_dir_all(path.parent().ok_or("no directory")?)?;
            fs::write(&path, content)?;
            let year = Duration::from_hours(365 * 24);
            File::options()
                .write(true)
                .open(&path)?
                .set_modified(SystemTime::UNIX_EPOCH + 50 * year)?;
        }
        Ok(())
    }

    fn command(&self, src: &str, dst: &str) -> Command {
        let url = |path| format!("file://{}/{path}", self.0.display());
        let mut command = Command::new(env!("CARGO_BIN_EXE_object-storage-maintenance"));
        command
            .args(["archive", "--src", &url(src), "--dst", &url(dst)])
            .args(["--cutoff", CUTOFF]);
        command
    }

    fn run(&self, src: &str, dst: &str) -> Result<Output> {
        Ok(self.command(src, dst).output()?)
    }

    /// Returns when a run has written the first part of its archive next to the one original.
    fn wait_for_upload(&self) -> Result {
        let started = Instant::now();
        while self.files()?.len() < 2 {
            assert!(started.elapsed() < Duration::from_secs(30), "no upload");
            sleep(Duration::from_millis(5));
        }
        Ok(())
    }

    /// The names of all files, in order.
    fn files(&self) -> Result<Vec<String>> {
        let mut files = Vec::new();
        let mut directories = vec![self.0.clone()];
        while let Some(directory) = directories.pop() {
            for entry in fs::read_dir(directory)? {
                let path = entry?.path();
                if path.is_dir() {
                    directories.push(path);
                } else {
                    files.push(path.strip_prefix(&self.0)?.display().to_string());
                }
            }
        }
        files.sort();
        Ok(files)
    }

    /// The content of the files in an archive.
    async fn unpack(&self, archive: &str) -> Result<BTreeMap<String, Vec<u8>>> {
        let mut unpacked = Vec::new();
        XzDecoder::new(&*fs::read(self.0.join(archive))?)
            .read_to_end(&mut unpacked)
            .await?;
        let mut files = BTreeMap::new();
        for entry in tar::Archive::new(&*unpacked).entries()? {
            let mut entry = entry?;
            let path = Path::new("/").join(entry.path()?);
            let mut content = Vec::new();
            entry.read_to_end(&mut content)?;
            files.insert(path.strip_prefix(&self.0)?.display().to_string(), content);
        }
        Ok(files)
    }
}

/// Bytes that can not be compressed.
fn noise(size: usize) -> Vec<u8> {
    let numbers = (0_u64..).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let bytes = numbers.flat_map(|n| {
        (n ^ n >> 29)
            .wrapping_mul(0xBF58_476D_1CE4_E5B9)
            .to_be_bytes()
    });
    bytes.take(size).collect()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[tokio::test]
async fn an_archive_is_never_replaced() -> Result {
    let directory = Directory::new("twice")?;
    directory.write(&[("audit/a", b"a"), ("logs/b", b"b")])?;

    let output = directory.run("audit", "out")?;
    assert!(output.status.success(), "{}", stderr(&output));

    // The same command again, and another source with the same archive.
    for src in ["audit", "logs"] {
        let output = directory.run(src, "out")?;
        assert_eq!(output.status.code(), Some(1));
        assert!(stderr(&output).contains(ARCHIVE), "{}", stderr(&output));
    }

    let archive = format!("out/{ARCHIVE}");
    assert_eq!(directory.files()?, ["logs/b", &archive]);
    let expected = BTreeMap::from([("audit/a".to_owned(), b"a".to_vec())]);
    assert_eq!(directory.unpack(&archive).await?, expected);
    Ok(())
}

#[tokio::test]
async fn the_archive_can_be_above_the_source() -> Result {
    let directory = Directory::new("above")?;
    directory.write(&[("out/in/a", b"a"), ("out/other", b"other")])?;

    let output = directory.run("out/in", "out")?;
    assert!(output.status.success(), "{}", stderr(&output));

    let archive = format!("out/{ARCHIVE}");
    assert_eq!(directory.files()?, [&archive, "out/other"]);
    let expected = BTreeMap::from([("out/in/a".to_owned(), b"a".to_vec())]);
    assert_eq!(directory.unpack(&archive).await?, expected);
    Ok(())
}

#[test]
fn without_objects_there_is_no_archive() -> Result {
    let directory = Directory::new("nothing")?;
    fs::create_dir(directory.0.join("in"))?;
    fs::write(directory.0.join("in/new"), "after the cutoff")?;

    assert!(directory.run("in", "out")?.status.success());
    assert_eq!(directory.files()?, ["in/new"]);
    Ok(())
}

#[tokio::test]
async fn earlier_archives_in_the_source_stay() -> Result {
    let directory = Directory::new("nested")?;
    directory.write(&[("in/a", b"a"), ("in/out/archive_earlier", b"earlier")])?;

    assert!(directory.run("in", "in/out")?.status.success());

    let archive = format!("in/out/{ARCHIVE}");
    assert_eq!(directory.files()?, [&archive, "in/out/archive_earlier"]);
    let files = directory.unpack(&archive).await?;
    assert_eq!(files.into_keys().collect::<Vec<_>>(), ["in/a"]);

    let output = directory.run("in/out", "in/out/")?;
    assert!(
        stderr(&output).contains("same place"),
        "{}",
        stderr(&output)
    );
    Ok(())
}

#[tokio::test]
async fn an_object_that_can_not_be_deleted_does_not_keep_the_others() -> Result {
    let directory = Directory::new("locked")?;
    // In the middle, because some file systems list the newest directory first.
    for name in ["1", "locked", "2"] {
        for i in 0..100 {
            directory.write(&[(&format!("in/{name}/{i}"), b"a")])?;
        }
    }
    let locked = directory.0.join("in/locked");
    let set_readonly = |readonly| -> Result {
        let mut permissions = fs::metadata(&locked)?.permissions();
        permissions.set_readonly(readonly);
        Ok(fs::set_permissions(&locked, permissions)?)
    };

    set_readonly(true)?;
    let output = directory.run("in", "out");
    set_readonly(false)?;

    assert_eq!(output?.status.code(), Some(1));
    let archive = format!("out/{ARCHIVE}");
    let files = directory.files()?;
    let is_locked = |file: &&String| file.starts_with("in/locked/");
    assert_eq!(files.iter().filter(is_locked).count(), 100);
    assert_eq!(files.len(), 101);
    assert_eq!(directory.unpack(&archive).await?.len(), 300);
    Ok(())
}

/// Both names are in the archive, but there is only one file to delete.
#[cfg(unix)]
#[test]
fn an_object_that_is_already_gone_counts_as_deleted() -> Result {
    let directory = Directory::new("gone")?;
    directory.write(&[("in/real/a", b"a")])?;
    std::os::unix::fs::symlink("real", directory.0.join("in/link"))?;

    let output = directory.run("in", "out")?;
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(directory.files()?, [format!("out/{ARCHIVE}")]);
    Ok(())
}

#[test]
fn an_archive_of_another_run_at_the_same_time_is_not_replaced() -> Result {
    let directory = Directory::new("race")?;
    directory.write(&[("in/large", &noise(20_000_000))])?;

    let mut child = directory
        .command("in", "out")
        .args(["--buffer", "5242880"])
        .stdout(Stdio::null())
        .spawn()?;
    directory.wait_for_upload()?;
    let archive = format!("out/{ARCHIVE}");
    fs::write(directory.0.join(&archive), "of another run")?;

    assert_eq!(child.wait()?.code(), Some(1));
    assert_eq!(directory.files()?, ["in/large", &archive]);
    let content = fs::read(directory.0.join(&archive))?;
    assert_eq!(content, b"of another run");
    Ok(())
}

#[test]
fn an_unfinished_archive_is_removed() -> Result {
    for signal in ["INT", "TERM"] {
        let directory = Directory::new(signal)?;
        directory.write(&[("in/large", &noise(40_000_000))])?;

        let mut child = directory
            .command("in", "out")
            .args(["--buffer", "5242880", "--compression", "best"])
            .stdout(Stdio::null())
            .spawn()?;
        directory.wait_for_upload()?;
        let kill = Command::new("kill")
            .args(["-s", signal, &child.id().to_string()])
            .status()?;
        assert!(kill.success());

        assert_eq!(child.wait()?.code(), Some(1));
        assert_eq!(directory.files()?, ["in/large"]);
    }
    Ok(())
}

#[test]
fn unusable_arguments_are_refused() -> Result {
    let directory = Directory::new("arguments")?;
    directory.write(&[("logs/a", b"a"), ("logs#1/b", b"b"), ("logs?1/c", b"c")])?;
    let files = directory.files()?;

    for src in ["logs#1", "logs?1"] {
        assert_eq!(directory.run(src, "out")?.status.code(), Some(2));
    }
    // The archive would not outlive the program, but the originals would be deleted.
    let output = Command::new(env!("CARGO_BIN_EXE_object-storage-maintenance"))
        .args(["archive", "--dst", "memory:///out", "--src"])
        .arg(format!("file://{}/logs", directory.0.display()))
        .output()?;
    assert_eq!(output.status.code(), Some(2));
    let mut buffer = directory.command("logs", "out");
    let status = buffer
        .args(["--buffer", "0"])
        .stderr(Stdio::null())
        .status()?;
    assert_eq!(status.code(), Some(2));
    assert_eq!(directory.files()?, files);

    assert!(directory.run("logs%231", "out")?.status.success());
    let archive = format!("out/{ARCHIVE}");
    assert_eq!(directory.files()?, ["logs/a", "logs?1/c", &archive]);
    Ok(())
}
