//! Runs the program against Garage, which testcontainers starts and removes.
//!
//! The test needs Docker. With Podman, start its socket and name it in `DOCKER_HOST`:
//!
//! ```bash
//! systemctl --user start podman.socket
//! export DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock
//! ```

use futures_util::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, parse_url_opts};
use std::error::Error;
use testcontainers::core::{ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::{ContainerAsync, GenericImage, ImageExt, runners::AsyncRunner};
use tokio::process::Command;

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

const KEY: &str = "GK0123456789abcdef01234567";
const SECRET: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const CONFIGURATION: &str = include_str!("../.docker/garage.toml");
const ARCHIVE: &str = "out/archive_20990101_000000.tar.xz";

fn command(settings: &[(&str, &str)], src: &str, dst: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_object-storage-maintenance"));
    command
        .args(["archive", "--src", src, "--dst", dst, "--buffer", "5242880"])
        .args(["--cutoff", "2099-01-01T00:00:00Z"])
        .env_clear()
        .envs(settings.iter().copied());
    command
}

async fn paths(store: &dyn ObjectStore) -> Result<Vec<String>> {
    let objects = store
        .list(None)
        .map_ok(|object| object.location.to_string());
    let mut paths: Vec<_> = objects.try_collect().await?;
    paths.sort();
    Ok(paths)
}

/// An upload that was neither completed nor cancelled is only visible here.
async fn has_unfinished_uploads(garage: &ContainerAsync<GenericImage>) -> Result<bool> {
    let command = ["/garage", "bucket", "info", "bucket"];
    let mut result = garage.exec(ExecCommand::new(command)).await?;
    let output = String::from_utf8(result.stdout_to_vec().await?)?;
    assert!(output.contains("Objects:"), "{output}");
    Ok(output.contains("nfinished"))
}

#[tokio::test]
async fn archives_and_deletes_only_what_is_in_the_archive() -> Result {
    let garage = GenericImage::new("docker.io/dxflrs/garage", "v2.6.0")
        .with_wait_for(WaitFor::message_on_either_std("S3 API server listening"))
        .with_exposed_port(3900.tcp())
        .with_copy_to("/etc/garage.toml", CONFIGURATION.as_bytes().to_vec())
        .with_env_var("GARAGE_DEFAULT_ACCESS_KEY", KEY)
        .with_env_var("GARAGE_DEFAULT_SECRET_KEY", SECRET)
        .with_env_var("GARAGE_DEFAULT_BUCKET", "bucket")
        .with_cmd(["/garage", "server", "--single-node", "--default-bucket"])
        .start()
        .await?;
    let port = garage.get_host_port_ipv4(3900).await?;
    let endpoint = format!("http://{}:{port}", garage.get_host().await?);

    let settings = [
        ("AWS_ACCESS_KEY_ID", KEY),
        ("AWS_SECRET_ACCESS_KEY", SECRET),
        ("AWS_REGION", "eu-north-1"),
        ("AWS_ENDPOINT_URL_S3", &endpoint),
        ("AWS_ALLOW_HTTP", "true"),
    ];
    let (store, _) = parse_url_opts(&"s3://bucket".parse()?, settings)?;
    // Several parts, because it can not be compressed.
    let large: Vec<u8> = (0..2_500_000_u64)
        .map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15))
        .flat_map(|n| {
            (n ^ n >> 29)
                .wrapping_mul(0xBF58_476D_1CE4_E5B9)
                .to_be_bytes()
        })
        .collect();
    store.put(&"in/large".into(), large.into()).await?;
    store.put(&"in/small".into(), "small".into()).await?;
    store.put(&"other".into(), "other".into()).await?;
    let all = ["in/large", "in/small", "other"];

    // Without the archive nothing is deleted.
    let output = command(&settings, "s3://bucket/in", "s3://missing/out").output();
    assert_eq!(output.await?.status.code(), Some(1));
    assert_eq!(paths(&store).await?, all);

    // After a signal the storage keeps no parts of the archive.
    let mut child = command(&settings, "s3://bucket/in", "s3://bucket/out")
        .args(["--compression", "best"])
        .spawn()?;
    while !has_unfinished_uploads(&garage).await? {
        assert!(child.try_wait()?.is_none(), "ended before the signal");
    }
    let pid = child.id().ok_or("ended before the signal")?.to_string();
    assert!(Command::new("kill").arg(pid).status().await?.success());
    assert_eq!(child.wait().await?.code(), Some(1));
    assert!(!has_unfinished_uploads(&garage).await?);
    assert_eq!(paths(&store).await?, all);

    // The names that begin with `S3_` do the same as those with `AWS_`.
    let settings = settings.map(|(name, value)| (name.replace("AWS_", "S3_"), value));
    let mut settings: Vec<_> = settings
        .iter()
        .map(|(name, value)| (&**name, *value))
        .collect();
    settings[3].0 = "S3_ENDPOINT_URL";
    let output = command(&settings, "s3://bucket/in", "s3://bucket/out").output();
    let output = output.await?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8(output.stderr)?
    );
    assert_eq!(paths(&store).await?, ["other", ARCHIVE]);
    Ok(())
}
