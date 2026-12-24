# Object Storage Maintenance Tool

Packs many small objects of an object storage into one compressed archive (`tar.xz`), and deletes the originals.

A small object, such as a line of an audit log, often takes far more space than its content needs. The tool reads all
objects below a prefix that are older than a given time and streams them into one archive: nothing is written to the
local disk. The originals are deleted only after the storage has confirmed the archive.

Works with Amazon S3 and storages compatible with it, Google Cloud Storage, Azure Blob Storage and local files.

## Usage

```shell
object-storage-maintenance archive \
    --src s3://project/audit/ \
    --dst s3://archive/audit/ \
    --cutoff 2025-01-01T00:00:00Z
```

| Argument        | Default    |                                                                                              |
|-----------------|------------|----------------------------------------------------------------------------------------------|
| `--src`         | required   | Bucket and prefix of the objects                                                             |
| `--dst`         | required   | Bucket and prefix for the archive, for example `archive_20250101_000000.tar.xz`              |
| `--cutoff`      | now        | Only objects that were changed before this time are archived. The archive is named after it  |
| `--buffer`      | `33554432` | Size of an upload part in bytes. S3 allows 10,000 parts, so 32 MiB are enough for 312 GiB    |
| `--compression` | `fastest`  | `best` makes smaller archives, but takes several times as long and needs 700 MiB of memory  |

The exit code is 0 if all went well, 1 after an error, and 2 if the arguments are wrong. If no object matches, for example
because of a typing error in `--src`, it is 0 and the tool prints `There is nothing to archive`.

### What happens to the originals

- They are deleted after the archive is complete. After an error, Ctrl-C or SIGTERM before that, all of them are still
  there, and the unfinished upload is cancelled. While the last parts are sent, a signal can not cancel it: the tool then
  prints that parts may be left.
- **Choose a `--cutoff` after which the objects do not change any more.** An object that changes during the run is skipped,
  stops the run, or stays after its old content was archived. But the tool can not notice a change in the short time
  between its last look at an object and the deletion: then the new content is lost.
- **An existing archive is never replaced.** The tool stops if the name is taken, for example after a second run with the
  same `--cutoff`, or with another `--src` and the same `--dst`. If a run could not delete all originals, move its archive
  to another place, or use another `--cutoff`, and run the tool again.
- Two runs with the same archive name that finish at the same moment can still replace each other's archive. Give each
  scheduled job its own `--dst`.
- If `--dst` is a directory in `--src`, the objects in it are left alone, so archives are not archived again. This needs
  the same form of URL in both, and no symbolic link.

### Memory

About 25 MiB, three times `--buffer` if the upload is slow, up to 60 MiB for large objects, 20 bytes for each object, and
700 MiB for `best`.

### Limits

- The archive contains the path, the content and the time of an object, but not its metadata, tags or permissions.
- A key with control characters or with an empty, `.` or `..` part, such as `a//b`, stops the run. Nothing is deleted then.
- Folder markers, whose key ends in a slash, are skipped.
- The tool follows links to directories in `file://` sources, and deletes the files there. It does not see files whose
  name ends in `#` and a number.
- One request may take 120 seconds. If a line is too slow to send two parts of `--buffer` bytes in this time, set
  `AWS_TIMEOUT`, `AZURE_TIMEOUT` or `GOOGLE_TIMEOUT`, for example to `600s`.
- Google Cloud Storage unpacks objects that were stored with `Content-Encoding: gzip`. They stop the run.
- A killed process can not cancel its upload. On S3, a lifecycle rule with `AbortIncompleteMultipartUpload` removes parts
  that were left.

### URLs and settings

| Storage               | URL                  | Settings                                                                       |
|-----------------------|----------------------|--------------------------------------------------------------------------------|
| Amazon S3, compatible | `s3://bucket/prefix` | `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT_URL` |
| Google Cloud Storage  | `gs://bucket/prefix` | `GOOGLE_APPLICATION_CREDENTIALS`                                               |
| Azure Blob Storage    | `az://name/prefix`   | `AZURE_STORAGE_ACCOUNT_NAME`, `AZURE_STORAGE_ACCOUNT_KEY`                      |
| Local files           | `file:///directory`  |                                                                                |

The settings are environment variables, the same for `--src` and `--dst`. The variables of the
[object_store](https://docs.rs/object_store/latest/object_store/) crate work if they begin with `AWS_`, `AZURE_` or
`GOOGLE_`. For S3, `S3_REGION` is the same as `AWS_REGION`, and so on; if both are set, the one with `S3_` counts. A
storage without HTTPS needs `S3_ALLOW_HTTP=true`. A URL can not contain `?` or `#`: write `%3F` or `%23`.

The tool has to list, read and delete objects below `--src`, and to read and write objects below `--dst`. On S3 it also
needs the right to list the bucket of `--dst`: without it, S3 does not tell whether an archive exists.

### Container

```shell
podman run --rm --env-file .env ghcr.io/bixority/object-storage-maintenance:v0.3.16 \
    archive --src s3://project/audit/ --dst s3://archive/audit/
```

There is no `latest` tag, so an update never comes as a surprise.

## Development

`make` builds a static Linux binary, `target/object-storage-maintenance`. It needs `musl-tools`. `cargo build --release`
uses the liblzma of the system if there is one.

```shell
cargo test
```

One test starts Garage with [testcontainers](https://rust.testcontainers.org) and needs Docker. With Podman, start its
socket first:

```shell
systemctl --user start podman.socket
export DOCKER_HOST=unix://$XDG_RUNTIME_DIR/podman/podman.sock
```

`podman compose up --build` starts Garage and runs the tool against an empty bucket.

## License

GPL-3.0, see `LICENSE`. Maintained by Olegs Korsaks / Bixority SIA.
