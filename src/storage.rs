use object_store::local::LocalFileSystem;
use object_store::{ObjectStore, Result, parse_url_opts, path::Path};
use std::{env, sync::Arc};
use url::Url;

/// Returns the store that a URL points to, and the path inside of it.
pub fn open(url: &Url) -> Result<(Arc<dyn ObjectStore>, Path)> {
    // Values that are not text can not be meant for a store.
    let variables = env::vars_os()
        .filter_map(|(name, value)| Some((name.into_string().ok()?, value.into_string().ok()?)));
    let (store, path) = parse_url_opts(url, settings(variables))?;
    if url.scheme() == "file" {
        // The originals are deleted, so the archive has to be on the disk and not in a cache.
        return Ok((Arc::new(LocalFileSystem::new().with_fsync(true)), path));
    }
    Ok((store.into(), path))
}

/// The settings for a store. It ignores the ones it does not know, and the last value counts.
///
/// `S3_REGION` is another name for `AWS_REGION`, and so on. The names with `S3_` win.
fn settings(variables: impl Iterator<Item = (String, String)>) -> Vec<(String, String)> {
    // For a whole request. The default of 30 seconds is too short for a part on a slow line.
    let mut settings = vec![("timeout".to_owned(), "120s".to_owned())];
    let mut s3 = Vec::new();
    for (name, value) in variables {
        match name.split_once('_') {
            // Without the suffix `AWS_ENDPOINT_URL_S3` would win.
            Some(("S3", "ENDPOINT_URL")) => s3.push(("AWS_ENDPOINT_URL_S3".to_owned(), value)),
            Some(("S3", key)) => s3.push((format!("AWS_{key}"), value)),
            Some(("AWS" | "AZURE" | "GOOGLE", _)) => settings.push((name, value)),
            _ => {}
        }
    }
    if s3.iter().any(|(name, _)| name == "AWS_ACCESS_KEY_ID") {
        // It belongs to the other key.
        settings.retain(|(name, _)| name != "AWS_SESSION_TOKEN");
    }
    settings.append(&mut s3);
    settings
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings_of(variables: &[(&str, &str)]) -> Vec<(String, String)> {
        let variables = variables.iter().map(|&(k, v)| (k.to_owned(), v.to_owned()));
        settings(variables).split_off(1)
    }

    #[test]
    fn s3_names_win_and_other_variables_are_left_out() {
        let settings = settings_of(&[
            ("S3_REGION", "eu-north-1"),
            ("S3_ENDPOINT_URL", "http://localhost"),
            ("AWS_REGION", "us-east-1"),
            ("AZURE_STORAGE_ACCOUNT_NAME", "account"),
            ("TOKEN", "secret of another program"),
        ]);
        let expected = settings_of(&[
            ("AWS_REGION", "us-east-1"),
            ("AZURE_STORAGE_ACCOUNT_NAME", "account"),
            ("AWS_REGION", "eu-north-1"),
            ("AWS_ENDPOINT_URL_S3", "http://localhost"),
        ]);
        assert_eq!(settings, expected);
    }

    #[test]
    fn a_session_token_stays_with_its_own_key() {
        let aws = [("AWS_ACCESS_KEY_ID", "1"), ("AWS_SESSION_TOKEN", "of 1")];
        let has_token = |variables: &[(&str, &str)]| {
            let settings = settings_of(variables);
            settings.iter().any(|(name, _)| name == "AWS_SESSION_TOKEN")
        };
        assert!(has_token(&aws));
        assert!(!has_token(&[aws[0], aws[1], ("S3_ACCESS_KEY_ID", "2")]));
        assert!(has_token(&[
            ("S3_ACCESS_KEY_ID", "2"),
            ("S3_SESSION_TOKEN", "of 2")
        ]));
    }

    #[test]
    fn the_path_of_a_url_is_the_prefix() -> Result<()> {
        for (url, store, prefix) in [
            (
                "s3://bucket/some/prefix/",
                "AmazonS3(bucket)",
                "some/prefix",
            ),
            ("s3://bucket", "AmazonS3(bucket)", ""),
            ("gs://bucket/prefix", "GoogleCloudStorage(bucket)", "prefix"),
            (
                "file:///a/directory",
                "LocalFileSystem(file:///)",
                "a/directory",
            ),
        ] {
            let (opened, path) = open(&url.parse().expect("a URL"))?;
            assert_eq!((&*opened.to_string(), path.as_ref()), (store, prefix));
        }
        Ok(())
    }
}
