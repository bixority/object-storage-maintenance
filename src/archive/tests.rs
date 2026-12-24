use super::*;
use futures_util::FutureExt;
use object_store::memory::InMemory;
use std::{collections::BTreeMap, io::Read};
use tokio::io::{AsyncReadExt, copy, duplex, sink};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn listed(store: &InMemory) -> Result<Vec<ObjectMeta>> {
    Ok(store.list(None).try_collect().await?)
}

/// Packs what was listed, and unpacks it again.
async fn pack_listed(
    store: &InMemory,
    listed: Vec<ObjectMeta>,
) -> io::Result<(Archived, BTreeMap<String, Vec<u8>>)> {
    let mut packed = Vec::new();
    let archived = pack(store, stream::iter(listed).map(Ok), &mut packed).await?;

    let mut entries = BTreeMap::new();
    for entry in tar::Archive::new(&*packed).entries()? {
        let mut entry = entry?;
        let mut content = Vec::new();
        entry.read_to_end(&mut content)?;
        entries.insert(entry.path()?.display().to_string(), content);
    }
    Ok((archived, entries))
}

#[tokio::test]
async fn packs_all_objects_with_their_content() -> Result {
    let bytes = |size: usize| -> Vec<u8> {
        let numbers = (0_u32..).map(|i| i.wrapping_mul(2_654_435_761).to_be_bytes()[0]);
        numbers.take(size).collect()
    };
    let mut objects = BTreeMap::from([
        ("directory/".repeat(30) + "long", b"long name".to_vec()),
        // Byte 100 of the path is inside of a letter, or after two dots.
        ("a".repeat(99) + "\u{17e}\u{17e}", b"letter".to_vec()),
        (format!("{}/..name", "b".repeat(97)), b"dots".to_vec()),
    ]);
    for size in [
        0,
        1,
        511,
        512,
        513,
        CHUNK_SIZE - 1,
        CHUNK_SIZE,
        CHUNK_SIZE + 1,
        3_000_000,
    ] {
        objects.insert(format!("size {size}"), bytes(size));
    }
    let store = InMemory::new();
    for (path, content) in &objects {
        let content = content.clone().into();
        store.put(&Path::parse(path)?, content).await?;
    }

    let (archived, entries) = pack_listed(&store, listed(&store).await?).await?;
    assert!(entries == objects, "the archive has other content");
    assert_eq!(archived.versions.len(), objects.len());
    Ok(())
}

#[tokio::test]
async fn small_objects_are_compressed_together() -> Result {
    let store = InMemory::new();
    for i in 0..1000 {
        let content = format!("{{\"user\": {i}, \"action\": \"login\", \"result\": \"ok\"}}");
        store
            .put(&format!("{i}.json").into(), content.into())
            .await?;
    }

    let mut xz = XzEncoder::with_quality(Vec::new(), Level::Fastest);
    pack(&store, store.list(None), &mut xz).await?;
    xz.shutdown().await?;

    // It is about 14 KB if the compression is flushed after each object.
    let size = xz.into_inner().len();
    assert!(size < 8_000, "{size} bytes");
    Ok(())
}

#[tokio::test]
async fn an_interrupt_gets_a_chance_when_nothing_has_to_wait() -> Result {
    let store = InMemory::new();
    store.put(&"object".into(), "content".into()).await?;
    let mut tar = Vec::new();

    let first_poll = pack(&store, store.list(None), &mut tar).now_or_never();
    assert!(first_poll.is_none());
    Ok(())
}

#[tokio::test]
async fn an_object_that_is_not_the_listed_one_is_left_out() -> Result {
    let large = vec![b'x'; 2 * CHUNK_SIZE];
    let store = InMemory::new();
    for path in ["deleted", "grown", "rewritten", "shrunk", "untouched"] {
        store.put(&path.into(), large.clone().into()).await?;
    }
    let listed = listed(&store).await?;
    store.delete(&"deleted".into()).await?;
    store
        .put(&"grown".into(), vec![b'y'; 3 * CHUNK_SIZE].into())
        .await?;
    store
        .put(&"rewritten".into(), vec![b'y'; 2 * CHUNK_SIZE].into())
        .await?;
    store.put(&"shrunk".into(), "y".into()).await?;

    let (archived, entries) = pack_listed(&store, listed).await?;
    assert_eq!(archived.versions.len(), 1);
    let expected = BTreeMap::from([("untouched".to_owned(), large)]);
    assert!(entries == expected, "the archive has other content");
    Ok(())
}

#[tokio::test]
async fn a_change_while_an_object_is_read_is_an_error() -> Result {
    let store = InMemory::new();
    // More than is read ahead.
    let size = 2 * PARALLEL_DOWNLOADS * CHUNK_SIZE;
    store.put(&"large".into(), vec![b'x'; size].into()).await?;

    let store = &store;
    let (mut tar, mut reader) = duplex(BLOCK_SIZE);
    let pack = async move { pack(store, store.list(None), &mut tar).await.map(|_| ()) };
    let change = async {
        reader.read_exact(&mut [0; BLOCK_SIZE]).await?;
        store.put(&"large".into(), vec![b'y'; size].into()).await?;
        copy(&mut reader, &mut sink()).await?;
        Result::Ok(())
    };
    let (packed, changed) = tokio::join!(pack, change);
    changed?;
    let error = packed.expect_err("an archive with two versions");
    assert!(error.to_string().contains("changed"), "{error}");
    Ok(())
}

#[test]
fn an_answer_is_compared_by_etag_or_else_by_time() {
    let object = |e_tag: Option<&str>, milliseconds, size| ObjectMeta {
        location: "object".into(),
        last_modified: DateTime::from_timestamp_millis(milliseconds).expect("a time"),
        size,
        e_tag: e_tag.map(str::to_owned),
        version: None,
    };
    let listed = object(Some("a"), 1500, 1);
    assert!(is_same(&object(Some("\"a\""), 9000, 1), &listed));
    assert!(!is_same(&object(Some("\"b\""), 1000, 1), &listed));
    assert!(!is_same(&object(Some("\"a\""), 1000, 2), &listed));
    assert!(is_same(&object(None, 1000, 1), &listed));
    assert!(!is_same(&object(None, 2000, 1), &listed));
}

#[tokio::test]
async fn deletes_only_what_is_in_the_archive() -> Result {
    let store = InMemory::new();
    for i in 0..2500 {
        store.put(&format!("in/{i}").into(), "old".into()).await?;
    }
    store.put(&"other".into(), "other".into()).await?;
    let (archived, _) = pack_listed(&store, listed(&store).await?).await?;
    store.put(&"in/7".into(), "new".into()).await?;
    store.put(&"in/later".into(), "new".into()).await?;

    delete(&store, &"in".into(), &archived).await?;

    let left = listed(&store).await?;
    let left: Vec<_> = left.iter().map(|object| object.location.as_ref()).collect();
    assert_eq!(left, ["in/7", "in/later", "other"]);
    Ok(())
}
