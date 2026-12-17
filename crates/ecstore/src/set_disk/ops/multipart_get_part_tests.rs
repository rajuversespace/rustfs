// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use crate::error::is_err_invalid_upload_id;
use crate::set_disk::ops::object::hermetic_set_disks_support::{
    hermetic_set_disks_isolated as hermetic_set_disks, hermetic_set_disks_with_lockers,
};
use rustfs_lock::{LockClient, client::local::LocalClient};

struct StagedUpload {
    _roots: Vec<tempfile::TempDir>,
    set: Arc<SetDisks>,
    upload_id: String,
    etags: Vec<String>,
}

const BUCKET: &str = "get-part-bucket";
const OBJECT: &str = "dir/object";

/// Bytes that differ at every offset of a part, so a misplaced range cannot read back equal.
fn payload(part_number: usize, len: usize) -> Vec<u8> {
    (0..len).map(|index| ((index * 31 + part_number * 7) % 251) as u8).collect()
}

async fn stage(parts: &[(usize, usize)], create_opts: ObjectOptions) -> StagedUpload {
    stage_on(hermetic_set_disks(4).await, parts, create_opts).await
}

async fn stage_on(
    (roots, disks, set): (Vec<tempfile::TempDir>, Vec<DiskStore>, Arc<SetDisks>),
    parts: &[(usize, usize)],
    create_opts: ObjectOptions,
) -> StagedUpload {
    for disk in &disks {
        disk.make_volume(BUCKET).await.expect("bucket volume should be created");
    }
    let upload = set
        .new_multipart_upload(BUCKET, OBJECT, &create_opts)
        .await
        .expect("multipart upload should be created");
    let mut etags = Vec::new();
    for &(number, len) in parts {
        let content = payload(number, len);
        let size = i64::try_from(content.len()).expect("test part size fits i64");
        let mut reader = PutObjReader::new(
            HashReader::from_stream(Cursor::new(content), size, size, None, None, false).expect("hash reader should be built"),
        );
        let part = set
            .put_object_part(BUCKET, OBJECT, &upload.upload_id, number, &mut reader, &ObjectOptions::default())
            .await
            .expect("uploading the part should succeed");
        etags.push(part.etag.expect("an uploaded part has an etag"));
    }
    StagedUpload {
        _roots: roots,
        set,
        upload_id: upload.upload_id,
        etags,
    }
}

async fn read_part(
    staged: &StagedUpload,
    part_number: usize,
    range: Option<HTTPRangeSpec>,
) -> Result<(GetObjectPartReader, Vec<u8>)> {
    let mut reader = staged
        .set
        .get_object_part(BUCKET, OBJECT, &staged.upload_id, part_number, range, &ObjectOptions::default())
        .await?;
    let mut body = Vec::new();
    reader
        .stream
        .read_to_end(&mut body)
        .await
        .expect("a returned part stream should read to the end");
    Ok((reader, body))
}

/// `bytes=start-end`, or `bytes=start-` without an end.
fn bytes(start: usize, end: Option<usize>) -> Option<HTTPRangeSpec> {
    let offset = |value: usize| i64::try_from(value).expect("test offsets fit i64");
    Some(HTTPRangeSpec {
        is_suffix_length: false,
        start: offset(start),
        end: end.map_or(-1, offset),
    })
}

#[tokio::test]
async fn get_object_part_streams_the_whole_part_and_byte_ranges_within_it() {
    let first_len = 3 * 1024 * 1024 + 17;
    let staged = stage(&[(1, first_len), (2, 4096)], ObjectOptions::default()).await;
    let first = payload(1, first_len);

    let (whole, body) = read_part(&staged, 1, None).await.expect("part 1 should be readable");
    assert_eq!(body, first);
    assert_eq!((whole.offset, whole.length), (0, i64::try_from(first_len).expect("fits i64")));
    assert_eq!(whole.part.part_num, 1);
    assert_eq!(whole.part.size, first_len);
    assert_eq!(whole.part.etag.as_deref(), Some(staged.etags[0].as_str()));

    let (second, body) = read_part(&staged, 2, None).await.expect("part 2 should be readable");
    assert_eq!(body, payload(2, 4096));
    assert_eq!(second.part.etag.as_deref(), Some(staged.etags[1].as_str()));

    let block_edge = 1024 * 1024;
    let cases: [(Option<HTTPRangeSpec>, usize, usize); 5] = [
        (bytes(10, Some(99)), 10, 90),
        (bytes(block_edge - 5, Some(block_edge + 5)), block_edge - 5, 11),
        (bytes(first_len - 3, None), first_len - 3, 3),
        (bytes(5, Some(first_len * 2)), 5, first_len - 5),
        (
            Some(HTTPRangeSpec {
                is_suffix_length: true,
                start: 7,
                end: -1,
            }),
            first_len - 7,
            7,
        ),
    ];
    for (range, start, len) in cases {
        let (ranged, body) = read_part(&staged, 1, range)
            .await
            .expect("a satisfiable range should be readable");
        assert_eq!((ranged.offset, ranged.length), (start, i64::try_from(len).expect("fits i64")));
        assert_eq!(body, first[start..start + len]);
    }
}

#[tokio::test]
async fn get_object_part_refuses_a_part_never_uploaded() {
    let staged = stage(&[(1, 64), (3, 64)], ObjectOptions::default()).await;
    for missing in [2, 4, 10_000] {
        let err = read_part(&staged, missing, None)
            .await
            .err()
            .expect("a part never uploaded must not be readable");
        assert!(
            matches!(err, Error::InvalidPart(number, _, _) if number == missing),
            "part {missing}: {err:?}"
        );
    }
}

#[tokio::test]
async fn get_object_part_refuses_a_range_the_part_cannot_satisfy() {
    let staged = stage(&[(1, 100)], ObjectOptions::default()).await;
    for range in [bytes(100, Some(200)), bytes(100, None)] {
        let err = read_part(&staged, 1, range)
            .await
            .err()
            .expect("an unsatisfiable range must be refused");
        assert!(matches!(err, Error::InvalidRangeSpec(_)), "{err:?}");
    }
}

#[tokio::test]
async fn get_object_part_reports_no_upload_after_abort() {
    let staged = stage(&[(1, 64)], ObjectOptions::default()).await;
    staged
        .set
        .abort_multipart_upload(BUCKET, OBJECT, &staged.upload_id, &ObjectOptions::default())
        .await
        .expect("abort should succeed");
    let err = read_part(&staged, 1, None)
        .await
        .err()
        .expect("an aborted upload's part must not be readable");
    assert!(is_err_invalid_upload_id(&err), "{err:?}");
}

#[tokio::test]
async fn get_object_part_refuses_a_compressed_upload() {
    let mut create_opts = ObjectOptions::default();
    insert_str(&mut create_opts.user_defined, SUFFIX_COMPRESSION, "S2".to_string());
    let staged = stage(&[], create_opts).await;
    let err = staged
        .set
        .get_object_part(BUCKET, OBJECT, &staged.upload_id, 1, None, &ObjectOptions::default())
        .await
        .err()
        .expect("a compressed upload's stored bytes must not be served");
    assert!(matches!(err, Error::NotImplemented), "{err:?}");
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial]
async fn get_object_part_holds_the_upload_lock_until_the_stream_is_dropped() {
    let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
    let lockers: Vec<Arc<dyn LockClient>> = vec![Arc::new(LocalClient::with_manager(manager))];
    // Larger than the stream's buffer, so the unread stream keeps its producer, and the locks,
    // waiting.
    let staged = stage_on(
        hermetic_set_disks_with_lockers(4, 0, 2, lockers).await,
        &[(1, 3 * 1024 * 1024)],
        ObjectOptions::default(),
    )
    .await;
    let reader = staged
        .set
        .get_object_part(BUCKET, OBJECT, &staged.upload_id, 1, None, &ObjectOptions::default())
        .await
        .expect("part 1 should be readable");
    let abort_opts = ObjectOptions::default();
    let abort = staged
        .set
        .abort_multipart_upload(BUCKET, OBJECT, &staged.upload_id, &abort_opts);
    tokio::pin!(abort);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut abort).await.is_err(),
        "abort must wait while a part stream holds the upload read lock"
    );
    drop(reader);
    tokio::time::timeout(Duration::from_secs(30), abort)
        .await
        .expect("abort should proceed once the part stream is dropped")
        .expect("abort should succeed");
}
