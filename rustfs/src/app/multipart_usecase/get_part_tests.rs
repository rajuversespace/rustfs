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

//! GetPart execution against real multipart storage and the native claim exchange.

use super::super::test_support::{Method, owned_envelope};
use super::*;
use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient, shared_gating_ecstore};
use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
use rustfs_gateway_stream::{PayloadRead, PayloadStream as _};
use rustfs_gateway_types::{BucketName, ObjectKey, RangeSpec, UploadIdClaim};

fn input(bucket: &str, key: &str, upload_id: &str, part_number: i32, range: Option<&str>) -> gateway_dto::GetPartInput {
    gateway_dto::GetPartInput {
        bucket: BucketName::new(bucket).expect("fixture bucket"),
        key: ObjectKey::new(key).expect("fixture key"),
        upload_id: UploadIdClaim::from_wire(upload_id),
        part_number,
        range: range.map(RangeSpec::new),
        ..Default::default()
    }
}

async fn drain(mut body: rustfs_gateway_stream::ByteStream) -> Vec<u8> {
    let mut bytes = Vec::new();
    loop {
        match std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_read(cx))
            .await
            .expect("the part body should read to the end")
        {
            PayloadRead::Chunk(chunk) => bytes.extend_from_slice(&chunk),
            PayloadRead::Eof { .. } => return bytes,
        }
    }
}

fn code(result: &S3Result<gateway_dto::GetPartOutput>) -> Option<(&str, Option<http::StatusCode>)> {
    result
        .as_ref()
        .err()
        .map(|error| (error.code().as_str(), error.status_code().or_else(|| error.code().status_code())))
}

#[test]
#[serial_test::serial]
fn get_part_serves_whole_and_ranged_parts_and_refuses_what_it_cannot_serve() {
    run_large_stack_test("get-part", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-{}", Uuid::new_v4().simple());
        let key = "fixture/part";
        let opts = ObjectOptions::default();
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create a fixture bucket");
        let upload = store
            .new_multipart_upload(&bucket, key, &opts)
            .await
            .expect("create an active session");
        let id = upload.upload_id.as_str();
        let payload = b"0123456789abcdefghij".to_vec();
        let mut reader = PutObjReader::from_vec(payload.clone());
        let part = store
            .put_object_part(&bucket, key, id, 2, &mut reader, &opts)
            .await
            .expect("stage part 2");
        let etag = part.etag.expect("a staged part has an etag");
        let get = |input| usecase.execute_get_part(owned_envelope(Method::GET), input);

        let whole = get(input(&bucket, key, id, 2, None)).await.expect("part 2 is readable");
        assert_eq!(whole.content_length, Some(20));
        assert_eq!(whole.content_range, None);
        assert_eq!(whole.e_tag.as_ref().map(|tag| tag.opaque_tag()), Some(etag.as_str()));
        assert_eq!(whole.multipart_upload_status, Some(gateway_dto::MultipartUploadStatus::IN_PROGRESS));
        assert_eq!(whole.accept_ranges.as_deref(), Some("bytes"));
        assert_eq!(drain(whole.body.expect("a part read has a body")).await, payload);

        for (range, expected_range, start, end) in [
            ("bytes=2-5", "bytes 2-5/20", 2, 6),
            ("bytes=15-", "bytes 15-19/20", 15, 20),
            ("bytes=-3", "bytes 17-19/20", 17, 20),
            ("bytes=10-99", "bytes 10-19/20", 10, 20),
        ] {
            let ranged = get(input(&bucket, key, id, 2, Some(range)))
                .await
                .expect("a satisfiable range");
            assert_eq!(ranged.content_range.as_deref(), Some(expected_range), "{range}");
            assert_eq!(ranged.content_length, Some(i64::try_from(end - start).expect("fits i64")), "{range}");
            assert_eq!(
                drain(ranged.body.expect("a ranged read has a body")).await,
                payload[start..end],
                "{range}"
            );
        }

        let not_found = Some(http::StatusCode::NOT_FOUND);
        assert_eq!(code(&get(input(&bucket, key, id, 1, None)).await), Some(("NoSuchPart", not_found)));
        assert_eq!(
            code(&get(input(&bucket, key, id, 2, Some("bytes=20-"))).await),
            Some(("InvalidRange", Some(http::StatusCode::RANGE_NOT_SATISFIABLE)))
        );
        assert_eq!(
            code(&get(input(&bucket, "fixture/other", id, 2, None)).await),
            Some(("NoSuchUpload", not_found))
        );
        assert_eq!(
            code(&get(input(&bucket, key, "no-such-upload", 2, None)).await),
            Some(("NoSuchUpload", not_found))
        );

        store
            .abort_multipart_upload(&bucket, key, id, &opts)
            .await
            .expect("abort the session");
        assert_eq!(code(&get(input(&bucket, key, id, 2, None)).await), Some(("NoSuchUpload", not_found)));

        let mut compressed = ObjectOptions::default();
        insert_str(&mut compressed.user_defined, rustfs_utils::http::SUFFIX_COMPRESSION, "S2".to_owned());
        let transformed = store
            .new_multipart_upload(&bucket, key, &compressed)
            .await
            .expect("create a compressed session");
        let refusal = get(input(&bucket, key, &transformed.upload_id, 1, None))
            .await
            .expect_err("a compressed upload's stored bytes are not served");
        assert_eq!(refusal.code(), &S3ErrorCode::NotImplemented);
        assert_eq!(refusal.message(), Some(TRANSFORMED_UPLOAD_MESSAGE));
    });
}

#[test]
fn get_part_reports_a_missing_part_as_no_such_part_and_keeps_other_storage_errors() {
    let missing = get_part_error(StorageError::InvalidPart(3, "bucket".into(), "key".into()));
    assert_eq!(missing.code().as_str(), "NoSuchPart");
    assert_eq!(missing.status_code(), Some(http::StatusCode::NOT_FOUND));

    let gone = get_part_error(StorageError::InvalidUploadID("bucket".into(), "key".into(), "id".into()));
    assert_eq!(gone.code(), &S3ErrorCode::NoSuchUpload);
    let range = get_part_error(StorageError::InvalidRangeSpec("unsatisfiable".into()));
    assert_eq!(range.code(), &S3ErrorCode::InvalidRange);
}

#[tokio::test]
async fn get_part_output_echoes_checksums_only_for_a_whole_part_with_checksum_mode() {
    let read = |offset| PartRead {
        stream: Box::new(std::io::Cursor::new(b"abcd".to_vec())),
        etag: Some("etag-1".to_owned()),
        part_size: 10,
        checksums: Some(HashMap::from([("CRC32".to_owned(), "crc".to_owned())])),
        offset,
        length: 4,
    };
    let whole = get_part_output(read(0), false, true).expect("whole part");
    assert_eq!(whole.checksum_crc32.as_deref(), Some("crc"));
    assert_eq!(drain(whole.body.expect("body")).await, b"abcd");
    assert_eq!(get_part_output(read(0), false, false).expect("whole part").checksum_crc32, None);
    let ranged = get_part_output(read(6), true, true).expect("ranged part");
    assert_eq!(ranged.checksum_crc32, None);
    assert_eq!(ranged.content_range.as_deref(), Some("bytes 6-9/10"));
}
