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

//! GetPart: the bytes of one part of a multipart upload that is still in progress.

use super::upload_part::lookup_recorded_part_upload;
use super::*;
use crate::app::RequestEnvelope;
use crate::app::dto_values;
use crate::app::object::push_payload;
use crate::app::object::shared::byte_range_to_http_range_spec;
use futures::{FutureExt as _, future::BoxFuture};
use rustfs_gateway_stream::ByteStream;
use rustfs_gateway_types::{RangeParse, dto as gateway_dto, resolve_upload_async};
use tokio::io::AsyncRead;
use tokio_util::io::ReaderStream;

const NO_SUCH_PART: &str = "NoSuchPart";
const NO_SUCH_PART_MESSAGE: &str = "The specified part does not exist.";
const TRANSFORMED_UPLOAD_MESSAGE: &str = "GetPart does not yet support multipart uploads stored compressed or encrypted.";

/// What the store read for one part, as the answer needs it.
struct PartRead {
    stream: Box<dyn AsyncRead + Unpin + Send + Sync>,
    etag: Option<String>,
    part_size: usize,
    checksums: Option<HashMap<String, String>>,
    offset: usize,
    length: i64,
}

impl DefaultMultipartUsecase {
    /// GetPart: streams one part of an in-progress upload, or a byte range within it.
    ///
    /// A `Range` that is not one byte range is ignored, as GetObject ignores it; a ranged answer
    /// carries `Content-Range` against the part's size.
    ///
    /// # Errors
    ///
    /// `NoSuchUpload` for an upload id that is unknown, finished or owned by another bucket or
    /// key; `NoSuchPart` for a part never uploaded; `InvalidRange` for a range the part cannot
    /// satisfy; `NotImplemented` for a compressed or encrypted upload; `InternalError` when the
    /// store is not initialized or the bucket generation captured at authorization does not
    /// match; otherwise the store's error.
    pub fn execute_get_part<'a>(
        &'a self,
        envelope: RequestEnvelope,
        input: gateway_dto::GetPartInput,
    ) -> BoxFuture<'a, S3Result<gateway_dto::GetPartOutput>> {
        async move {
            reject_presigned_multipart_max_total_object_size_for_other_operation(
                envelope.headers(),
                envelope.uri().query(),
                envelope.verified_sigv4().is_some(),
            )?;
            reject_presigned_put_max_content_length_for_other_operation(
                envelope.headers(),
                envelope.uri().query(),
                envelope.verified_presigned().is_some(),
            )?;
            let (bucket, key) = (input.bucket.as_str(), input.key.as_str());
            let mut opts = ObjectOptions::default();
            apply_bucket_generation_guard(&envelope, bucket, &mut opts)?;
            let range = input
                .range
                .as_ref()
                .and_then(|range| match RangeParse::parse(range.as_str()) {
                    RangeParse::One(range) => Some(range),
                    _ => None,
                })
                .map(byte_range_to_http_range_spec)
                .transpose()?;
            let part_number = usize::try_from(input.part_number)
                .map_err(|_| s3_error!(InvalidArgument, "Part number must be an integer between 1 and 10000, inclusive"))?;
            let Some(store) = self.object_store() else {
                return Err(s3_error!(InternalError, "Not init"));
            };

            let lookup_store = &store;
            let lookup_opts = &opts;
            let (id, upload) = resolve_upload_async(&input.upload_id, &input.bucket, &input.key, |id| async move {
                lookup_recorded_part_upload(lookup_store, bucket, key, id, lookup_opts).await
            })
            .await?
            .map_err(|rejection| S3Error::with_message(S3ErrorCode::NoSuchUpload, rejection.reason()))?;
            if stored_transformed(&upload.info.user_defined) {
                return Err(S3Error::with_message(S3ErrorCode::NotImplemented, TRANSFORMED_UPLOAD_MESSAGE));
            }

            let ranged = range.is_some();
            let read = store
                .get_object_part(bucket, key, id.id(), part_number, range, &opts)
                .await
                .map_err(get_part_error)?;
            let read = PartRead {
                stream: read.stream,
                etag: read.part.etag,
                part_size: read.part.size,
                checksums: read.part.checksums,
                offset: read.offset,
                length: read.length,
            };
            get_part_output(read, ranged, input.checksum_mode.as_ref() == Some(&gateway_dto::ChecksumMode::ENABLED))
        }
        .boxed()
    }
}

fn stored_transformed(user_defined: &HashMap<String, String>) -> bool {
    contains_key_str(user_defined, rustfs_utils::http::SUFFIX_COMPRESSION)
        || user_defined
            .keys()
            .any(|key| rustfs_utils::http::is_object_encryption_marker(key))
}

fn get_part_error(err: StorageError) -> S3Error {
    if matches!(err, StorageError::InvalidPart(..)) {
        let mut error = S3Error::with_message(S3ErrorCode::Custom(NO_SUCH_PART.into()), NO_SUCH_PART_MESSAGE);
        error.set_status_code(http::StatusCode::NOT_FOUND);
        return error;
    }
    multipart_upload_api_error(err)
}

/// The GetPart answer for one part read. Checksums are the whole part's, so a ranged answer and
/// a request without `ChecksumMode: ENABLED` carry none.
fn get_part_output(read: PartRead, ranged: bool, checksum_mode_enabled: bool) -> S3Result<gateway_dto::GetPartOutput> {
    let invalid = || s3_error!(InternalError, "a part read is outside the GetPart response range");
    let length = u64::try_from(read.length).map_err(|_| invalid())?;
    let offset = u64::try_from(read.offset).map_err(|_| invalid())?;
    let content_range = ranged.then(|| {
        let last = offset.saturating_add(length).saturating_sub(1);
        format!("bytes {offset}-{last}/{}", read.part_size)
    });
    let checksums = (checksum_mode_enabled && !ranged)
        .then_some(read.checksums)
        .flatten()
        .unwrap_or_default();
    let checksum = |algorithm: &str| checksums.get(algorithm).cloned();
    let body = ByteStream::new(push_payload(ReaderStream::new(read.stream)))
        .map_err(|_| s3_error!(InternalError, "Invalid GetPart body capabilities"))?;
    Ok(gateway_dto::GetPartOutput {
        body: Some(body),
        accept_ranges: Some("bytes".to_owned()),
        content_length: Some(read.length),
        e_tag: read.etag.as_deref().map(dto_values::stored_etag),
        multipart_upload_status: Some(gateway_dto::MultipartUploadStatus::IN_PROGRESS),
        content_range,
        checksum_crc32: checksum("CRC32"),
        checksum_crc32c: checksum("CRC32C"),
        checksum_crc64nvme: checksum("CRC64NVME"),
        checksum_sha1: checksum("SHA1"),
        checksum_sha256: checksum("SHA256"),
        checksum_sha512: checksum("SHA512"),
        checksum_md5: checksum("MD5"),
        checksum_xxhash64: checksum("XXHASH64"),
        checksum_xxhash3: checksum("XXHASH3"),
        checksum_xxhash128: checksum("XXHASH128"),
        ..Default::default()
    })
}

#[cfg(test)]
#[path = "get_part_tests.rs"]
mod tests;
