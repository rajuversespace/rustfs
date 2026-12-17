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

//! Reading one staged part of a multipart upload that is still in progress (S3 GetPart).
//!
//! Responsible for: resolving the part under the upload's locks and streaming its stored bytes,
//! optionally a byte range of them. NOT responsible for: proving the upload belongs to the
//! request's bucket and key (the caller resolves the upload id first), or reversing compression
//! and encryption, which this read refuses.

use super::*;
use crate::object_api::GetObjectPartReader;
use crate::set_disk::ops::object::LegacyDuplexProducerReader;
use crate::set_disk::read::GetObjectDownstreamWriter;
use crate::set_disk::{GET_CODEC_STREAMING_OBJECT_CLASS_PLAIN_SINGLE_PART, GET_OBJECT_PATH_LEGACY_DUPLEX};
use crate::storage_api_contracts::range::HTTPRangeSpec;
use tokio::io::AsyncWriteExt as _;

#[cfg(test)]
#[path = "multipart_get_part_tests.rs"]
mod tests;

impl SetDisks {
    /// Streams the stored bytes of part `part_number` of an in-progress upload.
    ///
    /// The upload read lock and the part's read lock are taken in the order `put_object_part`
    /// takes them, and move into the task that feeds the returned stream: abort, completion and a
    /// re-upload of this part wait until that task has handed over the last byte or the stream is
    /// dropped. Dropping the stream stops the read.
    ///
    /// # Errors
    ///
    /// `InvalidUploadID` for an absent, aborted or completed upload; `InvalidPart` when the part
    /// was never uploaded; `InvalidRangeSpec` for a range the part cannot satisfy;
    /// `NotImplemented` for a compressed or encrypted upload, whose stored bytes are not the
    /// bytes the client sent; `PartMissingOrCorrupt` for inconsistent part metadata; otherwise
    /// lock, quorum and I/O errors. A failure after the stream is returned surfaces as a read
    /// error on the stream.
    pub(crate) async fn get_object_part(
        &self,
        bucket: &str,
        object: &str,
        upload_id: &str,
        part_number: usize,
        range: Option<HTTPRangeSpec>,
        opts: &ObjectOptions,
    ) -> Result<GetObjectPartReader> {
        let upload_guard = self
            .acquire_multipart_upload_read_lock("get_object_part", bucket, object, upload_id, opts)
            .await?;
        let (mut fi, mut files) = self
            .check_upload_id_exists_with_opts(bucket, object, upload_id, false, opts)
            .await?;
        ensure_data_movement_upload_access(&fi, bucket, object, upload_id, opts)?;
        ensure_multipart_bucket_incarnation(&self.ctx, &fi, bucket, object, upload_id, opts.expected_bucket_incarnation_id)
            .await?;
        if fi.is_compressed() || should_persist_encryption_original_size(&fi.metadata) {
            return Err(Error::NotImplemented);
        }

        let upload_id_path = Self::validated_multipart_upload_path(bucket, object, upload_id, opts.data_movement)?;
        let part_guard = if opts.no_lock {
            None
        } else {
            let part_lock_path = format!("{upload_id_path}/part.{part_number}");
            Some(
                self.acquire_read_lock_diag("get_object_part", RUSTFS_META_MULTIPART_BUCKET, &part_lock_path)
                    .await?,
            )
        };

        let disks = self.get_disks_internal().await;
        let part_path = format!(
            "{}{}",
            path_join_buf(&[
                &upload_id_path,
                fi.data_dir.map(|v| v.to_string()).unwrap_or_default().as_str(),
            ]),
            SLASH_SEPARATOR
        );
        let part = Self::read_parts(&disks, &part_path, &[part_number], fi.read_quorum(self.default_read_quorum()))
            .await
            .map_err(|err| to_object_err(err.into(), vec![bucket, object, upload_id]))?
            .pop()
            .ok_or(Error::PartMissingOrCorrupt)?;
        if part.error.is_some() || part.etag.is_empty() {
            return Err(Error::InvalidPart(part_number, bucket.to_owned(), object.to_owned()));
        }
        if part.number != part_number || multipart_part_logical_size(part.size, part.actual_size, false).is_none() {
            return Err(Error::PartMissingOrCorrupt);
        }
        let part_size = i64::try_from(part.size).map_err(|_| Error::PartMissingOrCorrupt)?;
        let (offset, length) = match range {
            Some(range) => range.get_offset_length(part_size)?,
            None => (0, part_size),
        };
        ensure_multipart_bucket_lifecycle_lock_held(bucket, object, opts)?;

        let part_info = PartInfo {
            part_num: part.number,
            last_mod: part.mod_time,
            size: part.size,
            etag: Some(part.etag.clone()),
            actual_size: part.actual_size,
            checksums: part.checksums.clone(),
        };
        if length == 0 {
            return Ok(GetObjectPartReader {
                stream: Box::new(Cursor::new(Vec::new())),
                part: part_info,
                offset,
                length,
            });
        }

        // The staged part is read as a one-part object at the upload path, with the upload's
        // erasure geometry and the part's own size and integrity record.
        fi.size = part_size;
        fi.parts = vec![part];
        for file in files.iter_mut().filter(|file| file.data_dir == fi.data_dir) {
            file.size = fi.size;
            file.parts.clone_from(&fi.parts);
        }
        let erasure_cache = Arc::clone(&self.erasure_cache);
        let (set_index, pool_index) = (self.set_index, self.pool_index);
        let skip_verify_bitrot = opts.skip_verify_bitrot;
        let size_bucket = rustfs_io_metrics::get_object_size_bucket(part_size);
        let (read_half, write_half) = tokio::io::duplex(fi.erasure.block_size);
        let (terminal_tx, terminal_rx) = tokio::sync::oneshot::channel();
        let producer = async move {
            let _locks = (upload_guard, part_guard);
            let mut writer = GetObjectDownstreamWriter::new(write_half);
            // Read repair stays off: a heal queued here would target the multipart meta bucket.
            let mut result = Self::get_object_with_fileinfo(
                RUSTFS_META_MULTIPART_BUCKET,
                &upload_id_path,
                erasure_cache,
                offset,
                length,
                &mut writer,
                fi,
                files,
                &disks,
                set_index,
                pool_index,
                skip_verify_bitrot,
                true,
                false,
                false,
                GET_OBJECT_PATH_LEGACY_DUPLEX,
                GET_CODEC_STREAMING_OBJECT_CLASS_PLAIN_SINGLE_PART,
                size_bucket,
            )
            .await;
            if result.is_ok() {
                result = writer.shutdown().await.map_err(Error::from);
            }
            let _ = terminal_tx.send(result);
        };
        tokio::spawn(crate::cluster::rpc::with_captured_request_id(producer));

        Ok(GetObjectPartReader {
            stream: Box::new(LegacyDuplexProducerReader::new(read_half, terminal_rx)),
            part: part_info,
            offset,
            length,
        })
    }
}
