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

use super::{dto, get_part_status};
use rustfs_gateway::{Limits, MetaView, OperationCodec, TargetKind, WireRequest};

fn encode(output: dto::GetPartOutput) -> rustfs_gateway::EncodedResponse {
    let request = http::Request::get("http://localhost/bucket-a/obj-a?partNumber=1&uploadId=upload-a")
        .header(http::header::HOST, "localhost")
        .body(bytes::Bytes::new())
        .expect("fixture request");
    let wire = WireRequest::accept(request, &Limits::default()).expect("acceptable fixture request");
    let view = MetaView::of(&wire, TargetKind::Object).expect("object view");
    let status = get_part_status(&output);
    dto::GetPart::encode(output, &view, status).expect("GetPart should encode")
}

#[test]
fn a_whole_part_is_200_and_a_ranged_part_is_206_with_its_content_range() {
    let whole = encode(dto::GetPartOutput {
        content_length: Some(20),
        multipart_upload_status: Some(dto::MultipartUploadStatus::IN_PROGRESS),
        ..Default::default()
    });
    assert_eq!(whole.status, http::StatusCode::OK);
    assert_eq!(whole.headers["x-amz-multipart-upload-status"], "IN_PROGRESS");
    assert!(whole.headers.get(http::header::CONTENT_RANGE).is_none());

    let ranged = encode(dto::GetPartOutput {
        content_length: Some(4),
        content_range: Some("bytes 2-5/20".to_owned()),
        ..Default::default()
    });
    assert_eq!(ranged.status, http::StatusCode::PARTIAL_CONTENT);
    assert_eq!(ranged.headers[http::header::CONTENT_RANGE], "bytes 2-5/20");
}
