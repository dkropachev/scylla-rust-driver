//! CQL v4 frame header observations across the driver and proxy.

use scylla_cql::frame::{SerializedRequest, request::Options};
use scylla_proxy::FrameParams;

#[test]
fn options_uses_each_client_stream_without_changing_the_rest_of_the_frame() {
    // OPTIONS has no body. Reuse a frame so each assignment must replace both bytes.
    let mut frame = SerializedRequest::make(&Options, None, false).unwrap();
    for stream in (0..=i16::MAX).rev() {
        frame.set_stream(stream);
        let [high, low] = stream.to_be_bytes();
        assert_eq!(frame.get_data(), &[0x04, 0, high, low, 0x05, 0, 0, 0, 0]);
    }
}

#[test]
fn changing_direction_preserves_stream_and_flags() {
    for flags in 0..=u8::MAX {
        let request = FrameParams {
            version: 0x04,
            flags,
            stream: 0x1234,
        };
        let response = FrameParams {
            version: 0x84,
            ..request
        };
        for params in [request, response] {
            assert_eq!(params.for_request(), request);
            assert_eq!(params.for_response(), response);
            assert_eq!(params.is_compressed(), flags & 0x01 != 0);
        }
    }
}
