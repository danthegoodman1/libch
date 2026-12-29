//! The protocol between the libch crate and a worker: the messages of `proto/libch.proto`, and the frames
//! that carry them.
//!
//! A frame is a 4-byte little-endian length, then that many bytes. A request and a response are each one
//! frame holding a message. An insert's batch follows its request as frames of raw bytes, and a frame of
//! length zero ends it.
//!
//! The messages are the code `prost-build` generates from the protocol, kept in `proto/libch.v1.rs`, so a build
//! of the crate needs no `protoc`. A test in `libch-testkit` (`tests/proto.rs`) generates it again and fails when
//! the two differ.

use std::fmt;
use std::io::{self, Read, Write};

pub use prost::Message;

include!("proto/libch.v1.rs");

/// Shows the tenant without its key.
impl fmt::Debug for Tenant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tenant").field("inodedb_endpoint", &self.inodedb_endpoint).field("storage", &self.storage).finish_non_exhaustive()
    }
}

impl fmt::Debug for tenant::Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            tenant::Storage::S3(s3) => f.debug_tuple("S3").field(s3).finish(),
            tenant::Storage::BucketOnly(s3) => f.debug_tuple("BucketOnly").field(s3).finish(),
        }
    }
}

/// Shows the location without its credentials.
impl fmt::Debug for S3 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("region", &self.region)
            .field("url_style", &self.url_style())
            .finish_non_exhaustive()
    }
}

/// The size of a frame's length prefix.
pub const FRAME_HEADER: usize = 4;

/// The largest frame either side accepts. A length above it means the stream holds something other than
/// frames.
pub const MAX_FRAME: usize = 64 << 20;

/// The size of the data frames a batch is cut into.
pub const DATA_FRAME: usize = 1 << 20;

/// What a forking worker writes on its stdout after each child, where a frame's length would stand: a number no
/// frame's length can be. The child's wait status follows it, four bytes, least significant first.
pub const FORK_TRAILER: [u8; FRAME_HEADER] = [0xff; FRAME_HEADER];

/// What a forking worker writes on its stderr after each child: the record separator, which ends that child's
/// log.
pub const FORK_LOG_END: u8 = 0x1e;

/// A message as one frame.
pub fn message_frame(message: &impl Message) -> Vec<u8> {
    let length = message.encoded_len();
    let mut frame = Vec::with_capacity(FRAME_HEADER + length);
    frame.extend_from_slice(&(length as u32).to_le_bytes());
    message.encode(&mut frame).expect("a vector grows to hold the message");
    frame
}

/// Writes bytes as one frame.
pub fn write_frame(out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    out.write_all(&(bytes.len() as u32).to_le_bytes())?;
    out.write_all(bytes)
}

/// Reads one frame. `None` when the stream ends before a frame begins.
pub fn read_frame(input: &mut impl Read) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0u8; FRAME_HEADER];
    let mut filled = 0;
    while filled < FRAME_HEADER {
        match input.read(&mut header[filled..])? {
            0 if filled == 0 => return Ok(None),
            0 => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "the stream ends inside a frame's length")),
            read => filled += read,
        }
    }
    let length = frame_length(header)?;
    let mut bytes = vec![0u8; length];
    input.read_exact(&mut bytes)?;
    Ok(Some(bytes))
}

/// The length a frame's header gives, when it is one a frame may have.
pub fn frame_length(header: [u8; FRAME_HEADER]) -> io::Result<usize> {
    let length = u32::from_le_bytes(header) as usize;
    if length > MAX_FRAME {
        return Err(io::Error::new(io::ErrorKind::InvalidData, format!("a frame of {length} bytes is over the limit of {MAX_FRAME}")));
    }
    Ok(length)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_round_trips_through_a_frame() {
        let request = Request {
            tenant: Some(Tenant { inodedb_endpoint: "127.0.0.1:7170".into(), inodedb_key: "1.abc".into(), storage: None }),
            settings_xml: "<merge_tree/>".into(),
            operation: Some(request::Operation::Insert(Insert {
                table: Some(TableName { database: "d".into(), table: "events".into() }),
                format: "JSONEachRow".into(),
                token: "batch-1".into(),
                at_least_once: true,
            })),
        };
        let frame = message_frame(&request);
        assert_eq!(u32::from_le_bytes(frame[..4].try_into().unwrap()) as usize, frame.len() - 4);
        let read = read_frame(&mut frame.as_slice()).unwrap().unwrap();
        assert_eq!(Request::decode(read.as_slice()).unwrap(), request);
    }

    #[test]
    fn debug_output_of_a_request_hides_its_credentials() {
        let s3 = S3 { bucket: "acme".into(), access_key: "AKID".into(), secret_key: "hunter2".into(), session_token: "hunter3".into(), ..S3::default() };
        for storage in [tenant::Storage::S3(s3.clone()), tenant::Storage::BucketOnly(s3)] {
            let tenant = Tenant { inodedb_endpoint: "127.0.0.1:7170".into(), inodedb_key: "1.hunter1".into(), storage: Some(storage) };
            let shown = format!("{:?}", Request { tenant: Some(tenant), ..Request::default() });
            assert!(shown.contains("acme") && shown.contains("127.0.0.1:7170"), "{shown}");
            assert!(!["AKID", "hunter1", "hunter2", "hunter3"].iter().any(|secret| shown.contains(secret)), "{shown}");
        }
    }

    #[test]
    fn frames_follow_one_another_and_the_stream_ends_cleanly() {
        let mut stream = Vec::new();
        write_frame(&mut stream, b"first").unwrap();
        write_frame(&mut stream, b"").unwrap();
        write_frame(&mut stream, &[7u8; 70_000]).unwrap();
        let mut input = stream.as_slice();
        assert_eq!(read_frame(&mut input).unwrap().as_deref(), Some(&b"first"[..]));
        assert_eq!(read_frame(&mut input).unwrap().as_deref(), Some(&b""[..]));
        assert_eq!(read_frame(&mut input).unwrap().map(|frame| frame.len()), Some(70_000));
        assert_eq!(read_frame(&mut input).unwrap(), None);
    }

    #[test]
    fn a_stream_that_ends_inside_a_frame_is_an_error() {
        let mut stream = Vec::new();
        write_frame(&mut stream, b"whole frame").unwrap();
        for cut in [2, 4, 9] {
            let error = read_frame(&mut &stream[..cut]).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof, "cut at {cut}");
        }
    }

    #[test]
    fn a_length_over_the_limit_is_refused() {
        let header = ((MAX_FRAME + 1) as u32).to_le_bytes();
        assert_eq!(frame_length(header).unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert_eq!(frame_length((MAX_FRAME as u32).to_le_bytes()).unwrap(), MAX_FRAME);
        // Text where a frame belongs reads as an absurd length.
        assert!(read_frame(&mut &b"Code: 60. DB::Exception"[..]).is_err());
    }
}
