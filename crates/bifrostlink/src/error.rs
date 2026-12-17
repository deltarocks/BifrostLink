use std::borrow::Cow;
use std::fmt;
use std::io;

use bytes::Bytes;
use thiserror::Error;

use crate::pds;

/// Transport, protocol, or codec error returned by BifrostLink RPC calls.
#[derive(Debug, Error)]
pub enum RpcError {
	/// Peer is unreachable, disconnected, or the local RPC runtime stopped.
	#[error("peer disconnected")]
	Disconnected,
	/// The request was cancelled.
	#[error("request cancelled")]
	Cancelled,
	/// The remote peer does not serve this service ID.
	#[error("unknown service")]
	UnknownService,
	/// The remote peer does not serve this method ID on this service.
	#[error("unknown method")]
	UnknownMethod,
	/// The target capability ID is unknown, already released, or not owned by the caller.
	#[error("unknown capability")]
	UnknownCapability,
	/// A pipelined call failed because the upstream promise failed or did not yield a capability at the requested path.
	#[error("broken promise: {0}")]
	BrokenPromise(String),
	/// A streaming call was sent to a unary endpoint.
	#[error("method is not streaming")]
	NotStreaming,
	/// The remote peer rejected the request payload as malformed.
	#[error("bad request: {0}")]
	BadRequest(String),
	/// An internal error occurred on the remote peer (e.g. handler panic or routing failure).
	#[error("remote internal error: {0}")]
	Internal(String),
	/// A BifrostLink protocol invariant was violated by the peer.
	#[error("protocol error: {0}")]
	Protocol(String),
	/// Local serialization of the request failed.
	#[error("encode error: {0}")]
	Encode(#[source] pds::Error),
	/// Local deserialization of the response failed.
	#[error("decode error: {0}")]
	Decode(#[source] pds::Error),
	/// The remote peer threw a typed error whose ID is not known to this client's schema.
	#[error("unknown remote error {name} ({id:#010x}): {message}")]
	UnknownError {
		id: u32,
		name: String,
		message: String,
		body: Bytes,
	},
	/// The remote peer threw a known error ID, but its payload failed to decode.
	#[error("malformed remote error {name} ({id:#010x}): {message}")]
	MalformedError {
		id: u32,
		name: String,
		message: String,
	},
}

/// Error returned while reading items from an [`crate::InputStream`].
#[derive(Debug, Error)]
pub enum StreamError {
	/// Underlying pipe I/O failed.
	#[error("stream io error: {0}")]
	Io(#[from] io::Error),
	/// Failed to decode an item from the pipe.
	#[error("stream decode error: {0}")]
	Decode(#[source] pds::Error),
	/// Framing or protocol error on the stream pipe.
	#[error("stream protocol error: {0}")]
	Protocol(String),
	/// The sender explicitly aborted the stream with a reason.
	#[error("stream aborted: {0}")]
	Aborted(String),
	/// The pipe closed before an explicit end-of-stream marker was received.
	#[error("stream truncated before end-of-stream")]
	Truncated,
}

/// Returned when attempting to send onto a closed [`crate::ResponseSink`] or [`crate::StreamSender`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("stream closed")]
pub struct StreamClosed;

/// Returned by non-blocking [`crate::ResponseSink::try_send`] and [`crate::StreamSender::try_send`].
#[derive(Debug, PartialEq, Eq, Error)]
pub enum TrySendError<T> {
	/// No credits or buffer capacity currently available; the unsent item is returned.
	#[error("stream full")]
	Full(T),
	/// The stream has been closed by the receiver; the unsent item is returned.
	#[error("stream closed")]
	Closed(T),
}

/// Internal wire error representation produced by generated service error enums.
#[doc(hidden)]
#[derive(Debug)]
pub enum HandlerError {
	Thrown {
		id: u32,
		name: Cow<'static, str>,
		message: String,
		body: Vec<u8>,
	},
	BadRequest(String),
	Rpc(RpcError),
}

impl HandlerError {
	pub fn thrown<T: fmt::Display>(
		id: u32,
		name: &'static str,
		err: &T,
		encode: impl FnOnce(&T, &mut pds::Output) -> pds::Result<()>,
	) -> Self {
		let mut output = pds::Output::new();
		match encode(err, &mut output) {
			Ok(()) => Self::Thrown {
				id,
				name: Cow::Borrowed(name),
				message: err.to_string(),
				body: output.into_inner(),
			},
			Err(e) => Self::Rpc(RpcError::Encode(e)),
		}
	}
}

impl From<RpcError> for HandlerError {
	fn from(e: RpcError) -> Self {
		Self::Rpc(e)
	}
}

/// Internal helper used by generated `__from_thrown` implementations.
#[doc(hidden)]
pub fn decode_error<T>(
	body: &[u8],
	decode: impl FnOnce(&mut pds::BytesInput) -> pds::Result<T>,
) -> Result<T, ()> {
	crate::decode_shared(&bytes::Bytes::copy_from_slice(body), decode).map_err(|_| ())
}
