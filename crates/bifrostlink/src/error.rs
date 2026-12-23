use std::borrow::Cow;
use std::fmt;

use bytes::Bytes;
use thiserror::Error;

use crate::generated;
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
	/// The remote peer rejected the request payload as malformed.
	#[error("bad request: {0}")]
	BadRequest(String),
	/// An internal error occurred on the remote peer (e.g. handler panic or routing failure).
	#[error("remote internal error: {0}")]
	Internal(String),
	/// A BifrostLink protocol invariant was violated by the peer.
	#[error("protocol error: {0}")]
	Protocol(String),
	/// The capability was explicitly revoked by its server.
	#[error("capability revoked: {0}")]
	Revoked(String),
	/// A stream producer overflowed its bounded policy buffer (`lag` or `compact`).
	#[error("stream lagged")]
	Lagged,
	/// A resumable stream cursor or resumable capability expired on the server.
	#[error("expired")]
	Expired,
	/// Local serialization of the request failed.
	#[error("encode error: {0}")]
	Encode(#[source] pds::LinkError),
	/// Local deserialization of the response failed.
	#[error("decode error: {0}")]
	Decode(#[source] pds::LinkError),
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

/// Returned when attempting to send onto a closed [`crate::StreamSink`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("stream closed")]
pub struct StreamClosed;

/// Result of a non-blocking [`crate::StreamSink::push`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushResult {
	/// Item accepted (sent or placed into the policy buffer).
	Ok,
	/// For `block` streams, no credit is available right now (item was not queued).
	Full,
	/// The stream is closed or ended.
	Closed,
}

/// Returned by non-blocking [`crate::StreamSink::try_send`].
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
		encode: impl FnOnce(&T, &mut pds::Output) -> pds::LinkResult<()>,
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

	pub(crate) fn into_wire_error(self) -> generated::WireError {
		match self {
			HandlerError::Thrown {
				id,
				name,
				message,
				body,
			} => generated::WireError::Thrown(Box::new(generated::WireThrownError {
				id,
				name: name.into_owned(),
				message,
				body,
			})),
			HandlerError::BadRequest(msg) => {
				generated::WireError::Failure(generated::RpcFailure::BadRequest(msg))
			}
			HandlerError::Rpc(e) => rpc_error_to_wire_error(&e),
		}
	}

	pub(crate) fn to_wire_error(&self) -> generated::WireError {
		match self {
			HandlerError::Thrown {
				id,
				name,
				message,
				body,
			} => generated::WireError::Thrown(Box::new(generated::WireThrownError {
				id: *id,
				name: name.as_ref().to_owned(),
				message: message.clone(),
				body: body.clone(),
			})),
			HandlerError::BadRequest(msg) => {
				generated::WireError::Failure(generated::RpcFailure::BadRequest(msg.clone()))
			}
			HandlerError::Rpc(e) => rpc_error_to_wire_error(e),
		}
	}
}

impl From<RpcError> for HandlerError {
	fn from(e: RpcError) -> Self {
		Self::Rpc(e)
	}
}

pub(crate) fn rpc_error_to_wire_error(err: &RpcError) -> generated::WireError {
	match err {
		RpcError::UnknownService => {
			generated::WireError::Failure(generated::RpcFailure::UnknownService)
		}
		RpcError::UnknownMethod => {
			generated::WireError::Failure(generated::RpcFailure::UnknownMethod)
		}
		RpcError::UnknownCapability => {
			generated::WireError::Failure(generated::RpcFailure::UnknownCapability)
		}
		RpcError::BrokenPromise(m) => {
			generated::WireError::Failure(generated::RpcFailure::BrokenPromise(m.clone()))
		}
		RpcError::BadRequest(m) => {
			generated::WireError::Failure(generated::RpcFailure::BadRequest(m.clone()))
		}
		RpcError::Cancelled => generated::WireError::Failure(generated::RpcFailure::Cancelled),
		RpcError::Protocol(m) => {
			generated::WireError::Failure(generated::RpcFailure::Protocol(m.clone()))
		}
		RpcError::Revoked(m) => {
			generated::WireError::Failure(generated::RpcFailure::Revoked(m.clone()))
		}
		RpcError::Lagged => generated::WireError::Failure(generated::RpcFailure::Lagged),
		RpcError::Expired => generated::WireError::Failure(generated::RpcFailure::Expired),
		RpcError::UnknownError {
			id,
			name,
			message,
			body,
		} => generated::WireError::Thrown(Box::new(generated::WireThrownError {
			id: *id,
			name: name.clone(),
			message: message.clone(),
			body: body.to_vec(),
		})),
		RpcError::Disconnected => {
			generated::WireError::Failure(generated::RpcFailure::Internal(
				"peer disconnected".to_owned(),
			))
		}
		other => generated::WireError::Failure(generated::RpcFailure::Internal(other.to_string())),
	}
}

pub(crate) fn wire_failure_to_rpc_error(failure: &generated::RpcFailure) -> RpcError {
	match failure {
		generated::RpcFailure::UnknownService => RpcError::UnknownService,
		generated::RpcFailure::UnknownMethod => RpcError::UnknownMethod,
		generated::RpcFailure::BadRequest(m) => RpcError::BadRequest(m.clone()),
		generated::RpcFailure::Cancelled => RpcError::Cancelled,
		generated::RpcFailure::Internal(m) => RpcError::Internal(m.clone()),
		generated::RpcFailure::Protocol(m) => RpcError::Protocol(m.clone()),
		generated::RpcFailure::UnknownCapability => RpcError::UnknownCapability,
		generated::RpcFailure::BrokenPromise(m) => RpcError::BrokenPromise(m.clone()),
		generated::RpcFailure::Revoked(m) => RpcError::Revoked(m.clone()),
		generated::RpcFailure::Lagged => RpcError::Lagged,
		generated::RpcFailure::Expired => RpcError::Expired,
	}
}

pub(crate) fn wire_error_to_handler_error(err: generated::WireError) -> HandlerError {
	match err {
		generated::WireError::Failure(f) => HandlerError::Rpc(wire_failure_to_rpc_error(&f)),
		generated::WireError::Thrown(t) => HandlerError::Thrown {
			id: t.id,
			name: Cow::Owned(t.name),
			message: t.message,
			body: t.body,
		},
	}
}

pub(crate) fn wire_error_to_rpc_error(err: &generated::WireError) -> RpcError {
	match err {
		generated::WireError::Failure(f) => wire_failure_to_rpc_error(f),
		generated::WireError::Thrown(t) => RpcError::UnknownError {
			id: t.id,
			name: t.name.clone(),
			message: t.message.clone(),
			body: Bytes::copy_from_slice(&t.body),
		},
	}
}

pub(crate) fn wire_error_into_typed<E: From<RpcError>>(
	err: generated::WireError,
	decode_err: impl FnOnce(u32, String, String, Bytes) -> E,
) -> E {
	match err {
		generated::WireError::Failure(f) => wire_failure_to_rpc_error(&f).into(),
		generated::WireError::Thrown(t) => {
			decode_err(t.id, t.name, t.message, Bytes::from(t.body))
		}
	}
}

pub(crate) fn wire_error_broken(reason: impl Into<String>) -> generated::WireError {
	generated::WireError::Failure(generated::RpcFailure::BrokenPromise(reason.into()))
}

pub(crate) fn wire_error_revoked(reason: impl Into<String>) -> generated::WireError {
	generated::WireError::Failure(generated::RpcFailure::Revoked(reason.into()))
}

/// Internal helper used by generated `__from_thrown` implementations.
#[doc(hidden)]
pub fn decode_error<T>(
	body: &[u8],
	decode: impl FnOnce(&mut pds::BytesInput) -> pds::LinkResult<T>,
) -> Result<T, ()> {
	crate::decode_shared(&bytes::Bytes::copy_from_slice(body), decode).map_err(|_| ())
}
