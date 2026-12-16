use std::hash::Hash;

use bytes::{Bytes, BytesMut};

use crate::error::RpcError;
use crate::generated::view::{
	Header, HeaderBody, HeaderBodyRequest, HeaderBodyResponse, ResponseStatus, RpcFailure,
	ThrownError, header,
};
use crate::generated::{
	HeaderBodyRequestRid, HeaderBodyRequestStreamCredits, HeaderBodyRequestTarget,
	HeaderBodyRequestTrackPromise, PromiseRef,
};
use crate::link::PEER;
use crate::outbox::{Lane, flow_of};
use crate::peer::CallTarget;
use crate::{AddressT, decode_body, pds};

#[derive(Debug)]
pub struct OutgoingMessage<Address> {
	pub(crate) to: Address,
	pub(crate) message: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RequestId(pub u64);

const UNSTAMPED: [u8; 2] = PEER.to_be_bytes();

fn envelope(value: &Header<'_>) -> Bytes {
	let mut output = pds::Output::new();
	header::serialize(value, &mut output).expect("envelope should be encodable");
	output.into_inner().into()
}

pub(crate) fn request<A: AddressT>(
	receiver: &A,
	target: &CallTarget,
	method: u32,
	rid: Option<&RequestId>,
	stream_credits: Option<u32>,
	track_promise: bool,
	body: &[u8],
) -> OutgoingMessage<A> {
	let target = match target {
		CallTarget::Service(service) => HeaderBodyRequestTarget::Service(*service),
		CallTarget::Cap(id) => HeaderBodyRequestTarget::Cap(id.0),
		CallTarget::Promise { rid, path } => HeaderBodyRequestTarget::Promise(PromiseRef {
			rid: rid.0,
			path: path.clone(),
		}),
	};
	let rid = match rid {
		Some(r) => HeaderBodyRequestRid::Some(r.0),
		None => HeaderBodyRequestRid::None,
	};
	let stream_credits = match stream_credits {
		Some(c) => HeaderBodyRequestStreamCredits::Some(c),
		None => HeaderBodyRequestStreamCredits::None,
	};
	let track_promise = if track_promise {
		HeaderBodyRequestTrackPromise::Yes
	} else {
		HeaderBodyRequestTrackPromise::No
	};
	OutgoingMessage {
		to: receiver.clone(),
		message: envelope(&Header {
			body: HeaderBody::Request(HeaderBodyRequest {
				sender: &UNSTAMPED,
				receiver: &UNSTAMPED,
				target,
				method,
				rid,
				stream_credits,
				track_promise,
				body,
			}),
		}),
	}
}

pub(crate) fn response<A: AddressT>(
	rid: &RequestId,
	to: &A,
	status: &ResponseStatus<'_>,
) -> OutgoingMessage<A> {
	OutgoingMessage {
		to: to.clone(),
		message: envelope(&Header {
			body: HeaderBody::Response(HeaderBodyResponse {
				rid: rid.0,
				from: &UNSTAMPED,
				to: &UNSTAMPED,
				status: status.clone(),
			}),
		}),
	}
}

pub(crate) fn response_ok<A: AddressT>(rid: &RequestId, to: &A, body: &[u8]) -> OutgoingMessage<A> {
	response(rid, to, &ResponseStatus::Ok(body))
}

pub(crate) fn response_thrown<A: AddressT>(
	rid: &RequestId,
	to: &A,
	id: u32,
	name: &str,
	message: &str,
	body: &[u8],
) -> OutgoingMessage<A> {
	response(
		rid,
		to,
		&ResponseStatus::Thrown(ThrownError {
			id,
			name,
			message,
			body,
		}),
	)
}

pub(crate) fn response_failed<A: AddressT>(
	rid: &RequestId,
	to: &A,
	failure: &RpcFailure<'_>,
) -> OutgoingMessage<A> {
	response(rid, to, &ResponseStatus::Failed(failure.clone()))
}

pub(crate) fn response_item<A: AddressT>(
	rid: &RequestId,
	to: &A,
	body: &[u8],
) -> OutgoingMessage<A> {
	response(rid, to, &ResponseStatus::Item(body))
}

pub(crate) fn response_stream_end<A: AddressT>(rid: &RequestId, to: &A) -> OutgoingMessage<A> {
	response(rid, to, &ResponseStatus::StreamEnd)
}

pub(crate) fn response_stream_thrown<A: AddressT>(
	rid: &RequestId,
	to: &A,
	id: u32,
	name: &str,
	message: &str,
	body: &[u8],
) -> OutgoingMessage<A> {
	response(
		rid,
		to,
		&ResponseStatus::StreamThrown(ThrownError {
			id,
			name,
			message,
			body,
		}),
	)
}

pub(crate) fn response_stream_failed<A: AddressT>(
	rid: &RequestId,
	to: &A,
	failure: &RpcFailure<'_>,
) -> OutgoingMessage<A> {
	response(rid, to, &ResponseStatus::StreamFailed(failure.clone()))
}

pub(crate) fn failure_to_rpc_error(failure: &RpcFailure<'_>) -> RpcError {
	match failure {
		RpcFailure::UnknownService => RpcError::UnknownService,
		RpcFailure::UnknownMethod => RpcError::UnknownMethod,
		RpcFailure::BadRequest(msg) => RpcError::BadRequest((*msg).to_owned()),
		RpcFailure::Cancelled => RpcError::Cancelled,
		RpcFailure::Internal(msg) => RpcError::Internal((*msg).to_owned()),
		RpcFailure::NotStreaming => RpcError::NotStreaming,
		RpcFailure::Protocol(msg) => RpcError::Protocol((*msg).to_owned()),
		RpcFailure::UnknownCapability => RpcError::UnknownCapability,
		RpcFailure::BrokenPromise(msg) => RpcError::BrokenPromise((*msg).to_owned()),
	}
}

pub(crate) fn response_lane(
	from: &impl Hash,
	to: &impl Hash,
	rid: u64,
	status: &ResponseStatus<'_>,
) -> Lane {
	match status {
		ResponseStatus::Ok(_) | ResponseStatus::Thrown(_) | ResponseStatus::Failed(_) => {
			Lane::Control
		}
		ResponseStatus::Item(_)
		| ResponseStatus::StreamEnd
		| ResponseStatus::StreamThrown(_)
		| ResponseStatus::StreamFailed(_) => Lane::Bulk(flow_of((from, to, rid))),
	}
}

pub(crate) fn stream_lane(from: &impl Hash, to: &impl Hash, rid: &RequestId) -> Lane {
	Lane::Bulk(flow_of((from, to, rid.0)))
}

pub(crate) fn decode(message: &[u8]) -> pds::Result<HeaderBody<'_>> {
	decode_body(message, |input| header::deserialize(input)).map(|h| h.body)
}

pub(crate) fn indexes(header: &HeaderBody<'_>) -> (u16, u16) {
	let (sender, receiver) = match header {
		HeaderBody::Request(request) => (request.sender, request.receiver),
		HeaderBody::Response(response) => (response.from, response.to),
	};
	(u16::from_be_bytes(*sender), u16::from_be_bytes(*receiver))
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Slots {
	sender: usize,
	receiver: usize,
}

pub(crate) fn slots(message: &[u8]) -> pds::Result<Slots> {
	let (sender, receiver) = match decode(message)? {
		HeaderBody::Request(request) => (request.sender, request.receiver),
		HeaderBody::Response(response) => (response.from, response.to),
	};
	let base = message.as_ptr() as usize;
	Ok(Slots {
		sender: sender.as_ptr() as usize - base,
		receiver: receiver.as_ptr() as usize - base,
	})
}

pub(crate) fn stamp(message: Bytes, slots: Slots, sender: u16, receiver: u16) -> Bytes {
	let mut message = message
		.try_into_mut()
		.unwrap_or_else(|shared| BytesMut::from(&shared[..]));
	message[slots.sender..slots.sender + 2].copy_from_slice(&sender.to_be_bytes());
	message[slots.receiver..slots.receiver + 2].copy_from_slice(&receiver.to_be_bytes());
	message.freeze()
}
