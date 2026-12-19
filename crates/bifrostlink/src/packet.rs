use std::hash::Hash;

use bytes::{Bytes, BytesMut};

use crate::error::RpcError;
pub use crate::generated::RequestId;
use crate::generated::view::{
	Header, HeaderBody, HeaderBodyRequest, HeaderBodyResponse, ResponseStatus, RpcFailure,
	ThrownError, header,
};
use crate::generated::{
	BulkFlag, HeaderBodyRequestRid, HeaderBodyRequestTarget, PromiseRef, TrackPromise,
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
	bulk: bool,
	track_promise: TrackPromise,
	body: &[u8],
) -> OutgoingMessage<A> {
	let target = match target {
		CallTarget::Service(service) => HeaderBodyRequestTarget::Service(*service),
		CallTarget::Cap(id) => HeaderBodyRequestTarget::Cap(*id),
		CallTarget::Promise { rid, path } => HeaderBodyRequestTarget::Promise(PromiseRef {
			rid: rid.clone(),
			path: path.clone(),
		}),
	};
	let rid = match rid {
		Some(r) => HeaderBodyRequestRid::Some(r.clone()),
		None => HeaderBodyRequestRid::None,
	};
	let bulk = if bulk { BulkFlag::Yes } else { BulkFlag::No };
	OutgoingMessage {
		to: receiver.clone(),
		message: envelope(&Header {
			body: HeaderBody::Request(HeaderBodyRequest {
				sender: &UNSTAMPED,
				receiver: &UNSTAMPED,
				target,
				method,
				rid,
				bulk,
				track_promise,
				body,
			}),
		}),
	}
}

pub(crate) fn response<A: AddressT>(
	rid: &RequestId,
	to: &A,
	bulk: bool,
	status: &ResponseStatus<'_>,
) -> OutgoingMessage<A> {
	let bulk = if bulk { BulkFlag::Yes } else { BulkFlag::No };
	OutgoingMessage {
		to: to.clone(),
		message: envelope(&Header {
			body: HeaderBody::Response(HeaderBodyResponse {
				rid: rid.clone(),
				from: &UNSTAMPED,
				to: &UNSTAMPED,
				bulk,
				status: status.clone(),
			}),
		}),
	}
}

pub(crate) fn response_ok<A: AddressT>(
	rid: &RequestId,
	to: &A,
	bulk: bool,
	body: &[u8],
) -> OutgoingMessage<A> {
	response(rid, to, bulk, &ResponseStatus::Ok(body))
}

pub(crate) fn response_thrown<A: AddressT>(
	rid: &RequestId,
	to: &A,
	bulk: bool,
	id: u32,
	name: &str,
	message: &str,
	body: &[u8],
) -> OutgoingMessage<A> {
	response(
		rid,
		to,
		bulk,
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
	bulk: bool,
	failure: &RpcFailure<'_>,
) -> OutgoingMessage<A> {
	response(rid, to, bulk, &ResponseStatus::Failed(failure.clone()))
}

pub(crate) fn failure_to_rpc_error(failure: &RpcFailure<'_>) -> RpcError {
	match failure {
		RpcFailure::UnknownService => RpcError::UnknownService,
		RpcFailure::UnknownMethod => RpcError::UnknownMethod,
		RpcFailure::BadRequest(msg) => RpcError::BadRequest((*msg).to_owned()),
		RpcFailure::Cancelled => RpcError::Cancelled,
		RpcFailure::Internal(msg) => RpcError::Internal((*msg).to_owned()),
		RpcFailure::Protocol(msg) => RpcError::Protocol((*msg).to_owned()),
		RpcFailure::UnknownCapability => RpcError::UnknownCapability,
		RpcFailure::BrokenPromise(msg) => RpcError::BrokenPromise((*msg).to_owned()),
		RpcFailure::Revoked(msg) => RpcError::Revoked((*msg).to_owned()),
		RpcFailure::Lagged => RpcError::Lagged,
		RpcFailure::Expired => RpcError::Expired,
	}
}

pub(crate) fn bulk_lane(from: &impl Hash, to: &impl Hash, flow_key: impl Hash) -> Lane {
	Lane::Bulk(flow_of((from, to, flow_key)))
}

pub(crate) fn request_lane(
	from: &impl Hash,
	to: &impl Hash,
	target: &CallTarget,
	bulk: bool,
) -> Lane {
	if !bulk || matches!(target, CallTarget::Promise { .. }) {
		return Lane::Control;
	}
	match target {
		CallTarget::Service(svc) => bulk_lane(from, to, (0u8, *svc)),
		CallTarget::Cap(cap) => bulk_lane(from, to, (1u8, cap.0)),
		CallTarget::Promise { .. } => Lane::Control,
	}
}

pub(crate) fn response_lane(
	from: &impl Hash,
	to: &impl Hash,
	rid: u64,
	bulk: bool,
) -> Lane {
	if bulk {
		bulk_lane(from, to, (3u8, rid))
	} else {
		Lane::Control
	}
}

pub(crate) fn decode(message: &[u8]) -> pds::LinkResult<HeaderBody<'_>> {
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

pub(crate) fn slots(message: &[u8]) -> pds::LinkResult<Slots> {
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
