use crate::generated::bifrostlink::internal::{
	SERVICE_ID, add_forwarded, cancel_request, method, pipe_connected, pipe_failed,
	remove_forwarded, resource_dropped, update_forwarded,
};
use std::hash::Hash;

use bytes::Bytes;

use crate::generated::view;
use crate::outbox::{Flow, Lane, flow_of};
use crate::packet::{self, OutgoingMessage, RequestId};
use crate::pipe;
use crate::pipe::session::Frame;
use crate::resource::ResourceId;
use crate::route::Rtt;
use crate::{AddressT, decode_address, decode_body, encode_address, pds};

pub(crate) use crate::generated::bifrostlink::internal::{SERVICE_ID as ID, SERVICE_NAME as NAME};

fn message<A: AddressT, T>(
	to: &A,
	method: u64,
	value: &T,
	serialize: fn(&T, &mut pds::Output) -> pds::Result<()>,
) -> OutgoingMessage<A> {
	let mut output = pds::Output::new();
	serialize(value, &mut output).expect("internal message should be encodable");
	packet::request(to, SERVICE_ID, method, None, &output.into_inner())
}

pub(crate) fn add_forwarded<A: AddressT>(
	neighbor: &A,
	index: u16,
	to: &A,
	rtt: Rtt,
	path: &[A],
) -> OutgoingMessage<A> {
	let value = add_forwarded::Request {
		index,
		to: encode_address(to),
		rtt: rtt.0.into(),
		path: path.iter().map(encode_address).collect(),
	};
	message(
		neighbor,
		method::ADD_FORWARDED,
		&value,
		add_forwarded::request::serialize,
	)
}

pub(crate) fn update_forwarded<A: AddressT>(
	neighbor: &A,
	index: u16,
	rtt: Rtt,
	path: &[A],
) -> OutgoingMessage<A> {
	let value = update_forwarded::Request {
		index,
		rtt: rtt.0.into(),
		path: path.iter().map(encode_address).collect(),
	};
	message(
		neighbor,
		method::UPDATE_FORWARDED,
		&value,
		update_forwarded::request::serialize,
	)
}

pub(crate) fn remove_forwarded<A: AddressT>(
	neighbor: &A,
	index: u16,
	rid: &RequestId,
) -> OutgoingMessage<A> {
	let value = remove_forwarded::Request { index };
	let mut output = pds::Output::new();
	remove_forwarded::request::serialize(&value, &mut output)
		.expect("internal message should be encodable");
	packet::request(
		neighbor,
		SERVICE_ID,
		method::REMOVE_FORWARDED,
		Some(rid),
		&output.into_inner(),
	)
}

pub(crate) fn cancel_request<A: AddressT>(to: &A, rid: &RequestId) -> OutgoingMessage<A> {
	let value = cancel_request::Request { rid: rid.0 };
	message(
		to,
		method::CANCEL_REQUEST,
		&value,
		cancel_request::request::serialize,
	)
}

pub(crate) fn resource_dropped<A: AddressT>(owner: &A, id: ResourceId) -> OutgoingMessage<A> {
	let value = resource_dropped::Request { id: id.0 };
	message(
		owner,
		method::RESOURCE_DROPPED,
		&value,
		resource_dropped::request::serialize,
	)
}

pub(crate) fn pipe_connected<A: AddressT>(
	owner: &A,
	id: ResourceId,
	provider: &str,
) -> OutgoingMessage<A> {
	let value = pipe_connected::Request {
		id: id.0,
		provider: provider.to_owned(),
	};
	message(
		owner,
		method::PIPE_CONNECTED,
		&value,
		pipe_connected::request::serialize,
	)
}

pub(crate) fn pipe_failed<A: AddressT>(
	owner: &A,
	id: ResourceId,
	error: &str,
) -> OutgoingMessage<A> {
	let value = pipe_failed::Request {
		id: id.0,
		error: error.to_owned(),
	};
	message(
		owner,
		method::PIPE_FAILED,
		&value,
		pipe_failed::request::serialize,
	)
}

pub(crate) fn pipe_frame<A: AddressT>(
	peer: &A,
	id: ResourceId,
	from_offerer: bool,
	frame: &Frame,
) -> OutgoingMessage<A> {
	let value = view::bifrostlink::internal::pipe_frame::Request {
		id: id.0,
		from_offerer,
		frame: pipe::frame::to_view(frame),
	};
	message(
		peer,
		method::PIPE_FRAME,
		&value,
		view::bifrostlink::internal::pipe_frame::request::serialize,
	)
}

pub(crate) fn datagram<A: AddressT>(to: &A, channel: u64, payload: &[u8]) -> OutgoingMessage<A> {
	let value = view::bifrostlink::internal::datagram::Request { channel, payload };
	message(
		to,
		method::DATAGRAM,
		&value,
		view::bifrostlink::internal::datagram::request::serialize,
	)
}

pub(crate) fn is_route(method: u64) -> bool {
	matches!(
		method,
		method::ADD_FORWARDED | method::UPDATE_FORWARDED | method::REMOVE_FORWARDED
	)
}

pub(crate) fn is_datagram(service: u32, method: u64) -> bool {
	service == SERVICE_ID && method == method::DATAGRAM
}

pub(crate) fn datagram_flow(sender: &impl Hash, receiver: &impl Hash) -> Flow {
	flow_of((sender, receiver, method::DATAGRAM))
}

pub(crate) fn forward_lane(
	service: u32,
	method: u64,
	sender: &impl Hash,
	receiver: &impl Hash,
	body: &[u8],
) -> Lane {
	if service != SERVICE_ID || method != method::PIPE_FRAME {
		return Lane::Control;
	}
	match decode_body(
		body,
		view::bifrostlink::internal::pipe_frame::request::deserialize,
	) {
		Ok(request) if pipe::frame::is_bulk(&request.frame) => Lane::Bulk(flow_of((
			sender,
			receiver,
			request.id,
			request.from_offerer,
		))),
		_ => Lane::Control,
	}
}

pub(crate) enum Incoming<A> {
	AddForwarded {
		index: u16,
		to: A,
		rtt: Rtt,
		path: Vec<A>,
	},
	UpdateForwarded {
		index: u16,
		rtt: Rtt,
		path: Vec<A>,
	},
	RemoveForwarded {
		index: u16,
	},
	CancelRequest {
		rid: RequestId,
	},
	ResourceDropped {
		id: ResourceId,
	},
	PipeConnected {
		id: ResourceId,
		provider: String,
	},
	PipeFailed {
		id: ResourceId,
		error: String,
	},
	PipeFrame {
		id: ResourceId,
		from_offerer: bool,
		frame: Frame,
	},
	Datagram {
		channel: u64,
		payload: Bytes,
	},
}

fn rtt(value: u64) -> Rtt {
	Rtt(u32::try_from(value).unwrap_or(u32::MAX))
}

fn path<A: AddressT>(path: &[Vec<u8>]) -> pds::Result<Vec<A>> {
	path.iter().map(|a| decode_address(a)).collect()
}

pub(crate) fn decode<A: AddressT>(method: u64, body: &Bytes) -> pds::Result<Incoming<A>> {
	Ok(match method {
		method::ADD_FORWARDED => {
			let r = decode_body(body, add_forwarded::request::deserialize)?;
			Incoming::AddForwarded {
				index: r.index,
				to: decode_address(&r.to)?,
				rtt: rtt(r.rtt),
				path: path(&r.path)?,
			}
		}
		method::UPDATE_FORWARDED => {
			let r = decode_body(body, update_forwarded::request::deserialize)?;
			Incoming::UpdateForwarded {
				index: r.index,
				rtt: rtt(r.rtt),
				path: path(&r.path)?,
			}
		}
		method::REMOVE_FORWARDED => {
			let r = decode_body(body, remove_forwarded::request::deserialize)?;
			Incoming::RemoveForwarded { index: r.index }
		}
		method::CANCEL_REQUEST => {
			let r = decode_body(body, cancel_request::request::deserialize)?;
			Incoming::CancelRequest {
				rid: RequestId(r.rid),
			}
		}
		method::RESOURCE_DROPPED => {
			let r = decode_body(body, resource_dropped::request::deserialize)?;
			Incoming::ResourceDropped {
				id: ResourceId(r.id),
			}
		}
		method::PIPE_CONNECTED => {
			let r = decode_body(body, pipe_connected::request::deserialize)?;
			Incoming::PipeConnected {
				id: ResourceId(r.id),
				provider: r.provider,
			}
		}
		method::PIPE_FAILED => {
			let r = decode_body(body, pipe_failed::request::deserialize)?;
			Incoming::PipeFailed {
				id: ResourceId(r.id),
				error: r.error,
			}
		}
		method::PIPE_FRAME => {
			let r = decode_body(
				body,
				view::bifrostlink::internal::pipe_frame::request::deserialize,
			)?;
			Incoming::PipeFrame {
				id: ResourceId(r.id),
				from_offerer: r.from_offerer,
				frame: pipe::frame::from_view(r.frame, body),
			}
		}
		method::DATAGRAM => {
			let r = decode_body(
				body,
				view::bifrostlink::internal::datagram::request::deserialize,
			)?;
			Incoming::Datagram {
				channel: r.channel,
				payload: body.slice_ref(r.payload),
			}
		}
		_ => return Err(pds::Error::InvalidValue),
	})
}
