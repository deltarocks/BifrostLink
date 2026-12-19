use crate::cap::CapId;
use crate::generated::bifrostlink::internal::{
	SERVICE_ID, add_forwarded, cancel_request, cap_release, cap_revoke, cap_sync, finish_promise,
	method, pipe_connected, pipe_failed, pipe_join, pipe_join_failed, pipe_joined, pipe_leave,
	pipe_offer, pipe_release, remove_forwarded, resource_dropped, update_forwarded,
};
use crate::generated::{CapSyncEntry, CapSyncStatus, PipeFrame, TrackPromise, WireError};
use crate::peer::CallTarget;
use crate::pipe::rendezvous::{self, Message};
use std::hash::Hash;

use bytes::Bytes;

use crate::generated::view;
use crate::outbox::{Flow, Lane, flow_of};
use crate::packet::{self, OutgoingMessage, RequestId};
use crate::pipe;
use crate::resource::ResourceId;
use crate::route::Rtt;
use crate::{AddressT, decode_address, decode_body, encode_address, pds};

pub(crate) use crate::generated::bifrostlink::internal::{SERVICE_ID as ID, SERVICE_NAME as NAME};

fn message<A: AddressT, T, X: std::fmt::Debug>(
	to: &A,
	method: u32,
	value: &T,
	serialize: fn(&T, &mut pds::Output) -> Result<(), X>,
) -> OutgoingMessage<A> {
	let mut output = pds::Output::new();
	serialize(value, &mut output).expect("internal message should be encodable");
	packet::request(
		to,
		&CallTarget::Service(SERVICE_ID),
		method,
		None,
		false,
		TrackPromise::No,
		&output.into_inner(),
	)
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
		rtt: rtt.0,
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
		rtt: rtt.0,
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
		&CallTarget::Service(SERVICE_ID),
		method::REMOVE_FORWARDED,
		Some(rid),
		false,
		TrackPromise::No,
		&output.into_inner(),
	)
}

pub(crate) fn cancel_request<A: AddressT>(to: &A, rid: &RequestId) -> OutgoingMessage<A> {
	let value = cancel_request::Request { rid: rid.clone() };
	message(
		to,
		method::CANCEL_REQUEST,
		&value,
		cancel_request::request::serialize,
	)
}

pub(crate) fn cap_release<A: AddressT>(to: &A, id: CapId, count: u32) -> OutgoingMessage<A> {
	let value = cap_release::Request { id, count };
	message(
		to,
		method::CAP_RELEASE,
		&value,
		cap_release::request::serialize,
	)
}

pub(crate) fn cap_revoke<A: AddressT>(
	to: &A,
	id: CapId,
	reason: WireError,
) -> OutgoingMessage<A> {
	let value = cap_revoke::Request { id, reason };
	message(
		to,
		method::CAP_REVOKE,
		&value,
		cap_revoke::request::serialize,
	)
}

pub(crate) fn cap_sync<A: AddressT>(
	to: &A,
	rid: &RequestId,
	caps: Vec<CapSyncEntry>,
) -> OutgoingMessage<A> {
	let value = cap_sync::Request { caps };
	let mut output = pds::Output::new();
	cap_sync::request::serialize(&value, &mut output)
		.expect("internal message should be encodable");
	packet::request(
		to,
		&CallTarget::Service(SERVICE_ID),
		method::CAP_SYNC,
		Some(rid),
		false,
		TrackPromise::No,
		&output.into_inner(),
	)
}

pub(crate) fn encode_cap_sync_response(statuses: &[CapSyncStatus]) -> Vec<u8> {
	let mut output = pds::Output::new();
	cap_sync::response::serialize(&statuses.to_vec(), &mut output)
		.expect("cap_sync response should be encodable");
	output.into_inner()
}

pub(crate) fn decode_cap_sync_response(body: &Bytes) -> pds::LinkResult<Vec<CapSyncStatus>> {
	crate::decode_shared(body, cap_sync::response::deserialize)
}

pub(crate) fn finish_promise<A: AddressT>(to: &A, rid: &RequestId) -> OutgoingMessage<A> {
	let value = finish_promise::Request { rid: rid.clone() };
	message(
		to,
		method::FINISH_PROMISE,
		&value,
		finish_promise::request::serialize,
	)
}

pub(crate) fn resource_dropped<A: AddressT>(owner: &A, id: ResourceId) -> OutgoingMessage<A> {
	let value = resource_dropped::Request { id };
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
		id,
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
		id,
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
	frame: &PipeFrame,
) -> OutgoingMessage<A> {
	let value = crate::generated::bifrostlink::internal::pipe_frame::Request {
		id,
		from_offerer,
		frame: frame.clone(),
	};
	message(
		peer,
		method::PIPE_FRAME,
		&value,
		crate::generated::bifrostlink::internal::pipe_frame::request::serialize,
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

pub(crate) fn rendezvous<A: AddressT>(to: &A, value: &Message<A>) -> OutgoingMessage<A> {
	match value.clone() {
		Message::Join { token, offerer } => message(
			to,
			method::PIPE_JOIN,
			&pipe_join::Request {
				token: token.to_vec(),
				offerer,
			},
			pipe_join::request::serialize,
		),
		Message::Joined {
			token,
			offerer,
			peer,
			handle,
		} => message(
			to,
			method::PIPE_JOINED,
			&pipe_joined::Request {
				token: token.to_vec(),
				offerer,
				peer: encode_address(&peer),
				handle,
			},
			pipe_joined::request::serialize,
		),
		Message::JoinFailed {
			token,
			offerer,
			error,
		} => message(
			to,
			method::PIPE_JOIN_FAILED,
			&pipe_join_failed::Request {
				token: token.to_vec(),
				offerer,
				error,
			},
			pipe_join_failed::request::serialize,
		),
		Message::Offer { token, handle } => message(
			to,
			method::PIPE_OFFER,
			&pipe_offer::Request {
				token: token.to_vec(),
				handle,
			},
			pipe_offer::request::serialize,
		),
		Message::Leave { token, offerer } => message(
			to,
			method::PIPE_LEAVE,
			&pipe_leave::Request {
				token: token.to_vec(),
				offerer,
			},
			pipe_leave::request::serialize,
		),
		Message::Release { id } => message(
			to,
			method::PIPE_RELEASE,
			&pipe_release::Request { id },
			pipe_release::request::serialize,
		),
	}
}

pub(crate) fn is_route(method: u32) -> bool {
	matches!(
		method,
		method::ADD_FORWARDED | method::UPDATE_FORWARDED | method::REMOVE_FORWARDED
	)
}

pub(crate) fn is_datagram(service: u32, method: u32) -> bool {
	service == SERVICE_ID && method == method::DATAGRAM
}

pub(crate) fn datagram_flow(sender: &impl Hash, receiver: &impl Hash) -> Flow {
	flow_of((sender, receiver, method::DATAGRAM))
}

pub(crate) fn forward_lane(
	service: u32,
	method: u32,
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
	CapRelease {
		id: CapId,
		count: u32,
	},
	CapRevoke {
		id: CapId,
		reason: WireError,
	},
	CapSync {
		caps: Vec<CapSyncEntry>,
	},
	FinishPromise {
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
		frame: PipeFrame,
	},
	Datagram {
		channel: u64,
		payload: Bytes,
	},
	Rendezvous(Message<A>),
}

fn rtt(value: u32) -> Rtt {
	Rtt(value)
}

fn path<A: AddressT>(path: &[Vec<u8>]) -> pds::LinkResult<Vec<A>> {
	path.iter().map(|a| decode_address(a)).collect()
}

pub(crate) fn decode<A: AddressT>(method: u32, body: &Bytes) -> pds::LinkResult<Incoming<A>> {
	Ok(match method {
		method::ADD_FORWARDED => {
			let r = crate::decode_shared(body, add_forwarded::request::deserialize)?;
			Incoming::AddForwarded {
				index: r.index,
				to: decode_address(&r.to)?,
				rtt: rtt(r.rtt),
				path: path(&r.path)?,
			}
		}
		method::UPDATE_FORWARDED => {
			let r = crate::decode_shared(body, update_forwarded::request::deserialize)?;
			Incoming::UpdateForwarded {
				index: r.index,
				rtt: rtt(r.rtt),
				path: path(&r.path)?,
			}
		}
		method::REMOVE_FORWARDED => {
			let r = crate::decode_shared(body, remove_forwarded::request::deserialize)?;
			Incoming::RemoveForwarded { index: r.index }
		}
		method::CANCEL_REQUEST => {
			let r = crate::decode_shared(body, cancel_request::request::deserialize)?;
			Incoming::CancelRequest { rid: r.rid }
		}
		method::RESOURCE_DROPPED => {
			let r = crate::decode_shared(body, resource_dropped::request::deserialize)?;
			Incoming::ResourceDropped { id: r.id }
		}
		method::PIPE_CONNECTED => {
			let r = crate::decode_shared(body, pipe_connected::request::deserialize)?;
			Incoming::PipeConnected {
				id: r.id,
				provider: r.provider,
			}
		}
		method::PIPE_FAILED => {
			let r = crate::decode_shared(body, pipe_failed::request::deserialize)?;
			Incoming::PipeFailed {
				id: r.id,
				error: r.error,
			}
		}
		method::PIPE_FRAME => {
			let r = crate::decode_shared(
				body,
				crate::generated::bifrostlink::internal::pipe_frame::request::deserialize,
			)?;
			Incoming::PipeFrame {
				id: r.id,
				from_offerer: r.from_offerer,
				frame: r.frame,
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
		method::PIPE_JOIN => {
			let r = crate::decode_shared(body, pipe_join::request::deserialize)?;
			Incoming::Rendezvous(Message::Join {
				token: rendezvous::token(&r.token)?,
				offerer: r.offerer,
			})
		}
		method::PIPE_JOINED => {
			let r = crate::decode_shared(body, pipe_joined::request::deserialize)?;
			Incoming::Rendezvous(Message::Joined {
				token: rendezvous::token(&r.token)?,
				offerer: r.offerer,
				peer: decode_address(&r.peer)?,
				handle: r.handle,
			})
		}
		method::PIPE_JOIN_FAILED => {
			let r = crate::decode_shared(body, pipe_join_failed::request::deserialize)?;
			Incoming::Rendezvous(Message::JoinFailed {
				token: rendezvous::token(&r.token)?,
				offerer: r.offerer,
				error: r.error,
			})
		}
		method::PIPE_OFFER => {
			let r = crate::decode_shared(body, pipe_offer::request::deserialize)?;
			Incoming::Rendezvous(Message::Offer {
				token: rendezvous::token(&r.token)?,
				handle: r.handle,
			})
		}
		method::PIPE_LEAVE => {
			let r = crate::decode_shared(body, pipe_leave::request::deserialize)?;
			Incoming::Rendezvous(Message::Leave {
				token: rendezvous::token(&r.token)?,
				offerer: r.offerer,
			})
		}
		method::PIPE_RELEASE => {
			let r = crate::decode_shared(body, pipe_release::request::deserialize)?;
			Incoming::Rendezvous(Message::Release { id: r.id })
		}
		method::CAP_RELEASE => {
			let r = crate::decode_shared(body, cap_release::request::deserialize)?;
			Incoming::CapRelease {
				id: r.id,
				count: r.count,
			}
		}
		method::CAP_REVOKE => {
			let r = crate::decode_shared(body, cap_revoke::request::deserialize)?;
			Incoming::CapRevoke {
				id: r.id,
				reason: r.reason,
			}
		}
		method::CAP_SYNC => {
			let r = crate::decode_shared(body, cap_sync::request::deserialize)?;
			Incoming::CapSync { caps: r.caps }
		}
		method::FINISH_PROMISE => {
			let r = crate::decode_shared(body, finish_promise::request::deserialize)?;
			Incoming::FinishPromise { rid: r.rid }
		}
		_ => return Err(pds::LinkError::from(crate::pds::UnknownMethod {})),
	})
}
