use bytes::{Bytes, BytesMut};

use crate::generated::view::{Header, HeaderRequest, HeaderResponse, header};
use crate::link::PEER;
use crate::{AddressT, decode_body, pds};

#[derive(Debug)]
pub struct OutgoingMessage<Address> {
	pub(crate) to: Address,
	pub(crate) message: Bytes,
}

// impl<Address> OutgoingMessage<Address>
// where
// 	Address: AddressT,
// {
// 	fn new<T: Serialize>(wrapper: PacketWrapper<Address, T>) -> Self {
// 		let to = match &wrapper {
// 			PacketWrapper::Response { request_origin, .. } => request_origin,
// 			PacketWrapper::Request { receiver, .. } => receiver,
// 		};
// 		let bytes = BytesMut::new();
// 		let mut writer = bytes.writer();
// 		serde_json::to_writer(&mut writer, &wrapper).expect("serialization should not fail");
// 		let bytes = writer.into_inner();
// 		Self {
// 			to: to.clone(),
// 			message: bytes.freeze(),
// 		}
// 	}
// 	pub(crate) fn new_notification<T: OutgoingNotification>(
// 		sender: Address,
// 		receiver: Address,
// 		data: &T,
// 	) -> Self {
// 		Self::new(PacketWrapper::Request {
// 			sender,
// 			receiver,
// 			request: T::name().to_owned(),
// 			response: None,
// 			data,
// 		})
// 	}
// 	pub fn new_request<T: OutgoingRequest>(
// 		sender: Address,
// 		receiver: Address,
// 		id: String,
// 		data: &T,
// 	) -> Self
// 	where
// 		T::Response: DeserializeOwned,
// 	{
// 		Self::new(PacketWrapper::Request {
// 			sender,
// 			receiver,
// 			request: T::name().to_owned(),
// 			response: Some(ResponseTo { rid: id.to_owned() }),
// 			data,
// 		})
// 	}
// 	pub fn new_error_response<E: Display>(rid: &str, receiver: Address, error: E) -> Self {
// 		Self::new(PacketWrapper::Response {
// 			rid: rid.to_owned(),
// 			request_origin: receiver,
// 			error: Some(error.to_string()),
// 			data: (),
// 		})
// 	}
// 	pub fn new_response<T: Serialize>(rid: &str, receiver: Address, data: &T) -> Self {
// 		Self::new(PacketWrapper::Response {
// 			rid: rid.to_owned(),
// 			request_origin: receiver,
// 			error: None,
// 			data,
// 		})
// 	}
// }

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
	service: u32,
	method: u64,
	rid: Option<&RequestId>,
	body: &[u8],
) -> OutgoingMessage<A> {
	OutgoingMessage {
		to: receiver.clone(),
		message: envelope(&Header::Request(HeaderRequest {
			sender: &UNSTAMPED,
			receiver: &UNSTAMPED,
			service,
			method,
			rid: rid.map(|r| r.0),
			body,
		})),
	}
}

pub(crate) fn response<A: AddressT>(
	rid: &RequestId,
	to: &A,
	error: Option<&str>,
	body: &[u8],
) -> OutgoingMessage<A> {
	OutgoingMessage {
		to: to.clone(),
		message: envelope(&Header::Response(HeaderResponse {
			rid: rid.0,
			from: &UNSTAMPED,
			to: &UNSTAMPED,
			error,
			body,
		})),
	}
}

pub(crate) fn decode(message: &[u8]) -> pds::Result<Header<'_>> {
	decode_body(message, |input| header::deserialize(input))
}

pub(crate) fn indexes(header: &Header<'_>) -> (u16, u16) {
	let (sender, receiver) = match header {
		Header::Request(request) => (request.sender, request.receiver),
		Header::Response(response) => (response.from, response.to),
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
		Header::Request(request) => (request.sender, request.receiver),
		Header::Response(response) => (response.from, response.to),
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
