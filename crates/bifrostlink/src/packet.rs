use bytes::Bytes;

use crate::generated::view::{Header, Header0, Header1, header};
use crate::{AddressT, decode_body, encode_address, pds};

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

fn envelope(value: &Header<'_>) -> Bytes {
	let mut output = pds::Output::new();
	header::serialize(value, &mut output).expect("envelope should be encodable");
	output.into_inner().into()
}

pub(crate) fn request<A: AddressT>(
	sender: &A,
	receiver: &A,
	service: u32,
	method: u64,
	rid: Option<&RequestId>,
	body: &[u8],
) -> OutgoingMessage<A> {
	let (sender_bytes, receiver_bytes) = (encode_address(sender), encode_address(receiver));
	OutgoingMessage {
		to: receiver.clone(),
		message: envelope(&Header::Request(Header0 {
			sender: &sender_bytes,
			receiver: &receiver_bytes,
			service,
			method,
			rid: rid.map(|r| r.0),
			body,
		})),
	}
}

pub(crate) fn response<A: AddressT>(
	rid: &RequestId,
	from: &A,
	to: &A,
	error: Option<&str>,
	body: &[u8],
) -> OutgoingMessage<A> {
	let (from_bytes, to_bytes) = (encode_address(from), encode_address(to));
	OutgoingMessage {
		to: to.clone(),
		message: envelope(&Header::Response(Header1 {
			rid: rid.0,
			from: &from_bytes,
			to: &to_bytes,
			error,
			body,
		})),
	}
}

pub(crate) fn decode(message: &[u8]) -> pds::Result<Header<'_>> {
	decode_body(message, |input| header::deserialize(input))
}
