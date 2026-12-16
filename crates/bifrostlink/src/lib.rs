extern crate self as bifrostlink;

mod port;
use std::{fmt, hash::Hash};

pub use port::Port;
mod connection;
mod outbox;
mod route;
mod util;
pub use route::Rtt;

mod event;
mod internal;
mod link;
mod packet;

mod resource;
pub use resource::{Resource, ResourceId};

mod pipe;
pub use pipe::{Pipe, PipeAccept, PipeCarrier, PipeOffer, PipeProvider, PipeStream};

mod iterator;
pub use iterator::{InputStream, StreamSender};

mod stream;
pub use stream::{DEFAULT_STREAM_WINDOW, OutputStream, ResponseSink};

mod cap;
mod peer;
pub use cap::{CapHandle, CapId, Promised};

// pub(crate) mod polling;
// pub use polling::request::PollingRequest;

mod rpc;
pub use rpc::{AlreadyConnected, Remote, Rpc, WaitError, WeakRpc};

pub mod error;
pub use error::{RpcError, StreamClosed, StreamError, TrySendError};

pub mod pds {
	pub use pds_bits_runtime as bits;
	pub use pds_bytes_runtime::*;
}
pub mod pds_native;

#[allow(
	dead_code,
	non_camel_case_types,
	non_snake_case,
	unused_imports,
	unused_parens,
	unused_variables,
	clippy::all
)]
mod generated;

#[doc(hidden)]
pub mod __private;

#[cfg(test)]
mod sim;
#[cfg(test)]
mod testing;

// pub use polling::notification::PollingNotification;

pub trait AddressT: Clone + Hash + Eq + fmt::Debug + Send + Sync + 'static {
	fn encode(&self, output: &mut pds::Output) -> pds::Result<()>;
	fn decode(input: &mut pds::Input<'_>) -> pds::Result<Self>;
}

pub const INTERNAL_SERVICE_ID: u32 = internal::ID;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Transit {
	Request { service: u32, method: u32 },
	Response,
}

pub trait Config: 'static {
	type Address: AddressT;

	fn import_route(
		_me: &Self::Address,
		_neighbor: &Self::Address,
		_to: &Self::Address,
		_path: &[Self::Address],
	) -> bool {
		true
	}

	fn export_route(
		_me: &Self::Address,
		_neighbor: &Self::Address,
		_to: &Self::Address,
		_path: &[Self::Address],
	) -> bool {
		true
	}

	fn forward(
		_me: &Self::Address,
		_arrived_from: &Self::Address,
		_sender: &Self::Address,
		_receiver: &Self::Address,
		_transit: Transit,
	) -> bool {
		true
	}
}

pub(crate) fn encode_address<A: AddressT>(address: &A) -> Vec<u8> {
	let mut output = pds::Output::new();
	address
		.encode(&mut output)
		.expect("address should be encodable");
	output.into_inner()
}

pub(crate) fn decode_body<'i, T>(
	body: &'i [u8],
	decode: impl FnOnce(&mut pds::Input<'i>) -> pds::Result<T>,
) -> pds::Result<T> {
	let mut input = pds::Input::new(body);
	let value = decode(&mut input)?;
	if input.remaining() != 0 {
		return Err(pds::Error::InvalidValue);
	}
	Ok(value)
}

pub(crate) fn decode_address<A: AddressT>(bytes: &[u8]) -> pds::Result<A> {
	decode_body(bytes, A::decode)
}
