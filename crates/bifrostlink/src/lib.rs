extern crate self as bifrostlink;

mod port;
use std::{fmt, hash::Hash};

pub use port::Port;
mod util;
mod connection;
#[cfg_attr(not(test), allow(dead_code))]
mod outbox;
mod route;
pub use route::Rtt;

mod event;
mod internal;
mod packet;

mod resource;
pub use resource::{Resource, ResourceId};

mod pipe;
pub use pipe::{Pipe, PipeAccept, PipeCarrier, PipeOffer, PipeProvider, PipeStream};

// pub(crate) mod polling;
// pub use polling::request::PollingRequest;

mod rpc;
pub use rpc::{Remote, Rpc, WaitError, WeakRpc};

pub mod error;

pub mod pds {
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
mod testing;

// pub use polling::notification::PollingNotification;

use self::error::ErrorT;

pub trait AddressT: Clone + Hash + Eq + fmt::Debug + Send + Sync + 'static {
	fn encode(&self, output: &mut pds::Output) -> pds::Result<()>;
	fn decode(input: &mut pds::Input<'_>) -> pds::Result<Self>;
}

pub trait Config: 'static {
	type Address: AddressT;
	type Error: ErrorT;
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
