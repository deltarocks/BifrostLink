extern crate self as bifrostlink;

#[allow(unused, clippy::all)]
mod errors {
	include!(concat!(env!("OUT_DIR"), "/errors/mod.rs"));
}
mod link_error;
mod port;
use std::{fmt, hash::Hash, sync::Arc};

pub use port::Port;
mod connection;
mod outbox;
mod route;
mod util;
pub use route::Rtt;

mod event;
pub mod hello;
mod internal;
mod link;
mod packet;

mod context;
mod resource;
pub use resource::{Resource, ResourceId};

mod pipe;
pub use pipe::{
	Pipe, PipeAccept, PipeCarrier, PipeOffer, PipeProvider, PipeReadAccept, PipeReadStream,
	PipeReader, PipeStream, PipeWriteAccept, PipeWriteStream, PipeWriter,
};

mod stream;
pub use stream::{
	CoalesceItem, DEFAULT_COALESCE_BYTES, DEFAULT_COMPACT_MAX, DEFAULT_STREAM_WINDOW,
	KeyedStreamSink, Overflow, Stream, StreamSink,
};

mod collection;
pub use collection::{
	COLLECTION_RESET_CHUNK_SIZE, CollectionBackend, CollectionFrame, CollectionOp, CollectionSink,
	CollectionStream, CollectionUpdate,
};

mod resume;
pub use resume::{ReconnectWaiter, ResumableStream, WatchStream};

mod cap;
mod clock;
mod peer;
pub use cap::{CapControl, CapHandle, CapId, Promised};
pub use clock::{Clock, TokioClock};

// pub(crate) mod polling;
// pub use polling::request::PollingRequest;

mod rpc;
pub use rpc::{AddLinkError, DEFAULT_CAP_GRACE, Reachability, Remote, Rpc, WaitError, WeakRpc};

pub mod error;
pub use error::{PushResult, RpcError, StreamClosed, TrySendError};

pub mod pds {
	pub use pds_bits_runtime as bits;
	pub use pds_bytes_runtime::*;

	pub use bytes::Bytes;

	pub use crate::errors::{
		CapNotSerializable, CheckpointFailed, CursorTypeMismatch, InvalidCursorTag, InvalidPipe,
		FrameTooLarge, InvalidRendezvous, InvalidResource, LinkError, PipeNotSerializable,
		StreamNotSerializable,
		TrailingBytes, UnknownCap, UnknownMethod,
	};
	pub use crate::link_error::{AnyCodecError, CodecFailure, LinkResult, WireError, codec_error};
	pub use futures::future::BoxFuture;

	pub use crate::cap::{
		CapMethodFlags, DynCall, DynCapServer, PromiseCtx, PromiseResolver, RawCapControl,
		decode_unit, wire as cap,
	};
	pub use crate::collection::wire as collection;
	pub use crate::context::{
		DecodeBacking, DecodeBytes, DecodeContext, DecodeInput, EncodeContext, EncodeOutput,
		EncodeSink,
	};
	pub use crate::error::{HandlerError, decode_error};
	pub use crate::pipe::wire as pipe;
	pub use crate::pipe::wire_reader as pipe_reader;
	pub use crate::pipe::wire_writer as pipe_writer;
	pub use crate::resource::wire as resource;
	pub use crate::resume::{decode_cursor, decode_opt_cursor, encode_opt_cursor};
	pub use crate::rpc::{Call, Encoded};
	pub use crate::stream::wire as stream;
}
pub mod pds_native;

#[allow(
	dead_code,
	non_camel_case_types,
	non_snake_case,
	unreachable_patterns,
	unused_imports,
	unused_parens,
	unused_variables,
	clippy::all
)]
mod generated {
	include!(concat!(env!("OUT_DIR"), "/bifrostlink/mod.rs"));
}

#[allow(
	dead_code,
	non_camel_case_types,
	non_snake_case,
	unused_imports,
	unused_parens,
	unused_variables,
	clippy::all
)]
mod hello_wire {
	include!(concat!(env!("OUT_DIR"), "/hello/mod.rs"));
}

#[cfg(test)]
mod resilience_tests;
#[cfg(test)]
mod sim;
#[cfg(test)]
mod testing;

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

	fn clock() -> Arc<dyn Clock> {
		Arc::new(TokioClock)
	}
}

pub(crate) fn encode_address<A: AddressT>(address: &A) -> Vec<u8> {
	let mut output = pds::Output::new();
	address
		.encode(&mut output)
		.expect("address should be encodable");
	output.into_inner()
}

pub(crate) fn decode_body<'i, T, X: Into<pds::LinkError>>(
	body: &'i [u8],
	decode: impl FnOnce(&mut pds::Input<'i>) -> Result<T, X>,
) -> pds::LinkResult<T> {
	let mut input = pds::Input::new(body);
	let value = decode(&mut input).map_err(Into::into)?;
	if input.remaining() != 0 {
		return Err(pds::LinkError::from(crate::pds::TrailingBytes {}));
	}
	Ok(value)
}

pub(crate) fn decode_shared<T, X: Into<pds::LinkError>>(
	body: &bytes::Bytes,
	decode: impl FnOnce(&mut pds::BytesInput) -> Result<T, X>,
) -> pds::LinkResult<T> {
	let mut input = pds::BytesInput::over(body.clone());
	let value = decode(&mut input).map_err(Into::into)?;
	if input.remaining() != 0 {
		return Err(pds::LinkError::from(crate::pds::TrailingBytes {}));
	}
	Ok(value)
}

pub(crate) fn decode_address<A: AddressT>(bytes: &[u8]) -> pds::LinkResult<A> {
	decode_body(bytes, A::decode)
}
