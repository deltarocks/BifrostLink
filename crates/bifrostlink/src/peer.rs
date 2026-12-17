use std::any::Any;
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;

use crate::cap::{CapHandle, CapId, DynCapServer};
use crate::error::RpcError;
use crate::generated::TrackPromise;
use crate::packet::RequestId;
use crate::pipe::{Pipe, PipeStream};
use crate::resource::{Cleanup, ResourceId, ResourceIds};
use crate::rpc::Encoded;
use crate::stream::StreamEvent;

#[derive(Debug, Clone)]
pub(crate) enum CallTarget {
	Service(u32),
	Cap(CapId),
	Promise { rid: RequestId, path: Vec<u32> },
}

pub(crate) enum UnaryOutcome {
	Ok(Bytes),
	Thrown {
		id: u32,
		name: String,
		message: String,
		body: Bytes,
	},
	Failed(RpcError),
}

/// Unified type-erased handle to a specific `(Rpc<C>, peer: C::Address)` pair.
///
/// Shared by `Resource`, `Pipe`, `OutputStream`, `CapHandle`, `Promised`, and `DynCall`.
pub(crate) trait DynPeer: Send + Sync + 'static {
	/// Opaque identity of the owning `Rpc` instance (used for safe `ReceiverHosted` matching).
	fn rpc_id(&self) -> usize;

	/// Encoded address bytes of the remote peer.
	fn peer_bytes(&self) -> &[u8];

	fn resource_ids(&self) -> &Arc<ResourceIds>;

	/// Build a drop cleanup closure that notifies the remote peer that `id` was dropped.
	fn resource_drop(&self, id: ResourceId) -> Cleanup;

	/// Create a brokered pipe pair owned by this `Rpc`.
	fn pipe_pair(&self, hint: &str) -> Option<(Pipe, Pipe)>;

	fn pipe_connect<'a>(
		&'a self,
		id: ResourceId,
		provider: &'a str,
		ticket: &'a [u8],
		hint: &'a str,
	) -> Option<BoxFuture<'a, io::Result<PipeStream>>>;

	fn pipe_report(&self, id: ResourceId, result: Result<&str, &str>);

	fn pipe_join<'a>(
		&'a self,
		ticket: &'a [u8],
		hint: &'a str,
	) -> BoxFuture<'a, io::Result<PipeStream>>;

	fn pipe_leave(&self, ticket: &[u8]);

	fn pipe_sent(&self, ticket: &[u8], destination: &[u8]);

	/// Export a capability server to this remote peer, returning its allocated `CapId`.
	fn export_cap(
		&self,
		server: Arc<dyn DynCapServer>,
		concrete: Arc<dyn Any + Send + Sync>,
	) -> Result<CapId, RpcError>;

	/// Resolve a `CapRef::ReceiverHosted(id)` received from this remote peer.
	fn resolve_receiver_hosted(&self, id: CapId) -> Option<CapHandle>;

	/// Resolve an incoming `CapRef::Promise { rid, path }` received from this remote peer.
	fn resolve_incoming_promise(&self, rid: RequestId, path: Vec<u32>) -> CapHandle;

	/// Send a unary request targeting a service, capability, or in-flight promise.
	fn send_request(
		&self,
		target: CallTarget,
		method: u32,
		track_promise: TrackPromise,
		encoded: Encoded,
	) -> Result<(RequestId, oneshot::Receiver<UnaryOutcome>, Vec<AbortHandle>), RpcError>;

	/// Send a streaming request targeting a service, capability, or in-flight promise.
	fn send_stream(
		&self,
		target: CallTarget,
		method: u32,
		window: u32,
		encoded: Encoded,
	) -> Result<(RequestId, UnboundedReceiver<StreamEvent>, Vec<AbortHandle>), RpcError>;

	/// Send a notification targeting a service, capability, or in-flight promise.
	fn send_notify(
		&self,
		target: CallTarget,
		method: u32,
		encoded: Encoded,
	) -> Result<(), RpcError>;

	fn cancel_request(&self, rid: RequestId);

	fn grant_stream_credit(&self, rid: RequestId, credits: u32);

	fn release_cap(&self, id: CapId, count: u32);

	fn finish_promise(&self, rid: RequestId);
}
