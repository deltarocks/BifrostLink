use std::any::Any;
use std::io;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;

use crate::cap::{CapHandle, CapId, DynCapServer, RawCapControl, RemoteCapState};
use crate::error::RpcError;
use crate::generated::{TrackPromise, WireError};
use crate::packet::RequestId;
use crate::pipe::PipeStream;
use crate::resource::{Cleanup, ResourceId, ResourceIds};
use crate::rpc::Encoded;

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

pub(crate) struct ExportedCapInfo {
	pub(crate) id: CapId,
	pub(crate) resumable: Option<(u32, Vec<u8>)>,
}

/// Unified type-erased handle to a specific `(Rpc<C>, peer: C::Address)` pair.
///
/// Shared by `Resource`, `Pipe`, `Stream`, `CapHandle`, `Promised`, and `DynCall`.
pub(crate) trait DynPeer: Send + Sync + 'static {
	/// Opaque identity of the owning `Rpc` instance (used for safe `ReceiverHosted` matching).
	fn rpc_id(&self) -> usize;

	/// Encoded address bytes of the remote peer.
	fn peer_bytes(&self) -> &[u8];

	fn resource_ids(&self) -> &Arc<ResourceIds>;

	/// Build a drop cleanup closure that notifies the remote peer that `id` was dropped.
	fn resource_drop(&self, id: ResourceId) -> Cleanup;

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

	/// Associate an offered pipe session with the owning capability so releasing/revoking
	/// that capability resets the pipe session.
	fn pipe_register_owner_cap(&self, id: ResourceId, owner_cap: CapId);

	/// Export a capability server to this remote peer, returning its allocated `CapId`
	/// (and optional `(interface_id, resume_id)` for resumable capabilities).
	fn export_cap(
		&self,
		server: Arc<dyn DynCapServer>,
		concrete: Arc<dyn Any + Send + Sync>,
		control: Option<Arc<RawCapControl>>,
		owner_cap: Option<CapId>,
	) -> Result<ExportedCapInfo, RpcError>;

	/// Resolve a `CapRef::ReceiverHosted(id)` received from this remote peer.
	fn resolve_receiver_hosted(&self, id: CapId) -> Option<CapHandle>;

	/// Resolve an incoming `CapRef::Promise { rid, path }` received from this remote peer.
	fn resolve_incoming_promise(&self, rid: RequestId, path: Vec<u32>) -> CapHandle;

	/// Register a client-side remote capability handle so `CapRevoke`, disconnect
	/// detachment, and `CapSync` can update it.
	fn register_remote_cap(&self, state: Arc<RemoteCapState>);

	/// Unregister a dropped client-side remote capability handle.
	fn unregister_remote_cap(&self, id: Option<CapId>, resume_id: Option<&[u8]>);

	/// Explicitly resume a single capability by `(interface_id, resume_id)` via `CapSync`.
	fn resume_cap(
		&self,
		interface_id: u32,
		resume_id: Bytes,
	) -> BoxFuture<'static, Result<CapHandle, WireError>>;

	/// Wait until this remote peer becomes reachable again (or RPC stops).
	fn wait_for_connection(&self) -> BoxFuture<'static, Result<(), RpcError>>;

	/// Send a unary request targeting a service, capability, or in-flight promise.
	fn send_request(
		&self,
		target: CallTarget,
		method: u32,
		bulk: bool,
		track_promise: TrackPromise,
		encoded: Encoded,
	) -> Result<(RequestId, oneshot::Receiver<UnaryOutcome>, Vec<AbortHandle>), RpcError>;

	/// Send a notification targeting a service, capability, or in-flight promise.
	fn send_notify(
		&self,
		target: CallTarget,
		method: u32,
		bulk: bool,
		encoded: Encoded,
	) -> Result<(), RpcError>;

	fn cancel_request(&self, rid: RequestId);

	fn release_cap(&self, id: CapId, count: u32);

	fn finish_promise(&self, rid: RequestId);
}
