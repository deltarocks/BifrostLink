use std::any::Any;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::hash::Hash;
use std::io;
use std::sync::{Arc, RwLock, Weak};
use std::time::{Duration, Instant};

use crate::cap::{
	AnchorSendToken, CapHandle, CapId, CapMethodFlags, DynCall, DynCapServer, IncomingPromiseState,
	PromiseCtx, PromiseResolver, Promised, ProxyCapServer, RawCapControl, RemoteCapState,
	send_remote_promised, wire as cap_wire,
};
use crate::connection::{Connection, ConnectionMessage};
use crate::context::{DecodeContext, DecodeInput, EncodeContext, EncodeOutput};
use crate::error::{
	HandlerError, RpcError, wire_error_broken, wire_error_into_typed,
	wire_error_to_handler_error,
};
use crate::event::RootEvent;
use crate::generated::view::{HeaderBody, ResponseStatus, RpcFailure};
use crate::generated::{
	BulkFlag, CapSyncEntry, CapSyncStatus, HeaderBodyRequestRid,
	HeaderBodyRequestTarget, PipeFrame, RpcFailure as OwnedRpcFailure, TrackPromise, WireError,
};
use crate::internal::{self, Incoming};
use crate::link::{CAPACITY, PEER};
use crate::outbox::{Addressing, BulkPush, Lane, Outbox};
use crate::packet::{self, OutgoingMessage, RequestId};
use crate::peer::{CallTarget, DynPeer, ExportedCapInfo, UnaryOutcome};
use crate::pipe::driver::{self, INBAND, INBAND_RANK, Link, Role, SessionKey, Shared};
use crate::pipe::rendezvous::{Broker, Message, Ticket, Token};
use crate::pipe::session::SessionConfig;
use crate::pipe::{
	Forget, Outcome, Pipe, PipeAccept, PipeCarrier, PipeProvider, PipeStream, SESSION,
};
use crate::resource::{Cleanup, Pump, RegisterResources, ResourceId, ResourceIds};
use crate::resume::ReconnectWaiter;
use crate::route::{ExportPolicy, RouteEvent, RouteSet, Rtt};
use crate::stream::{DEFAULT_STREAM_WINDOW, Stream};

/// Default server-side grace window for resumable capabilities after peer disconnect.
pub const DEFAULT_CAP_GRACE: Duration = Duration::from_secs(60);

const REVOKED_CAP_TOMBSTONE_TTL: Duration = Duration::from_secs(30);
use crate::util::AbortOnDrop;
use crate::{AddressT, Clock, Config, Port, Transit, encode_address, pds};
use bytes::Bytes;
use futures::Future;
use futures::future::BoxFuture;

use tokio::sync::mpsc::UnboundedSender as Sender;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::sync::{broadcast, oneshot};
use tokio::task::AbortHandle;
use tracing::{debug, warn};

type RequestFn<C> = Arc<
	dyn Fn(<C as Config>::Address, Call<C>) -> BoxFuture<'static, Result<Encoded, HandlerError>>
		+ Send
		+ Sync,
>;
type NotificationFn<C> =
	Arc<dyn Fn(<C as Config>::Address, Call<C>) -> BoxFuture<'static, ()> + Send + Sync>;
type ResumeCapFn<C> = Arc<
	dyn Fn(<C as Config>::Address, Bytes) -> BoxFuture<'static, Result<CapHandle, HandlerError>>
		+ Send
		+ Sync,
>;

enum Endpoint<C: Config> {
	Request {
		cancellable: bool,
		handler: RequestFn<C>,
	},
	Notification {
		blocking: bool,
		handler: NotificationFn<C>,
	},
}
impl<C: Config> Clone for Endpoint<C> {
	fn clone(&self) -> Self {
		match self {
			Endpoint::Request {
				cancellable,
				handler,
			} => Endpoint::Request {
				cancellable: *cancellable,
				handler: handler.clone(),
			},
			Endpoint::Notification { blocking, handler } => Endpoint::Notification {
				blocking: *blocking,
				handler: handler.clone(),
			},
		}
	}
}

struct RunningRequest {
	abort: AbortHandle,
	bulk: bool,
	owner_cap: Option<CapId>,
}

struct ExportedCap {
	refcount: u32,
	server: Arc<dyn DynCapServer>,
	concrete: Arc<dyn Any + Send + Sync>,
	control: Option<Arc<RawCapControl>>,
	owner_cap: Option<CapId>,
	resumable: Option<(u32, Vec<u8>)>,
	scoped_requests: HashSet<RequestId>,
	scoped_child_caps: HashSet<CapId>,
	scoped_pipes: HashSet<ResourceId>,
}

struct GraceCap {
	interface_id: u32,
	resume_id: Vec<u8>,
	server: Arc<dyn DynCapServer>,
	concrete: Arc<dyn Any + Send + Sync>,
	control: Option<Arc<RawCapControl>>,
	scoped_pipes: HashSet<ResourceId>,
	expires_at: Instant,
}

struct RevokedTombstone {
	reason: WireError,
	expires_at: Instant,
}

#[derive(Default)]
struct PeerRemoteCaps {
	by_id: HashMap<CapId, Weak<RemoteCapState>>,
	by_resume: HashMap<Vec<u8>, Weak<RemoteCapState>>,
	sync_in_flight: bool,
}

const PROMISE_QUEUE_LIMIT: usize = 256;

struct QueuedCall<C: Config> {
	sender: C::Address,
	path: Vec<u32>,
	method: u32,
	rid: Option<RequestId>,
	bulk: bool,
	track_promise: TrackPromise,
	body: Bytes,
}

enum PromiseSlot<C: Config> {
	Pending {
		queued: Vec<QueuedCall<C>>,
		arg_waiters: Vec<(Vec<u32>, Arc<IncomingPromiseState>)>,
	},
	Resolved(HashMap<Vec<u32>, CapHandle>),
	Failed(WireError),
}

pub(crate) struct RpcInner<C: Config> {
	me: C::Address,
	set: RouteSet<C::Address>,
	#[allow(dead_code)]
	abort: AbortOnDrop,
	tx: Sender<RootEvent<C::Address>>,
	connections: Vec<Connection<C::Address>>,
	services: HashMap<u32, &'static str>,
	endpoints: HashMap<(u32, u32), Endpoint<C>>,
	// TODO: Should requester to be a second map key here?
	running_requests: HashMap<(C::Address, RequestId), RunningRequest>,

	// pub(crate) polling_request_handler:
	// 	HashMap<&'static str, Sender<OpaquePollingRequest<C::Address>>>,
	// pub(crate) polling_notification_handler:
	// 	HashMap<&'static str, Sender<OpaquePollingNotification<C>>>,
	connect_tx: broadcast::Sender<C::Address>,

	responses: HashMap<RequestId, PendingResponse<C>>,

	last_request_id: u64,
	next_cap_id: u32,

	resource_ids: Arc<ResourceIds>,
	/// C::Address is kept so we can drop resources on peer disconnection.
	resources: HashMap<ResourceId, (C::Address, Cleanup)>,

	/// Exported capabilities keyed by `(holder, cap_id)`.
	exported_caps: HashMap<(C::Address, CapId), ExportedCap>,

	/// Server-side grace TTL for resumable capabilities after peer disconnect.
	cap_grace: Duration,
	/// Resumable capabilities surviving transient disconnect, keyed by `(holder, resume_id)`.
	grace_caps: HashMap<(C::Address, Vec<u8>), GraceCap>,
	/// Short-lived tombstones so racing calls to a revoked CapId receive the exact revoke error.
	revoked_cap_ids: HashMap<(C::Address, CapId), RevokedTombstone>,
	/// Tombstones for resumable caps revoked while offline during grace.
	revoked_resume_ids: HashMap<(C::Address, Vec<u8>), RevokedTombstone>,
	/// Per-interface resume handlers registered via `Interface::Client::register_resume`.
	resume_handlers: HashMap<u32, ResumeCapFn<C>>,
	/// Client-side live remote capability handles per peer (for CapRevoke and batch CapSync).
	remote_caps: HashMap<C::Address, PeerRemoteCaps>,

	/// Server-side promise slots keyed by `(caller, rid)`.
	promises: HashMap<(C::Address, RequestId), PromiseSlot<C>>,

	parked: HashMap<C::Address, VecDeque<Held>>,

	pipe_providers: Vec<(&'static str, i32, Arc<dyn PipeProvider<C>>)>,
	offered_pipes: HashMap<ResourceId, OfferedPipe<C::Address>>,

	this: Weak<RwLock<RpcInner<C>>>,
	sessions: HashMap<SessionKey<C::Address>, Arc<Shared>>,
	pending_sessions: HashMap<ResourceId, PendingSession<C::Address>>,
	broker: Broker<C::Address>,
	joins: HashMap<(Token, bool), JoinWait<C::Address>>,
	local_halves: HashMap<Token, Option<tokio::io::DuplexStream>>,
	brokered_sessions: HashMap<SessionKey<C::Address>, C::Address>,
	datagram_handlers: HashMap<u64, DatagramHandler<C>>,
	pipe_carriers: Vec<(&'static str, u8, Arc<dyn PipeCarrier<C>>)>,
	carrier_available: HashMap<(&'static str, C::Address), bool>,
	session_config: SessionConfig,
	clock: Arc<dyn Clock>,
	index_capacity: u16,
	reachability: Vec<Sender<(C::Address, Reachability)>>,
}

fn export_policy<C: Config>(
	me: C::Address,
	filter: Option<ExportPolicy<C::Address>>,
) -> ExportPolicy<C::Address> {
	Arc::new(move |neighbor, to, path| {
		C::export_route(&me, neighbor, to, path)
			&& filter
				.as_ref()
				.is_none_or(|filter| filter(neighbor, to, path))
	})
}

type DatagramHandler<C> = Arc<dyn Fn(<C as Config>::Address, Bytes) + Send + Sync>;

struct PendingSession<Address> {
	peer: Address,
	hint: String,
	accept: oneshot::Sender<PipeStream>,
}

const LOCAL_PIPE_BUFFER: usize = 64 << 10;

enum Joined<Address> {
	Local(PipeStream),
	Peer {
		peer: Address,
		handle: Option<crate::generated::PipeHandle>,
	},
}

struct JoinWait<Address> {
	rendezvous: Address,
	tx: oneshot::Sender<Result<Joined<Address>, String>>,
}

fn offer_refusal<A: AddressT>(peer: &A, id: ResourceId) -> OutgoingMessage<A> {
	internal::pipe_failed(peer, id, "the other end of the pipe stopped connecting")
}

struct JoinGuard<Address: AddressT> {
	tx: Sender<RootEvent<Address>>,
	ticket: Ticket<Address>,
	joined: oneshot::Receiver<Result<Joined<Address>, String>>,
	armed: bool,
}
impl<Address: AddressT> Drop for JoinGuard<Address> {
	fn drop(&mut self) {
		if !self.armed {
			return;
		}
		if let Ok(Ok(Joined::Peer {
			peer,
			handle: Some(handle),
		})) = self.joined.try_recv()
		{
			let _ = self.tx.send(offer_refusal(&peer, handle.id).into());
		}
		let _ = self.tx.send(RootEvent::JoinDropped {
			rendezvous: self.ticket.rendezvous.clone(),
			token: self.ticket.token,
			offerer: self.ticket.offerer,
		});
	}
}

struct SettleGuard<Address: Clone> {
	tx: Sender<RootEvent<Address>>,
	peer: Address,
	id: ResourceId,
}
impl<Address: Clone> Drop for SettleGuard<Address> {
	fn drop(&mut self) {
		let _ = self.tx.send(RootEvent::PipeSettled {
			peer: self.peer.clone(),
			id: self.id,
		});
	}
}

struct OfferedPipe<Address> {
	peer: Address,
	outcome: tokio::sync::mpsc::UnboundedSender<Outcome>,
}

struct PeerHost<C: Config> {
	rpc: Weak<RwLock<RpcInner<C>>>,
	peer: C::Address,
	peer_bytes: Vec<u8>,
	tx: Sender<RootEvent<C::Address>>,
	resource_ids: Arc<ResourceIds>,
}

impl<C: Config> DynPeer for PeerHost<C> {
	fn rpc_id(&self) -> usize {
		self.rpc.as_ptr() as usize
	}

	fn peer_bytes(&self) -> &[u8] {
		&self.peer_bytes
	}

	fn resource_ids(&self) -> &Arc<ResourceIds> {
		&self.resource_ids
	}

	fn resource_drop(&self, id: ResourceId) -> Cleanup {
		let owner = self.peer.clone();
		let tx = self.tx.clone();
		Box::new(move || {
			if tx
				.send(internal::resource_dropped(&owner, id).into())
				.is_err()
			{
				warn!("resource {id:?} dropped after the rpc stopped");
			}
		})
	}



	fn pipe_connect<'a>(
		&'a self,
		id: ResourceId,
		provider: &'a str,
		ticket: &'a [u8],
		hint: &'a str,
	) -> Option<BoxFuture<'a, io::Result<PipeStream>>> {
		let rpc = self.rpc.upgrade()?;
		if provider == SESSION {
			let key = SessionKey {
				peer: self.peer.clone(),
				id,
				role: Role::Connector,
			};
			let shared = rpc.write().expect("write").start_session(key, hint, None);
			return Some(Box::pin(std::future::ready(Ok(shared.stream()))));
		}
		let provider = rpc
			.read()
			.expect("read")
			.pipe_providers
			.iter()
			.find(|(name, ..)| *name == provider)?
			.2
			.clone();
		Some(Box::pin(async move {
			provider.connect(&self.peer, ticket, hint).await
		}))
	}

	fn pipe_report(&self, id: ResourceId, result: Result<&str, &str>) {
		let message = match result {
			Ok(provider) => internal::pipe_connected(&self.peer, id, provider),
			Err(error) => internal::pipe_failed(&self.peer, id, error),
		};
		if self.tx.send(message.into()).is_err() {
			warn!("pipe {id:?} outcome lost: the rpc stopped");
		}
	}

	fn pipe_join<'a>(
		&'a self,
		ticket: &'a [u8],
		hint: &'a str,
	) -> BoxFuture<'a, io::Result<PipeStream>> {
		Box::pin(async move {
			let stopped = || io::Error::other("the rpc stopped");
			let ticket = Ticket::<C::Address>::decode(ticket)
				.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
			let (tx, rx) = oneshot::channel();
			{
				let rpc = self.rpc.upgrade().ok_or_else(stopped)?;
				let mut inner = rpc.write().expect("write");
				let key = (ticket.token, ticket.offerer);
				if inner.joins.contains_key(&key) {
					return Err(io::Error::other("this pipe end is already connecting"));
				}
				inner.joins.insert(
					key,
					JoinWait {
						rendezvous: ticket.rendezvous.clone(),
						tx,
					},
				);
				inner.rendezvous_send(
					ticket.rendezvous.clone(),
					Message::Join {
						token: ticket.token,
						offerer: ticket.offerer,
					},
				);
			}
			let mut guard = JoinGuard {
				tx: self.tx.clone(),
				ticket: ticket.clone(),
				joined: rx,
				armed: true,
			};
			let joined = (&mut guard.joined)
				.await
				.map_err(|_| stopped())?
				.map_err(|e| io::Error::new(io::ErrorKind::ConnectionRefused, e))?;
			match joined {
				Joined::Local(stream) => {
					guard.armed = false;
					Ok(stream)
				}
				Joined::Peer {
					peer,
					handle: Some(handle),
				} => {
					guard.armed = false;
					let host = peer_host::<C>(
						self.rpc.clone(),
						peer,
						self.tx.clone(),
						self.resource_ids.clone(),
					);
					Pipe::received(handle, host).connect().await
				}
				Joined::Peer { peer, handle: None } => {
					let rpc = Rpc {
						inner: self.rpc.upgrade().ok_or_else(stopped)?,
					};
					let (pipe, accept) = rpc.remote(peer.clone()).pipe(hint).await?;
					let handle = pipe.take_offer().expect("a fresh pipe is unsent");
					let id = handle.id;
					let _settle = SettleGuard {
						tx: self.tx.clone(),
						peer: peer.clone(),
						id,
					};
					{
						let mut inner = rpc.inner.write().expect("write");
						inner.brokered_sessions.insert(
							SessionKey {
								peer,
								id,
								role: Role::Offerer,
							},
							ticket.rendezvous.clone(),
						);
						inner.rendezvous_send(
							ticket.rendezvous.clone(),
							Message::Offer {
								token: ticket.token,
								handle,
							},
						);
					}
					drop(rpc);
					guard.armed = false;
					accept.accept().await
				}
			}
		})
	}

	fn pipe_leave(&self, ticket: &[u8]) {
		let Ok(ticket) = Ticket::<C::Address>::decode(ticket) else {
			return;
		};
		let _ = self.tx.send(RootEvent::Rendezvous {
			to: ticket.rendezvous,
			message: Message::Leave {
				token: ticket.token,
				offerer: ticket.offerer,
			},
		});
	}

	fn pipe_sent(&self, ticket: &[u8], destination: &[u8]) {
		let (Ok(ticket), Ok(holder)) = (
			Ticket::<C::Address>::decode(ticket),
			crate::decode_address::<C::Address>(destination),
		) else {
			return;
		};
		let _ = self.tx.send(RootEvent::EndSent {
			rendezvous: ticket.rendezvous,
			token: ticket.token,
			offerer: ticket.offerer,
			holder,
		});
	}

	fn pipe_register_owner_cap(&self, id: ResourceId, owner_cap: CapId) {
		if let Some(rpc) = self.rpc.upgrade() {
			let mut inner = rpc.write().expect("write");
			if let Some(cap) = inner.exported_caps.get_mut(&(self.peer.clone(), owner_cap)) {
				cap.scoped_pipes.insert(id);
			}
		}
	}

	fn export_cap(
		&self,
		server: Arc<dyn DynCapServer>,
		concrete: Arc<dyn Any + Send + Sync>,
		control: Option<Arc<RawCapControl>>,
		owner_cap: Option<CapId>,
	) -> Result<ExportedCapInfo, RpcError> {
		let rpc = self.rpc.upgrade().ok_or(RpcError::Disconnected)?;
		let mut inner = rpc.write().expect("write");
		Ok(inner.export_cap(self.peer.clone(), server, concrete, control, owner_cap))
	}

	fn resolve_receiver_hosted(&self, id: CapId) -> Option<CapHandle> {
		let rpc = self.rpc.upgrade()?;
		let inner = rpc.read().expect("read");
		inner
			.exported_caps
			.get(&(self.peer.clone(), id))
			.map(|entry| CapHandle::__local(entry.server.clone(), entry.concrete.clone()))
	}

	fn resolve_incoming_promise(&self, rid: RequestId, path: Vec<u32>) -> CapHandle {
		let Some(rpc) = self.rpc.upgrade() else {
			return CapHandle::broken("rpc stopped");
		};
		let mut inner = rpc.write().expect("write");
		match inner.promises.get_mut(&(self.peer.clone(), rid)) {
			Some(PromiseSlot::Pending { arg_waiters, .. }) => {
				let state = IncomingPromiseState::new_pending();
				arg_waiters.push((path, state.clone()));
				CapHandle::incoming_promise(state)
			}
			Some(PromiseSlot::Resolved(map)) => map
				.get(&path)
				.cloned()
				.unwrap_or_else(|| CapHandle::broken("missing capability at promise path")),
			Some(PromiseSlot::Failed(reason)) => CapHandle::broken_wire(reason.clone()),
			None => CapHandle::broken("unknown or finished promise"),
		}
	}

	fn register_remote_cap(&self, state: Arc<RemoteCapState>) {
		if let Some(rpc) = self.rpc.upgrade() {
			let mut inner = rpc.write().expect("write");
			let entry = inner.remote_caps.entry(self.peer.clone()).or_default();
			if let Some(id) = state.active_id() {
				entry.by_id.insert(id, Arc::downgrade(&state));
			}
			if let Some((_, resume_id)) = &state.resumable {
				entry
					.by_resume
					.insert(resume_id.to_vec(), Arc::downgrade(&state));
			}
		}
	}

	fn unregister_remote_cap(&self, id: Option<CapId>, resume_id: Option<&[u8]>) {
		if let Some(rpc) = self.rpc.upgrade() {
			let mut inner = rpc.write().expect("write");
			if let Some(entry) = inner.remote_caps.get_mut(&self.peer) {
				if let Some(id) = id {
					entry.by_id.remove(&id);
				}
				if let Some(rid) = resume_id {
					entry.by_resume.remove(rid);
				}
				if entry.by_id.is_empty() && entry.by_resume.is_empty() && !entry.sync_in_flight {
					inner.remote_caps.remove(&self.peer);
				}
			}
		}
	}

	fn resume_cap(
		&self,
		interface_id: u32,
		resume_id: Bytes,
	) -> BoxFuture<'static, Result<CapHandle, WireError>> {
		let rpc_weak = self.rpc.clone();
		let peer_addr = self.peer.clone();
		let peer_dyn = peer_host(
			self.rpc.clone(),
			self.peer.clone(),
			self.tx.clone(),
			self.resource_ids.clone(),
		);
		Box::pin(async move {
			let Some(rpc) = rpc_weak.upgrade() else {
				return Err(WireError::Failure(OwnedRpcFailure::Internal(
					"rpc stopped".to_owned(),
				)));
			};
			let entries = vec![CapSyncEntry {
				interface_id,
				resume_id: resume_id.to_vec(),
			}];
			let rx = {
				let mut inner = rpc.write().expect("write");
				let rid = inner.next_request_id();
				let (tx, rx) = oneshot::channel();
				inner.responses.insert(
					rid.clone(),
					PendingResponse {
						target: peer_addr.clone(),
						complete: tx,
					},
				);
				let out = internal::cap_sync(&peer_addr, &rid, entries);
				inner
					.tx
					.send(RootEvent::Send {
						out,
						lane: Lane::Control,
						rid: Some(rid),
						resources: Vec::new(),
					})
					.map_err(|_| {
						WireError::Failure(OwnedRpcFailure::Internal("rpc stopped".to_owned()))
					})?;
				rx
			};
			let outcome = rx.await.map_err(|_| {
				WireError::Failure(OwnedRpcFailure::Internal("peer disconnected".to_owned()))
			})?;
			match outcome {
				UnaryOutcome::Ok(body) => {
					let statuses = internal::decode_cap_sync_response(&body).map_err(|_| {
						WireError::Failure(OwnedRpcFailure::Protocol(
							"malformed cap_sync response".to_owned(),
						))
					})?;
					match statuses.into_iter().next() {
						Some(CapSyncStatus::Alive(new_id)) => Ok(CapHandle::remote_resumable(
							peer_dyn,
							new_id,
							interface_id,
							resume_id,
						)),
						Some(CapSyncStatus::Dead(err)) => Err(err),
						None => Err(WireError::Failure(OwnedRpcFailure::Expired)),
					}
				}
				UnaryOutcome::Thrown {
					id,
					name,
					message,
					body,
				} => Err(WireError::Thrown(Box::new(crate::generated::WireThrownError {
					id,
					name,
					message,
					body: body.to_vec(),
				}))),
				UnaryOutcome::Failed(e) => Err(crate::error::rpc_error_to_wire_error(&e)),
			}
		})
	}

	fn wait_for_connection(&self) -> BoxFuture<'static, Result<(), RpcError>> {
		let rpc_weak = self.rpc.clone();
		let peer_addr = self.peer.clone();
		Box::pin(async move {
			let Some(rpc) = rpc_weak.upgrade() else {
				return Err(RpcError::Disconnected);
			};
			Rpc { inner: rpc }
				.wait_for_connection_to(peer_addr)
				.await
				.map_err(|_| RpcError::Disconnected)
		})
	}

	fn send_request(
		&self,
		target: CallTarget,
		method: u32,
		bulk: bool,
		track_promise: TrackPromise,
		encoded: Encoded,
	) -> Result<(RequestId, oneshot::Receiver<UnaryOutcome>, Vec<AbortHandle>), RpcError> {
		let rpc = self.rpc.upgrade().ok_or(RpcError::Disconnected)?;
		let mut inner = rpc.write().expect("write");
		Ok(inner.request_raw(
			self.peer.clone(),
			target,
			method,
			bulk,
			track_promise,
			encoded,
		))
	}

	fn send_notify(
		&self,
		target: CallTarget,
		method: u32,
		bulk: bool,
		encoded: Encoded,
	) -> Result<(), RpcError> {
		let rpc = self.rpc.upgrade().ok_or(RpcError::Disconnected)?;
		let mut inner = rpc.write().expect("write");
		inner.notify(self.peer.clone(), target, method, bulk, encoded);
		Ok(())
	}

	fn cancel_request(&self, rid: RequestId) {
		let _ = self.tx.send(RootEvent::CancelRequest {
			to: self.peer.clone(),
			rid,
		});
	}

	fn release_cap(&self, id: CapId, count: u32) {
		let _ = self
			.tx
			.send(internal::cap_release(&self.peer, id, count).into());
	}

	fn finish_promise(&self, rid: RequestId) {
		let _ = self
			.tx
			.send(internal::finish_promise(&self.peer, &rid).into());
	}
}

fn peer_host<C: Config>(
	rpc: Weak<RwLock<RpcInner<C>>>,
	peer: C::Address,
	tx: Sender<RootEvent<C::Address>>,
	resource_ids: Arc<ResourceIds>,
) -> Arc<dyn DynPeer> {
	let peer_bytes = encode_address(&peer);
	Arc::new(PeerHost {
		rpc,
		peer,
		peer_bytes,
		tx,
		resource_ids,
	})
}

const PARKED_LIMIT: usize = 4096;
const MAX_REQUEST_ID: u64 = (1 << 53) - 1;

struct PendingResponse<C: Config> {
	target: C::Address,
	complete: oneshot::Sender<UnaryOutcome>,
}

pub struct Encoded {
	pub(crate) body: Vec<u8>,
	pub(crate) parked: Vec<(ResourceId, Cleanup)>,
	pub(crate) pumps: Vec<Pump>,
	pub(crate) promise_caps: Vec<(Vec<u32>, CapHandle)>,
	pub(crate) local_caps: Vec<CapHandle>,
	pub(crate) send_tokens: Vec<AnchorSendToken>,
}

impl Encoded {
	pub(crate) fn raw(body: Vec<u8>) -> Self {
		Self {
			body,
			parked: Vec::new(),
			pumps: Vec::new(),
			promise_caps: Vec::new(),
			local_caps: Vec::new(),
			send_tokens: Vec::new(),
		}
	}
}

fn encode_with_peer(
	peer: &Arc<dyn DynPeer>,
	serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
) -> Result<Encoded, RpcError> {
	let (body, collected) = EncodeContext::peer(peer.clone()).encode(serialize);
	match body {
		Ok(body) => Ok(Encoded {
			body,
			parked: collected.parked,
			pumps: collected.pumps,
			promise_caps: Vec::new(),
			local_caps: collected.local_caps,
			send_tokens: collected.send_tokens,
		}),
		Err(e) => {
			for (_, cleanup) in collected.parked {
				cleanup();
			}
			drop(collected.pumps);
			Err(RpcError::Encode(e))
		}
	}
}

fn spawn_pumps(pumps: Vec<Pump>) -> Vec<AbortHandle> {
	pumps
		.into_iter()
		.map(|pump| tokio::spawn(pump).abort_handle())
		.collect()
}

pub struct Call<C: Config> {
	peer: Arc<dyn DynPeer>,
	from: C::Address,
	body: Bytes,
	track_promise: TrackPromise,
}
impl<C: Config> Call<C> {
	pub fn decode<T, X: Into<pds::LinkError>>(
		&self,
		deserialize: impl FnOnce(&mut DecodeInput) -> Result<T, X>,
	) -> Result<T, HandlerError> {
		DecodeContext::peer(self.peer.clone())
			.decode(&self.body, deserialize)
			.map_err(|e| {
				warn!("malformed message from {:?}: {e}", self.from);
				HandlerError::BadRequest(e.to_string())
			})
	}
	pub fn encode(
		&self,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
	) -> Result<Encoded, HandlerError> {
		encode_with_peer(&self.peer, serialize).map_err(HandlerError::Rpc)
	}
	pub fn encode_promise(
		&self,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		collect: impl FnOnce(&mut Vec<(Vec<u32>, CapHandle)>),
	) -> Result<Encoded, HandlerError> {
		let mut encoded = self.encode(serialize)?;
		if self.track_promise == TrackPromise::Yes {
			collect(&mut encoded.promise_caps);
		}
		Ok(encoded)
	}
}

struct Held {
	message: Bytes,
	lane: Lane,
	rid: Option<RequestId>,
	resources: Vec<ResourceId>,
}

pub struct CancelRequestGuard<C: Config> {
	to: C::Address,
	rid: RequestId,
	tx: tokio::sync::mpsc::UnboundedSender<RootEvent<C::Address>>,
	pumps: Vec<AbortHandle>,
	defused: bool,
}
impl<C: Config> CancelRequestGuard<C> {
	pub fn defuse(&mut self) {
		self.defused = true;
		for p in self.pumps.drain(..) {
			p.abort();
		}
	}
}
impl<C: Config> Drop for CancelRequestGuard<C> {
	fn drop(&mut self) {
		for p in self.pumps.drain(..) {
			p.abort();
		}
		if self.defused {
			return;
		};

		let _ = self.tx.send(RootEvent::CancelRequest {
			to: self.to.clone(),
			rid: self.rid.clone(),
		});
	}
}

impl<C: Config> RpcInner<C> {
	fn register_service(&mut self, id: u32, name: &'static str) {
		match self.services.entry(id) {
			Entry::Occupied(e) if *e.get() == name => {}
			Entry::Occupied(e) => {
				// korsai-ignore[panic-reachable-from-pub]: No prettier api exists yet, but endpoint registration
				// code should never be called dynamically
				panic!(
					"services {} and {name} have the same id {id:#010x}",
					e.get()
				)
			}
			Entry::Vacant(e) => {
				e.insert(name);
			}
		}
	}
	fn register_endpoint(&mut self, service: u32, method: u32, endpoint: Endpoint<C>) {
		match self.endpoints.entry((service, method)) {
			Entry::Occupied(_) => {
				// korsai-ignore[panic-reachable-from-pub]: No prettier api exists yet, but endpoint registration
				// code should never be called dynamically
				panic!("endpoint {service:#010x}/{method} is already registered")
			}
			Entry::Vacant(e) => {
				e.insert(endpoint);
			}
		}
	}
	fn remove_direct(&mut self, to: C::Address)
	where
		C::Address: Hash + Eq + Clone,
	{
		let Some(pos) = self.connections.iter().position(|conn| conn.address == to) else {
			return;
		};
		self.connections.remove(pos);
		let events = self.set.remove_neighbor(to);
		self.apply(events);
	}
	/// Removes the direct connection to `to`, but only if its port is dead.
	///
	/// [`ConnectionEnding`] is queued by the connection pump and processed
	/// asynchronously; if the connection was already replaced by a new one for
	/// the same address, the stale event must not tear the replacement down.
	fn remove_direct_dead(&mut self, to: C::Address)
	where
		C::Address: Hash + Eq + Clone,
	{
		let Some(pos) = self
			.connections
			.iter()
			.position(|conn| conn.address == to && conn.is_closed())
		else {
			return;
		};
		self.connections.remove(pos);
		let events = self.set.remove_neighbor(to);
		self.apply(events);
	}
	fn connection(&self, address: &C::Address) -> Option<&Connection<C::Address>> {
		self.connections
			.iter()
			.find(|connection| connection.address == *address)
	}
	fn forwarder_for(&self, address: &C::Address) -> Option<&Connection<C::Address>> {
		self.connection(&self.set.next_hop(address)?)
	}
	fn deliver(&mut self, to: C::Address, message: Bytes) {
		self.deliver_on_lane(to, message, Lane::Control);
	}
	fn deliver_on_lane(&mut self, to: C::Address, message: Bytes, lane: Lane) {
		self.deliver_held(
			to,
			Held {
				message,
				lane,
				rid: None,
				resources: Vec::new(),
			},
		);
	}
	fn deliver_held(&mut self, to: C::Address, held: Held) {
		let Some(outbox) = self
			.forwarder_for(&to)
			.map(|forwarder| forwarder.outbox.clone())
		else {
			self.park(to, held);
			return;
		};
		if !self.send_parked(&to, &outbox) {
			self.park(to, held);
			return;
		}
		let Held {
			message,
			lane,
			rid,
			resources,
		} = held;
		if let Err(message) = outbox.route(message, Addressing::Local(&to), lane) {
			self.park(
				to,
				Held {
					message,
					lane,
					rid,
					resources,
				},
			);
		}
	}
	fn unpark(&mut self, to: &C::Address, rid: &RequestId) -> Option<Held> {
		let held = self.parked.get_mut(to)?;
		let at = held
			.iter()
			.position(|held| held.rid.as_ref() == Some(rid))?;
		let found = held.remove(at);
		if held.is_empty() {
			self.parked.remove(to);
		}
		found
	}
	fn release(&mut self, resources: Vec<ResourceId>) {
		for id in resources {
			if let Some((_, cleanup)) = self.resources.remove(&id) {
				cleanup();
			}
		}
	}
	fn cancel_request(&mut self, to: C::Address, rid: RequestId) {
		self.responses.remove(&rid);
		if let Some(held) = self.unpark(&to, &rid) {
			self.release(held.resources);
			return;
		}
		let out = internal::cancel_request(&to, &rid);
		self.deliver(out.to, out.message);
	}
	fn forget(&mut self, to: &C::Address) {
		let Some(held) = self.parked.remove(to) else {
			return;
		};
		for held in held {
			if let Some(rid) = &held.rid {
				self.responses.remove(rid);
			}
			self.release(held.resources);
		}
	}
	fn flush_parked(&mut self, to: C::Address) {
		if !self.parked.contains_key(&to) {
			return;
		}
		let Some(outbox) = self
			.forwarder_for(&to)
			.map(|forwarder| forwarder.outbox.clone())
		else {
			return;
		};
		self.send_parked(&to, &outbox);
	}
	fn send_parked(&mut self, to: &C::Address, outbox: &Outbox<C::Address>) -> bool {
		let Some(mut held) = self.parked.remove(to) else {
			return true;
		};
		debug!(
			"route to {to:?} appeared, sending {} held messages",
			held.len()
		);
		while let Some(Held {
			message,
			lane,
			rid,
			resources,
		}) = held.pop_front()
		{
			if let Err(message) = outbox.route(message, Addressing::Local(to), lane) {
				held.push_front(Held {
					message,
					lane,
					rid,
					resources,
				});
				self.parked.insert(to.clone(), held);
				return false;
			}
		}
		true
	}
	fn park(&mut self, to: C::Address, message: Held) {
		let held = self.parked.entry(to.clone()).or_default();
		if held.len() >= PARKED_LIMIT {
			warn!(
				"no route to {to:?} and {PARKED_LIMIT} messages already waiting for one, dropping"
			);
			return;
		}
		if held.is_empty() {
			debug!("no route to {to:?}, holding messages until one appears");
		}
		held.push_back(message);
	}
	fn alloc_cap_id(&mut self, holder: &C::Address) -> CapId {
		loop {
			let id = CapId(self.next_cap_id);
			self.next_cap_id = self.next_cap_id.wrapping_add(1);
			if self.next_cap_id == 0 {
				self.next_cap_id = 1;
			}
			if !self.exported_caps.contains_key(&(holder.clone(), id)) {
				return id;
			}
		}
	}

	fn export_cap(
		&mut self,
		holder: C::Address,
		server: Arc<dyn DynCapServer>,
		concrete: Arc<dyn Any + Send + Sync>,
		control: Option<Arc<RawCapControl>>,
		owner_cap: Option<CapId>,
	) -> ExportedCapInfo {
		let id = self.alloc_cap_id(&holder);
		let is_stream = server.interface_id() == crate::generated::bifrostlink::stream::INTERFACE_ID;
		let resumable = if server.is_resumable() {
			let rid = server.resume_id().unwrap_or_else(|| {
				let bytes: [u8; 16] = rand::random();
				bytes.to_vec()
			});
			Some((server.interface_id(), rid))
		} else {
			None
		};
		let scope_parent = if is_stream { owner_cap } else { None };
		let resume_bytes_for_hook = resumable.as_ref().map(|(_, r)| r.clone());
		if let Some(ctrl) = &control {
			let tx = self.tx.clone();
			let holder_hook = holder.clone();
			let rid_hook = resume_bytes_for_hook.clone();
			if let Some(already_revoked) = ctrl.add_hook(Box::new(move |reason| {
				let _ = tx.send(RootEvent::CapRevokeExported {
					holder: holder_hook.clone(),
					id: Some(id),
					resume_id: rid_hook.clone(),
					reason,
				});
			})) {
				let _ = self.tx.send(RootEvent::CapRevokeExported {
					holder: holder.clone(),
					id: Some(id),
					resume_id: resume_bytes_for_hook,
					reason: already_revoked,
				});
			}
		}
		if let Some(parent_id) = scope_parent
			&& let Some(parent) = self.exported_caps.get_mut(&(holder.clone(), parent_id))
		{
			parent.scoped_child_caps.insert(id);
		}
		self.exported_caps.insert(
			(holder, id),
			ExportedCap {
				refcount: 1,
				server,
				concrete,
				control,
				owner_cap: scope_parent,
				resumable: resumable.clone(),
				scoped_requests: HashSet::new(),
				scoped_child_caps: HashSet::new(),
				scoped_pipes: HashSet::new(),
			},
		);
		ExportedCapInfo { id, resumable }
	}

	fn reset_pipe_for_cap(&mut self, holder: &C::Address, id: ResourceId, reason: &str) {
		if let Some(pending) = self.pending_sessions.remove(&id) {
			drop(pending.accept);
		}
		if let Some(offered) = self.offered_pipes.remove(&id) {
			let _ = offered.outcome.send(Outcome::Failed(reason.to_owned()));
		}
		let key = SessionKey {
			peer: holder.clone(),
			id,
			role: Role::Offerer,
		};
		if let Some(shared) = self.sessions.remove(&key) {
			shared.update(|state| state.session.reset(reason.to_owned()));
		}
	}

	fn teardown_exported_cap(
		&mut self,
		holder: &C::Address,
		id: CapId,
		revoke_reason: Option<&WireError>,
		released: &mut Vec<Arc<dyn DynCapServer>>,
	) {
		let Some(cap) = self.exported_caps.remove(&(holder.clone(), id)) else {
			return;
		};
		if let Some(parent_id) = cap.owner_cap
			&& let Some(parent) = self.exported_caps.get_mut(&(holder.clone(), parent_id))
		{
			parent.scoped_child_caps.remove(&id);
		}
		let pipe_reason = match revoke_reason {
			Some(WireError::Failure(OwnedRpcFailure::Revoked(m))) => m.as_str(),
			Some(_) => "capability revoked",
			None => "capability released",
		};
		for rid in cap.scoped_requests {
			if let Some(req) = self.running_requests.remove(&(holder.clone(), rid.clone())) {
				req.abort.abort();
				if let Some(err) = revoke_reason {
					self.respond_wire_error(rid, holder.clone(), req.bulk, err.clone());
				} else {
					self.respond_failure(rid, holder.clone(), req.bulk, RpcFailure::Cancelled);
				}
			}
		}
		for child_id in cap.scoped_child_caps {
			self.teardown_exported_cap(holder, child_id, revoke_reason, released);
		}
		for pipe_id in cap.scoped_pipes {
			self.reset_pipe_for_cap(holder, pipe_id, pipe_reason);
		}
		if let Some(err) = revoke_reason {
			let now = self.clock.now();
			self.revoked_cap_ids.insert(
				(holder.clone(), id),
				RevokedTombstone {
					reason: err.clone(),
					expires_at: now + REVOKED_CAP_TOMBSTONE_TTL,
				},
			);
			if let Some((_, resume_id)) = cap.resumable {
				self.revoked_resume_ids.insert(
					(holder.clone(), resume_id),
					RevokedTombstone {
						reason: err.clone(),
						expires_at: now + self.cap_grace,
					},
				);
			}
			let out = internal::cap_revoke(holder, id, err.clone());
			self.deliver(out.to, out.message);
		}
		released.push(cap.server);
	}

	fn revoke_exported_cap(
		&mut self,
		holder: C::Address,
		id: Option<CapId>,
		resume_id: Option<Vec<u8>>,
		reason: WireError,
	) -> Vec<Arc<dyn DynCapServer>> {
		let mut released = Vec::new();
		if let Some(cap_id) = id
			&& self.exported_caps.contains_key(&(holder.clone(), cap_id))
		{
			self.teardown_exported_cap(&holder, cap_id, Some(&reason), &mut released);
		}
		if let Some(rid) = resume_id {
			// Also find by resume_id in case the cap was re-bound to a newer CapId after CapSync!
			let active_id = self
				.exported_caps
				.iter()
				.find(|((h, _), cap)| {
					*h == holder
						&& cap
							.resumable
							.as_ref()
							.is_some_and(|(_, r)| *r == rid)
				})
				.map(|((_, cid), _)| *cid);
			if let Some(cid) = active_id {
				self.teardown_exported_cap(&holder, cid, Some(&reason), &mut released);
			}
			if let Some(grace) = self.grace_caps.remove(&(holder.clone(), rid.clone())) {
				for pipe_id in grace.scoped_pipes {
					self.reset_pipe_for_cap(&holder, pipe_id, "capability revoked");
				}
				let now = self.clock.now();
				self.revoked_resume_ids.insert(
					(holder, rid),
					RevokedTombstone {
						reason,
						expires_at: now + self.cap_grace,
					},
				);
				released.push(grace.server);
			}
		}
		released
	}

	fn expire_grace_cap(
		&mut self,
		holder: C::Address,
		resume_id: Vec<u8>,
	) -> Vec<Arc<dyn DynCapServer>> {
		let now = self.clock.now();
		let expired = self
			.grace_caps
			.get(&(holder.clone(), resume_id.clone()))
			.is_some_and(|g| g.expires_at <= now);
		if !expired {
			return Vec::new();
		}
		let Some(grace) = self.grace_caps.remove(&(holder.clone(), resume_id)) else {
			return Vec::new();
		};
		for pipe_id in grace.scoped_pipes {
			self.reset_pipe_for_cap(&holder, pipe_id, "capability grace expired");
		}
		vec![grace.server]
	}

	fn sweep_expired_caps(&mut self) -> Vec<Arc<dyn DynCapServer>> {
		let now = self.clock.now();
		self.revoked_cap_ids.retain(|_, t| t.expires_at > now);
		self.revoked_resume_ids.retain(|_, t| t.expires_at > now);
		let expired_keys: Vec<(C::Address, Vec<u8>)> = self
			.grace_caps
			.iter()
			.filter(|(_, g)| g.expires_at <= now)
			.map(|(k, _)| k.clone())
			.collect();
		let mut released = Vec::new();
		for (holder, rid) in expired_keys {
			if let Some(grace) = self.grace_caps.remove(&(holder.clone(), rid)) {
				for pipe_id in grace.scoped_pipes {
					self.reset_pipe_for_cap(&holder, pipe_id, "capability grace expired");
				}
				released.push(grace.server);
			}
		}
		released
	}

	fn on_peer_reachable(&mut self, to: &C::Address) {
		let Some(entry) = self.remote_caps.get_mut(to) else {
			return;
		};
		if entry.sync_in_flight {
			return;
		}
		entry.by_resume.retain(|_, w| w.strong_count() > 0);
		let mut states = Vec::new();
		let mut req_entries = Vec::new();
		for weak in entry.by_resume.values() {
			if let Some(state) = weak.upgrade()
				&& let Some((interface_id, resume_id)) = &state.resumable
				&& matches!(state.lifecycle(), crate::cap::RemoteCapLifecycle::Detached)
			{
				req_entries.push(CapSyncEntry {
					interface_id: *interface_id,
					resume_id: resume_id.to_vec(),
				});
				states.push(state);
			}
		}
		if req_entries.is_empty() {
			return;
		}
		entry.sync_in_flight = true;
		let rid = self.next_request_id();
		let (tx_resp, rx_resp) = oneshot::channel();
		self.responses.insert(
			rid.clone(),
			PendingResponse {
				target: to.clone(),
				complete: tx_resp,
			},
		);
		let out = internal::cap_sync(to, &rid, req_entries);
		self.deliver(out.to, out.message);

		let this_weak = self.this.clone();
		let peer_addr = to.clone();
		tokio::spawn(async move {
			let outcome = rx_resp.await;
			let Some(rpc) = this_weak.upgrade() else {
				return;
			};
			match outcome {
				Ok(UnaryOutcome::Ok(body)) => {
					if let Ok(statuses) = internal::decode_cap_sync_response(&body) {
						let mut inner = rpc.write().expect("write");
						let peer_caps = inner.remote_caps.entry(peer_addr.clone()).or_default();
						peer_caps.sync_in_flight = false;
						for (state, status) in states.into_iter().zip(statuses) {
							match status {
								CapSyncStatus::Alive(new_id) => {
									peer_caps.by_id.insert(new_id, Arc::downgrade(&state));
									state.on_resumed(new_id);
								}
								CapSyncStatus::Dead(err) => {
									if let Some((_, rid)) = &state.resumable {
										peer_caps.by_resume.remove(rid.as_ref());
									}
									state.on_revoked(err);
								}
							}
						}
					} else {
						let mut inner = rpc.write().expect("write");
						if let Some(c) = inner.remote_caps.get_mut(&peer_addr) {
							c.sync_in_flight = false;
						}
					}
				}
				_ => {
					let mut inner = rpc.write().expect("write");
					if let Some(c) = inner.remote_caps.get_mut(&peer_addr) {
						c.sync_in_flight = false;
					}
				}
			}
		});
	}

	fn notify(
		&mut self,
		to: C::Address,
		target: CallTarget,
		method: u32,
		bulk: bool,
		encoded: Encoded,
	) {
		let lane = packet::request_lane(&self.me, &to, &target, bulk);
		let message = packet::request(
			&to,
			&target,
			method,
			None,
			bulk,
			TrackPromise::No,
			&encoded.body,
		);
		let resources = encoded.parked.iter().map(|(id, _)| *id).collect();
		self.handle_register_resources(RegisterResources {
			holder: to,
			items: encoded.parked,
		});
		let _ = spawn_pumps(encoded.pumps);
		self.tx
			.send(RootEvent::Send {
				out: message,
				lane,
				rid: None,
				resources,
			})
			.expect("not closed");
		drop(encoded.send_tokens);
	}

	fn handle_response(
		&mut self,
		from: C::Address,
		id: RequestId,
		status: ResponseStatus<'_>,
		raw: &Bytes,
	) {
		let Entry::Occupied(entry) = self.responses.entry(id.clone()) else {
			warn!("response for unknown or completed request: {id:?}");
			return;
		};
		let is_failure = matches!(status, ResponseStatus::Failed(_));
		if !is_failure && entry.get().target != from {
			warn!(
				"response to {id:?} came from {from:?} instead of {:?}",
				entry.get().target
			);
			return;
		}
		let outcome = match status {
			ResponseStatus::Ok(body) => UnaryOutcome::Ok(raw.slice_ref(body)),
			ResponseStatus::Thrown(t) => UnaryOutcome::Thrown {
				id: t.id,
				name: t.name.to_owned(),
				message: t.message.to_owned(),
				body: raw.slice_ref(t.body),
			},
			ResponseStatus::Failed(f) => UnaryOutcome::Failed(packet::failure_to_rpc_error(&f)),
		};
		let PendingResponse { complete, .. } = entry.remove();
		if complete.send(outcome).is_err() {
			warn!("failed to complete unary response");
		}
	}

	fn request_raw(
		&mut self,
		to: C::Address,
		target: CallTarget,
		method: u32,
		bulk: bool,
		track_promise: TrackPromise,
		encoded: Encoded,
	) -> (RequestId, oneshot::Receiver<UnaryOutcome>, Vec<AbortHandle>) {
		let id = self.next_request_id();

		let (complete, pending) = oneshot::channel();
		self.responses.insert(
			id.clone(),
			PendingResponse {
				target: to.clone(),
				complete,
			},
		);
		let lane = packet::request_lane(&self.me, &to, &target, bulk);
		let message = packet::request(
			&to,
			&target,
			method,
			Some(&id),
			bulk,
			track_promise,
			&encoded.body,
		);
		let resources = encoded.parked.iter().map(|(id, _)| *id).collect();
		self.handle_register_resources(RegisterResources {
			holder: to,
			items: encoded.parked,
		});
		let pumps = spawn_pumps(encoded.pumps);
		self.tx
			.send(RootEvent::Send {
				out: message,
				lane,
				rid: Some(id.clone()),
				resources,
			})
			.expect("not closed");
		drop(encoded.send_tokens);
		(id, pending, pumps)
	}

	fn request(
		&mut self,
		to: C::Address,
		service: u32,
		method: u32,
		bulk: bool,
		encoded: Encoded,
	) -> (oneshot::Receiver<UnaryOutcome>, CancelRequestGuard<C>) {
		let (id, pending, pumps) = self.request_raw(
			to.clone(),
			CallTarget::Service(service),
			method,
			bulk,
			TrackPromise::No,
			encoded,
		);
		(
			pending,
			CancelRequestGuard {
				tx: self.tx.clone(),
				to,
				rid: id,
				pumps,
				defused: false,
			},
		)
	}

	fn respond_failure(
		&mut self,
		rid: RequestId,
		to: C::Address,
		bulk: bool,
		failure: RpcFailure<'_>,
	) {
		let out = packet::response_failed(&rid, &to, bulk, &failure);
		if bulk {
			let lane = packet::response_lane(&self.me, &to, rid.0, true);
			self.tx
				.send(RootEvent::OutgoingOnLane { out, lane })
				.expect("not closed");
		} else {
			self.tx.send(out.into()).expect("not closed");
		}
	}

	fn respond_wire_error(
		&mut self,
		rid: RequestId,
		to: C::Address,
		bulk: bool,
		err: WireError,
	) {
		let out = handler_error_packet(&rid, &to, bulk, wire_error_to_handler_error(err));
		if bulk {
			let lane = packet::response_lane(&self.me, &to, rid.0, true);
			let _ = self.tx.send(RootEvent::OutgoingOnLane { out, lane });
		} else {
			let _ = self.tx.send(out.into());
		}
	}
	#[cfg(test)]
	fn add_direct(&mut self, to: C::Address, port: Port, rtt: Rtt) -> Result<(), AlreadyConnected> {
		if self.connection(&to).is_some() {
			return Err(AlreadyConnected(port));
		}
		self.connect(to, port, rtt);
		Ok(())
	}
	fn replace_direct(&mut self, to: C::Address, port: Port, rtt: Rtt) {
		self.remove_direct(to.clone());
		self.connect(to, port, rtt);
	}
	fn connect(&mut self, to: C::Address, port: Port, rtt: Rtt) {
		let connection = Connection::new(to.clone(), port, self.tx.clone(), self.index_capacity);
		self.connections.push(connection);
		let events = self.set.add_neighbor(to, rtt);
		self.apply(events);
	}

	fn apply(&mut self, events: Vec<RouteEvent<C::Address>>) {
		for event in events {
			match event {
				RouteEvent::Reachable(to) => {
					self.broker.reachable(&to, self.clock.now());
					self.inband_carrier_up(&to);
					self.on_peer_reachable(&to);
					self.notify_reachability(&to, Reachability::Reachable);
					self.tx
						.send(RootEvent::NotifyConnectionWaiters(to))
						.expect("not closed");
				}
				RouteEvent::Unreachable(to) => {
					self.on_unreachable(to.clone());
					self.notify_reachability(&to, Reachability::Unreachable);
				}
				RouteEvent::Advertise {
					neighbor,
					to,
					rtt,
					path,
				} => self.advertise(neighbor, to, rtt, path),
				RouteEvent::Update {
					neighbor,
					to,
					rtt,
					path,
				} => {
					let Some(connection) = self.connection(&neighbor) else {
						continue;
					};
					let Some(index) = connection.outbox.assigned(&to) else {
						continue;
					};
					self.send_route(internal::update_forwarded(&neighbor, index, rtt, &path));
				}
				RouteEvent::Withdraw { neighbor, to } => self.withdraw(neighbor, to),
			}
		}
	}
	fn notify_reachability(&mut self, to: &C::Address, reachable: Reachability) {
		self.reachability
			.retain(|listener| listener.send((to.clone(), reachable)).is_ok());
	}
	fn reexport(&mut self, neighbor: Option<&C::Address>) {
		let events = self.set.reexport(neighbor);
		self.apply(events);
	}
	fn set_export_filter(&mut self, filter: ExportPolicy<C::Address>) {
		self.set
			.set_export(export_policy::<C>(self.me.clone(), Some(filter)));
		self.reexport(None);
	}
	fn advertise(&self, neighbor: C::Address, to: C::Address, rtt: Rtt, path: Vec<C::Address>) {
		let Some(connection) = self.connection(&neighbor) else {
			return;
		};
		let Some(index) = connection.outbox.assign(to.clone()) else {
			warn!("no free address index for {neighbor:?}, route to {to:?} waits for one");
			return;
		};
		self.send_route(internal::add_forwarded(&neighbor, index, &to, rtt, &path));
	}
	fn withdraw(&mut self, neighbor: C::Address, to: C::Address) {
		let Some(withdrawn) = self
			.connection(&neighbor)
			.and_then(|c| c.outbox.withdraw(&to))
		else {
			return;
		};
		let (index, _) = withdrawn;
		let rid = self.next_request_id();
		if let Some(connection) = self.connections.iter_mut().find(|c| c.address == neighbor) {
			connection.acks.insert(rid.clone(), withdrawn);
		}
		self.send_route(internal::remove_forwarded(&neighbor, index, &rid));
	}
	fn acked(&mut self, neighbor: &C::Address, rid: &RequestId) -> bool {
		let Some(connection) = self.connections.iter_mut().find(|c| c.address == *neighbor) else {
			return false;
		};
		let Some((index, flushed)) = connection.acks.remove(rid) else {
			return false;
		};
		let outbox = connection.outbox.clone();
		let tx = self.tx.clone();
		tokio::spawn(async move {
			if flushed.await.is_ok() {
				let _ = tx.send(RootEvent::IndexDrained { outbox, index });
			}
		});
		true
	}
	fn index_drained(&mut self, outbox: Arc<Outbox<C::Address>>, index: u16) {
		let Some(neighbor) = self
			.connections
			.iter()
			.find(|c| Arc::ptr_eq(&c.outbox, &outbox))
			.map(|c| c.address.clone())
		else {
			return;
		};
		let mut index = index;
		while let Some((to, reused)) = outbox.release(index) {
			if let Some((rtt, path)) = self.set.told(&neighbor, &to) {
				self.send_route(internal::add_forwarded(&neighbor, reused, &to, rtt, &path));
				return;
			}
			let Some((unused, _)) = outbox.withdraw(&to) else {
				return;
			};
			index = unused;
		}
	}
	fn removed_forwarded(&mut self, source: C::Address, index: u16, rid: RequestId) {
		let Some(outbox) = self.connection(&source).map(|c| c.outbox.clone()) else {
			return;
		};
		let (to, flushed) = outbox.forget(index);
		match to {
			Some(to) if self.set.learned_from(&source, &to) => {
				let events = self.set.withdrawn(source.clone(), to);
				self.apply(events);
			}
			Some(to) => debug!("{source:?} withdrew the refused route to {to:?}"),
			None => warn!("{source:?} withdrew unknown address index {index}"),
		}
		tokio::spawn(async move {
			if flushed.await.is_err() {
				return;
			}
			let ack = packet::response_ok(&rid, &source, false, &[]);
			let _ = outbox.push(ack.message, Lane::Control);
		});
	}
	fn next_request_id(&mut self) -> RequestId {
		loop {
			self.last_request_id = self.last_request_id % MAX_REQUEST_ID + 1;
			let id = RequestId(self.last_request_id);
			let acking = self.connections.iter().any(|c| c.acks.contains_key(&id));
			if !acking && !self.responses.contains_key(&id) {
				return id;
			}
		}
	}
	fn send_route(&self, message: OutgoingMessage<C::Address>) {
		let Some(connection) = self.connection(&message.to) else {
			return;
		};
		if connection
			.outbox
			.push(message.message, Lane::Control)
			.is_err()
		{
			debug!(
				"route update for {:?} lost: port closed",
				connection.address
			);
		}
	}
	fn rendezvous_send(&mut self, to: C::Address, message: Message<C::Address>) {
		if to == self.me {
			self.rendezvous(to, message);
		} else {
			let _ = self.tx.send(internal::rendezvous(&to, &message).into());
		}
	}
	fn rendezvous_all(&mut self, out: Vec<(C::Address, Message<C::Address>)>) {
		for (to, message) in out {
			self.rendezvous_send(to, message);
		}
	}
	fn rendezvous(&mut self, source: C::Address, message: Message<C::Address>) {
		match message {
			Message::Join { token, offerer } => {
				let out = self.broker.join(source, token, offerer);
				self.rendezvous_all(out);
			}
			Message::Offer { token, handle } => {
				let out = self.broker.offer(&source, token, handle);
				self.rendezvous_all(out);
			}
			Message::Leave { token, offerer } => {
				let out = self.broker.leave(&source, token, offerer);
				self.rendezvous_all(out);
			}
			Message::Release { id } => self.broker.release(&source, id),
			Message::Joined {
				token,
				offerer,
				peer,
				handle,
			} => {
				let local = peer == self.me;
				let waiting = self
					.joins
					.get(&(token, offerer))
					.is_some_and(|wait| wait.rendezvous == source);
				if !waiting {
					debug!("pipe end joined by {source:?} is not waiting here");
					if local {
						if self.local_halves.remove(&token).is_none() {
							self.local_halves.insert(token, None);
						}
					} else if let Some(handle) = handle {
						self.refuse_offer(&peer, handle.id);
					}
					return;
				}
				let wait = self.joins.remove(&(token, offerer)).expect("checked");
				let joined = if local {
					Joined::Local(PipeStream::new(match self.local_halves.remove(&token) {
						Some(Some(half)) => half,
						Some(None) => tokio::io::duplex(LOCAL_PIPE_BUFFER).0,
						None => {
							let (ours, theirs) = tokio::io::duplex(LOCAL_PIPE_BUFFER);
							self.local_halves.insert(token, Some(theirs));
							ours
						}
					}))
				} else {
					Joined::Peer { peer, handle }
				};
				if let Err(Ok(Joined::Peer {
					peer,
					handle: Some(handle),
				})) = wait.tx.send(Ok(joined))
				{
					debug!("pipe end joined by {source:?} stopped waiting");
					self.refuse_offer(&peer, handle.id);
				}
			}
			Message::JoinFailed {
				token,
				offerer,
				error,
			} => {
				let waiting = self
					.joins
					.get(&(token, offerer))
					.is_some_and(|wait| wait.rendezvous == source);
				if waiting {
					let wait = self.joins.remove(&(token, offerer)).expect("checked");
					let _ = wait.tx.send(Err(error));
				}
			}
		}
	}
	fn refuse_offer(&self, peer: &C::Address, id: ResourceId) {
		let _ = self.tx.send(offer_refusal(peer, id).into());
	}
	fn pipe_settled(&mut self, peer: C::Address, id: ResourceId) {
		let key = SessionKey {
			peer,
			id,
			role: Role::Offerer,
		};
		if self.sessions.contains_key(&key) {
			return;
		}
		if let Some(rendezvous) = self.brokered_sessions.remove(&key) {
			self.rendezvous_send(rendezvous, Message::Release { id });
		}
	}
	fn pipe_transit_granted(
		&self,
		sender: &C::Address,
		receiver: &C::Address,
		service: u32,
		method: u32,
		body: &Bytes,
	) -> bool {
		if service != internal::ID {
			return false;
		}
		match internal::decode::<C::Address>(method, body) {
			Ok(Incoming::PipeFrame {
				id,
				from_offerer: true,
				..
			}) => self.broker.allows(sender, receiver, id),
			Ok(
				Incoming::PipeFrame { id, .. }
				| Incoming::PipeConnected { id, .. }
				| Incoming::PipeFailed { id, .. },
			) => self.broker.allows(receiver, sender, id),
			_ => false,
		}
	}
	fn refuse_pipe_frame(
		&self,
		sender: &C::Address,
		receiver: &C::Address,
		service: u32,
		method: u32,
		body: &Bytes,
	) {
		if service != internal::ID {
			return;
		}
		let Ok(Incoming::PipeFrame {
			id,
			from_offerer,
			frame,
		}) = internal::decode::<C::Address>(method, body)
		else {
			return;
		};
		if matches!(frame, PipeFrame::Reset(_)) {
			return;
		}
		let Some(outbox) = self.outbox_for(sender) else {
			return;
		};
		let reset = PipeFrame::Reset("the pipe is not brokered here anymore".to_owned());
		let reply = internal::pipe_frame(sender, id, !from_offerer, &reset).message;
		let addressing = Addressing::Transit {
			sender: receiver,
			receiver: sender,
		};
		let _ = outbox.route(reply, addressing, Lane::Control);
	}
	fn on_unreachable(&mut self, to: C::Address) {
		let out = self.broker.unreachable(&to, self.clock.now());
		self.rendezvous_all(out);
		let orphaned: Vec<(Token, bool)> = self
			.joins
			.iter()
			.filter(|(_, wait)| wait.rendezvous == to)
			.map(|(key, _)| *key)
			.collect();
		for key in orphaned {
			if let Some(wait) = self.joins.remove(&key) {
				let _ = wait
					.tx
					.send(Err("the pipe's rendezvous became unreachable".to_owned()));
			}
		}
		self.brokered_sessions
			.retain(|_, rendezvous| *rendezvous != to);
		self.inband_carrier_down(&to);
		self.responses.retain(|_, pending| pending.target != to);
		// Abort all in-flight cancellable unary requests and active streams from `to`.
		let dead_requests: Vec<(C::Address, RequestId)> = self
			.running_requests
			.keys()
			.filter(|(sender, _)| *sender == to)
			.cloned()
			.collect();
		for key in dead_requests {
			if let Some(req) = self.running_requests.remove(&key) {
				req.abort.abort();
			}
		}
		// Detach all client-side remote capability handles targeting `to`.
		if let Some(entry) = self.remote_caps.get_mut(&to) {
			entry.sync_in_flight = false;
			let mut detached = Vec::new();
			for weak in entry.by_id.values() {
				if let Some(st) = weak.upgrade() {
					detached.push(st);
				}
			}
			entry.by_id.clear();
			for st in detached {
				st.on_disconnect();
			}
			entry.by_resume.retain(|_, w| w.strong_count() > 0);
		}
		self.offered_pipes.retain(|_, pipe| {
			if pipe.peer != to {
				return true;
			}
			let _ = pipe.outcome.send(Outcome::Unreachable);
			false
		});
		let cleanups: Vec<Cleanup> = {
			let dead: Vec<ResourceId> = self
				.resources
				.iter()
				.filter(|(_, (holder, _))| *holder == to)
				.map(|(id, _)| *id)
				.collect();
			dead.into_iter()
				.filter_map(|id| self.resources.remove(&id).map(|(_, c)| c))
				.collect()
		};
		for cleanup in cleanups {
			cleanup();
		}
		// Partition exported capabilities for `to`:
		// - Resumable caps move to the grace table (preserving scoped Pipes; dropping ephemeral child streams).
		// - Non-resumable caps tear down immediately (resetting scoped Pipes and invoking on_release).
		let dead_caps: Vec<CapId> = self
			.exported_caps
			.keys()
			.filter(|(holder, _)| *holder == to)
			.map(|(_, id)| *id)
			.collect();
		let mut released_servers = Vec::new();
		let now = self.clock.now();
		for cap_id in dead_caps {
			let is_resumable = self
				.exported_caps
				.get(&(to.clone(), cap_id))
				.is_some_and(|c| c.resumable.is_some());
			if is_resumable {
				let Some(cap) = self.exported_caps.remove(&(to.clone(), cap_id)) else {
					continue;
				};
				for child_id in cap.scoped_child_caps {
					self.teardown_exported_cap(&to, child_id, None, &mut released_servers);
				}
				if let Some((interface_id, resume_id)) = cap.resumable {
					let expires_at = now + self.cap_grace;
					self.grace_caps.insert(
						(to.clone(), resume_id.clone()),
						GraceCap {
							interface_id,
							resume_id: resume_id.clone(),
							server: cap.server,
							concrete: cap.concrete,
							control: cap.control,
							scoped_pipes: cap.scoped_pipes,
							expires_at,
						},
					);
					let clock = self.clock.clone();
					let tx = self.tx.clone();
					let holder = to.clone();
					tokio::spawn(async move {
						clock.sleep_until(expires_at).await;
						let _ = tx.send(RootEvent::GraceExpire { holder, resume_id });
					});
				}
			} else {
				self.teardown_exported_cap(&to, cap_id, None, &mut released_servers);
			}
		}
		let dead_promises: Vec<(C::Address, RequestId)> = self
			.promises
			.keys()
			.filter(|(caller, _)| *caller == to)
			.cloned()
			.collect();
		for key in dead_promises {
			if let Some(PromiseSlot::Pending { arg_waiters, .. }) = self.promises.remove(&key) {
				for (_, w) in arg_waiters {
					w.fail(wire_error_broken("peer disconnected"));
				}
			}
		}
		// Fire `on_release` callbacks asynchronously to avoid re-entering `RpcInner` lock.
		if !released_servers.is_empty() {
			tokio::spawn(async move {
				for s in released_servers {
					s.on_release();
				}
			});
		}
	}
	fn received_cap_release(&mut self, source: C::Address, id: CapId, count: u32) {
		if count == 0 {
			return;
		}
		let should_teardown = if let Entry::Occupied(mut e) =
			self.exported_caps.entry((source.clone(), id))
		{
			let entry = e.get_mut();
			entry.refcount = entry.refcount.saturating_sub(count);
			entry.refcount == 0
		} else {
			false
		};
		if should_teardown {
			let mut released = Vec::new();
			self.teardown_exported_cap(&source, id, None, &mut released);
			if !released.is_empty() {
				tokio::spawn(async move {
					for s in released {
						s.on_release();
					}
				});
			}
		}
	}
	fn received_cap_revoke(&mut self, source: C::Address, id: CapId, reason: WireError) {
		if let Some(entry) = self.remote_caps.get_mut(&source)
			&& let Some(weak) = entry.by_id.remove(&id)
			&& let Some(state) = weak.upgrade()
		{
			if let Some((_, rid)) = &state.resumable {
				entry.by_resume.remove(rid.as_ref());
			}
			state.on_revoked(reason);
		}
	}
	fn received_finish_promise(&mut self, source: C::Address, rid: RequestId) {
		if let Some(PromiseSlot::Pending { arg_waiters, .. }) = self.promises.remove(&(source, rid))
		{
			for (_, w) in arg_waiters {
				w.fail(wire_error_broken("promise finished before resolving"));
			}
		}
	}
	fn received_cancel_request(&mut self, source: C::Address, rid: RequestId) {
		if let Some(req) = self.running_requests.remove(&(source.clone(), rid.clone())) {
			if let Some(cap_id) = req.owner_cap
				&& let Some(cap) = self.exported_caps.get_mut(&(source, cap_id))
			{
				cap.scoped_requests.remove(&rid);
			}
			req.abort.abort();
		}
	}
	fn received_resource_dropped(&mut self, source: C::Address, id: ResourceId) {
		let cleanup = {
			match self.resources.remove(&id) {
				Some((holder, cleanup)) if holder == source => Some(cleanup),
				Some((holder, cleanup)) => {
					self.resources.insert(id, (holder, cleanup));
					warn!("ResourceDropped from non-holder {source:?}");
					None
				}
				None => None,
			}
		};
		if let Some(cleanup) = cleanup {
			cleanup();
		}
	}

	fn handle_internal(&mut self, source: C::Address, incoming: Incoming<C::Address>) {
		match incoming {
			Incoming::AddForwarded { .. }
			| Incoming::UpdateForwarded { .. }
			| Incoming::RemoveForwarded { .. } => return,
			Incoming::CancelRequest { rid } => {
				self.received_cancel_request(source, rid);
				return;
			}
			Incoming::CapRelease { id, count } => {
				self.received_cap_release(source, id, count);
				return;
			}
			Incoming::CapRevoke { id, reason } => {
				self.received_cap_revoke(source, id, reason);
				return;
			}
			Incoming::CapSync { .. } => return,
			Incoming::FinishPromise { rid } => {
				self.received_finish_promise(source, rid);
				return;
			}
			Incoming::ResourceDropped { id } => {
				self.received_resource_dropped(source, id);
				return;
			}
			Incoming::PipeConnected { id, provider } => {
				self.received_pipe_outcome(source, id, Outcome::Connected(provider));
				return;
			}
			Incoming::PipeFrame {
				id,
				from_offerer,
				frame,
			} => {
				self.received_pipe_frame(source, id, from_offerer, frame);
				return;
			}
			Incoming::Datagram { .. } => return,
			Incoming::Rendezvous(message) => {
				self.rendezvous(source, message);
				return;
			}
			Incoming::PipeFailed { id, error } => {
				self.received_pipe_outcome(source, id, Outcome::Failed(error));
			}
		}
	}
	fn handle_route(
		&mut self,
		source: C::Address,
		link: &Outbox<C::Address>,
		incoming: Incoming<C::Address>,
		rid: Option<RequestId>,
	) {
		let events = match (incoming, rid) {
			(
				Incoming::AddForwarded {
					index,
					to,
					rtt,
					path,
				},
				None,
			) => {
				if !link.learn(index, to.clone()) {
					warn!("{source:?} advertised {to:?} under unusable address index {index}");
					return;
				}
				if !C::import_route(&self.me, &source, &to, &path) {
					debug!("refused the route to {to:?} advertised by {source:?}");
					return;
				}
				self.set.advertised(source, to, rtt, path)
			}
			(Incoming::UpdateForwarded { index, rtt, path }, None) => {
				let Some(to) = link.learned(index) else {
					warn!("{source:?} updated unknown address index {index}");
					return;
				};
				let known = self.set.learned_from(&source, &to);
				match (C::import_route(&self.me, &source, &to, &path), known) {
					(true, true) => self.set.updated(source, to, rtt, path),
					(true, false) => self.set.advertised(source, to, rtt, path),
					(false, true) => {
						debug!("refused the updated route to {to:?} from {source:?}");
						self.set.withdrawn(source, to)
					}
					(false, false) => {
						debug!("refused the route to {to:?} updated by {source:?}");
						return;
					}
				}
			}
			(Incoming::RemoveForwarded { index }, Some(rid)) => {
				self.removed_forwarded(source, index, rid);
				return;
			}
			_ => {
				warn!("{source:?} sent a malformed route message");
				return;
			}
		};
		self.apply(events);
	}
	fn received_pipe_outcome(&mut self, source: C::Address, id: ResourceId, outcome: Outcome) {
		match self.offered_pipes.entry(id) {
			Entry::Occupied(e) if e.get().peer == source => {
				let _ = e.remove().outcome.send(outcome);
			}
			Entry::Occupied(_) => {
				warn!("pipe {id:?} outcome from {source:?}, which it wasn't offered to")
			}
			Entry::Vacant(_) => {
				debug!("pipe {id:?} outcome from {source:?} arrived after it was settled")
			}
		}
	}
	pub(crate) fn outbox_for(&self, peer: &C::Address) -> Option<Arc<Outbox<C::Address>>> {
		self.forwarder_for(peer).map(|c| c.outbox.clone())
	}
	pub(crate) fn pipe_carriers_to_open(
		&self,
		peer: &C::Address,
	) -> Vec<(&'static str, u8, Arc<dyn PipeCarrier<C>>)> {
		self.pipe_carriers
			.iter()
			.filter(|(name, ..)| self.carrier_available.get(&(*name, peer.clone())) == Some(&true))
			.cloned()
			.collect()
	}
	pub(crate) fn pipe_carrier_usable(&self, name: &'static str, peer: &C::Address) -> bool {
		self.carrier_available
			.get(&(name, peer.clone()))
			.copied()
			.unwrap_or(true)
	}
	#[cfg(all(test, madsim))]
	pub(crate) fn sessions_retransmitted(&self) -> u64 {
		self.sessions.values().map(|s| s.retransmitted()).sum()
	}
	#[cfg(all(test, madsim))]
	pub(crate) fn revoke_pipe_grants(&mut self) {
		self.broker.revoke();
	}
	#[cfg(all(test, madsim))]
	pub(crate) fn rendezvous_empty(&self) -> bool {
		self.broker.is_empty()
			&& self.joins.is_empty()
			&& self.local_halves.is_empty()
			&& self.brokered_sessions.is_empty()
	}
	#[cfg(test)]
	pub(crate) fn sessions_empty(&self) -> bool {
		self.sessions.is_empty() && self.pending_sessions.is_empty()
	}
	pub(crate) fn remove_session(&mut self, key: &SessionKey<C::Address>) {
		self.sessions.remove(key);
		if let Some(rendezvous) = self.brokered_sessions.remove(key) {
			self.rendezvous_send(rendezvous, Message::Release { id: key.id });
		}
	}
	fn start_session(
		&mut self,
		key: SessionKey<C::Address>,
		hint: &str,
		first: Option<PipeFrame>,
	) -> Arc<Shared> {
		let now = self.clock.now();
		let shared = Shared::new(self.session_config.clone(), now, self.clock.clone());
		let routable = self.outbox_for(&key.peer).is_some();
		shared.update(|state| {
			if routable {
				state.session.carrier_up(INBAND, INBAND_RANK, true);
			}
			match first {
				Some(frame) => state.session.handle(frame, now),
				None => state.session.hello(),
			}
		});
		self.sessions.insert(key.clone(), shared.clone());
		driver::spawn(
			shared.clone(),
			Link {
				rpc: self.this.clone(),
				key,
				hint: hint.to_owned(),
			},
		);
		shared
	}
	fn inband_carrier_up(&self, peer: &C::Address) {
		for (key, shared) in &self.sessions {
			if key.peer == *peer {
				shared.update(|state| state.session.carrier_up(INBAND, INBAND_RANK, true));
			}
		}
	}
	fn inband_carrier_down(&self, peer: &C::Address) {
		let now = self.clock.now();
		for (key, shared) in &self.sessions {
			if key.peer == *peer {
				shared.update(|state| state.session.carrier_down(INBAND, now));
			}
		}
	}
	fn received_pipe_frame(
		&mut self,
		source: C::Address,
		id: ResourceId,
		from_offerer: bool,
		frame: PipeFrame,
	) {
		let role = if from_offerer {
			Role::Connector
		} else {
			Role::Offerer
		};
		let key = SessionKey {
			peer: source.clone(),
			id,
			role,
		};
		if let Some(shared) = self.sessions.get(&key) {
			let now = self.clock.now();
			shared.update(|state| state.session.handle(frame, now));
			return;
		}
		if role == Role::Offerer {
			match self.pending_sessions.remove(&id) {
				Some(pending) if pending.peer == source => {
					let shared = self.start_session(key.clone(), &pending.hint, Some(frame));
					if pending.accept.send(shared.stream()).is_ok() {
						return;
					}
					self.sessions.remove(&key);
					shared.update(|state| state.session.reset("pipe abandoned".to_owned()));
					return;
				}
				Some(pending) => {
					warn!("pipe {id:?} frame from {source:?}, which it wasn't offered to");
					self.pending_sessions.insert(id, pending);
					return;
				}
				None => {}
			}
		}
		if matches!(frame, PipeFrame::Reset(_)) {
			return;
		}
		let reply = internal::pipe_frame(
			&source,
			id,
			!from_offerer,
			&PipeFrame::Reset("no such pipe".to_owned()),
		);
		let _ = self.tx.send(reply.into());
	}
	fn add_pipe_carrier(&mut self, name: &'static str, rank: u8, carrier: Arc<dyn PipeCarrier<C>>) {
		assert!(
			self.pipe_carriers.iter().all(|(n, ..)| *n != name),
			"pipe carrier {name} is already registered"
		);
		self.pipe_carriers.push((name, rank, carrier));
	}
	fn set_pipe_carrier_available(
		&mut self,
		name: &'static str,
		peer: &C::Address,
		available: bool,
	) {
		self.carrier_available
			.insert((name, peer.clone()), available);
		for (key, shared) in &self.sessions {
			if key.peer == *peer {
				shared.set_usable(name, available);
			}
		}
	}
	fn add_pipe_provider(
		&mut self,
		name: &'static str,
		priority: i32,
		provider: Arc<dyn PipeProvider<C>>,
	) {
		assert!(
			self.pipe_providers.iter().all(|(n, ..)| *n != name),
			"pipe provider {name} is already registered"
		);
		self.pipe_providers.push((name, priority, provider));
		self.pipe_providers
			.sort_by_key(|(_, priority, _)| std::cmp::Reverse(*priority));
	}
	pub fn handle_register_resources(&mut self, reg: RegisterResources<C::Address>) {
		for (id, cleanup) in reg.items {
			self.resources.insert(id, (reg.holder.clone(), cleanup));
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reachability {
	Reachable,
	Unreachable,
}

fn handler_error_packet<A: AddressT>(
	rid: &RequestId,
	to: &A,
	bulk: bool,
	err: HandlerError,
) -> OutgoingMessage<A> {
	match err {
		HandlerError::Thrown {
			id,
			name,
			message,
			body,
		} => packet::response_thrown(rid, to, bulk, id, &name, &message, &body),
		HandlerError::BadRequest(msg) => {
			let f = RpcFailure::BadRequest(&msg);
			packet::response_failed(rid, to, bulk, &f)
		}
		HandlerError::Rpc(rpc_err) => {
			let msg;
			let f = match &rpc_err {
				RpcError::Cancelled => RpcFailure::Cancelled,
				RpcError::UnknownService => RpcFailure::UnknownService,
				RpcError::UnknownMethod => RpcFailure::UnknownMethod,
				RpcError::UnknownCapability => RpcFailure::UnknownCapability,
				RpcError::BrokenPromise(s) => RpcFailure::BrokenPromise(s),
				RpcError::BadRequest(s) => RpcFailure::BadRequest(s),
				RpcError::Protocol(s) => RpcFailure::Protocol(s),
				RpcError::Revoked(s) => RpcFailure::Revoked(s),
				RpcError::Lagged => RpcFailure::Lagged,
				RpcError::Expired => RpcFailure::Expired,
				other => {
					msg = other.to_string();
					RpcFailure::Internal(&msg)
				}
			};
			packet::response_failed(rid, to, bulk, &f)
		}
	}
}

fn resolve_promise_slot<C: Config>(
	inner: &Arc<RwLock<RpcInner<C>>>,
	me: &C::Address,
	tx: &Sender<RootEvent<C::Address>>,
	caller: C::Address,
	rid: RequestId,
	outcome: Result<HashMap<Vec<u32>, CapHandle>, WireError>,
) {
	match outcome {
		Ok(map) => {
			let taken = {
				let mut guard = inner.write().expect("write");
				match guard.promises.get_mut(&(caller.clone(), rid.clone())) {
					Some(slot) if matches!(slot, PromiseSlot::Pending { .. }) => {
						let prev = std::mem::replace(slot, PromiseSlot::Resolved(map.clone()));
						match prev {
							PromiseSlot::Pending {
								queued,
								arg_waiters,
							} => Some((queued, arg_waiters)),
							_ => unreachable!(),
						}
					}
					_ => None,
				}
			};
			let Some((queued, arg_waiters)) = taken else {
				return;
			};
			for (path, waiter) in arg_waiters {
				match map.get(&path) {
					Some(cap) => waiter.resolve(cap.clone()),
					None => waiter.fail(wire_error_broken("missing capability at promise path")),
				}
			}
			for q in queued {
				match map.get(&q.path) {
					Some(cap) => {
						dispatch_cap_handle(
							inner.clone(),
							me.clone(),
							tx.clone(),
							q.sender,
							cap.clone(),
							q.method,
							q.rid,
							q.bulk,
							q.track_promise,
							q.body,
						);
					}
					None => {
						let reason = wire_error_broken("missing capability at promise path");
						if let Some(q_rid) = q.rid {
							inner.write().expect("write").respond_wire_error(
								q_rid.clone(),
								q.sender.clone(),
								q.bulk,
								reason.clone(),
							);
							if q.track_promise == TrackPromise::Yes {
								fail_promise_slots(inner, q.sender, q_rid, reason);
							}
						}
					}
				}
			}
		}
		Err(reason) => fail_promise_slots(inner, caller, rid, reason),
	}
}

fn fail_promise_slots<C: Config>(
	inner: &Arc<RwLock<RpcInner<C>>>,
	caller: C::Address,
	rid: RequestId,
	reason: WireError,
) {
	let mut worklist = VecDeque::new();
	worklist.push_back((caller, rid, reason));
	while let Some((caller, rid, reason)) = worklist.pop_front() {
		let taken = {
			let mut guard = inner.write().expect("write");
			match guard.promises.get_mut(&(caller.clone(), rid.clone())) {
				Some(slot) if matches!(slot, PromiseSlot::Pending { .. }) => {
					let prev = std::mem::replace(slot, PromiseSlot::Failed(reason.clone()));
					match prev {
						PromiseSlot::Pending {
							queued,
							arg_waiters,
						} => Some((queued, arg_waiters)),
						_ => unreachable!(),
					}
				}
				_ => None,
			}
		};
		let Some((queued, arg_waiters)) = taken else {
			continue;
		};
		for (_, waiter) in arg_waiters {
			waiter.fail(reason.clone());
		}
		for q in queued {
			if let Some(q_rid) = q.rid {
				inner.write().expect("write").respond_wire_error(
					q_rid.clone(),
					q.sender.clone(),
					q.bulk,
					reason.clone(),
				);
				if q.track_promise == TrackPromise::Yes {
					worklist.push_back((q.sender, q_rid, reason.clone()));
				}
			}
		}
	}
}

#[allow(clippy::too_many_arguments)]
fn dispatch_cap_handle<C: Config>(
	inner: Arc<RwLock<RpcInner<C>>>,
	me: C::Address,
	tx: Sender<RootEvent<C::Address>>,
	sender: C::Address,
	cap: CapHandle,
	method: u32,
	rid: Option<RequestId>,
	bulk: bool,
	track_promise: TrackPromise,
	body: Bytes,
) {
	let server: Arc<dyn DynCapServer> = match cap.as_local_server() {
		Some(s) => s,
		None => Arc::new(ProxyCapServer(cap)),
	};
	dispatch_cap_server(
		inner,
		me,
		tx,
		sender,
		None,
		server,
		method,
		rid,
		bulk,
		track_promise,
		body,
	);
}

#[allow(clippy::too_many_arguments)]
fn dispatch_cap_server<C: Config>(
	inner: Arc<RwLock<RpcInner<C>>>,
	me: C::Address,
	tx: Sender<RootEvent<C::Address>>,
	sender: C::Address,
	owner_cap: Option<CapId>,
	server: Arc<dyn DynCapServer>,
	method: u32,
	rid: Option<RequestId>,
	bulk: bool,
	track_promise: TrackPromise,
	body: Bytes,
) {
	let flags = server.method_flags(method);
	let resource_ids = inner.read().expect("read").resource_ids.clone();
	let peer_dyn = peer_host::<C>(
		Arc::downgrade(&inner),
		sender.clone(),
		tx.clone(),
		resource_ids,
	);
	let call = DynCall::remote(peer_dyn, owner_cap, body, track_promise, bulk);
	match (flags, rid) {
		(Some(CapMethodFlags::Request { .. } | CapMethodFlags::Proxy), Some(rid)) => {
			let cancel = matches!(
				flags,
				Some(CapMethodFlags::Request { cancel: true, .. } | CapMethodFlags::Proxy)
			);
			let resp_bulk = bulk
				|| matches!(flags, Some(CapMethodFlags::Request { bulk: true, .. }));
			let handler_task = tokio::task::spawn(server.dispatch_request(method, call));
			if cancel || owner_cap.is_some() {
				let abort = handler_task.abort_handle();
				let mut guard = inner.write().expect("write");
				guard.running_requests.insert(
					(sender.clone(), rid.clone()),
					RunningRequest {
						abort,
						bulk: resp_bulk,
						owner_cap,
					},
				);
				if let Some(cap_id) = owner_cap
					&& let Some(cap) = guard.exported_caps.get_mut(&(sender.clone(), cap_id))
				{
					cap.scoped_requests.insert(rid.clone());
				}
			}
			tokio::task::spawn(async move {
				let result = handler_task.await;
				let (response, parked, pumps, send_tokens, promise_outcome) = match result {
					Ok(Ok(encoded)) => {
						let map: HashMap<Vec<u32>, CapHandle> =
							encoded.promise_caps.into_iter().collect();
						(
							Some(packet::response_ok(&rid, &sender, resp_bulk, &encoded.body)),
							encoded.parked,
							encoded.pumps,
							encoded.send_tokens,
							Ok(map),
						)
					}
					Ok(Err(e)) => {
						let reason = e.to_wire_error();
						(
							Some(handler_error_packet(&rid, &sender, resp_bulk, e)),
							vec![],
							vec![],
							vec![],
							Err(reason),
						)
					}
					Err(join_err) if join_err.is_cancelled() => (
						None,
						vec![],
						vec![],
						vec![],
						Err(WireError::Failure(OwnedRpcFailure::Cancelled)),
					),
					Err(join_err) => {
						warn!("capability request handler panicked: {join_err}");
						(
							Some(packet::response_failed(
								&rid,
								&sender,
								resp_bulk,
								&RpcFailure::Internal("handler panicked"),
							)),
							vec![],
							vec![],
							vec![],
							Err(WireError::Failure(OwnedRpcFailure::Internal(
								"handler panicked".to_owned(),
							))),
						)
					}
				};
				{
					let mut guard = inner.write().expect("write");
					guard
						.running_requests
						.remove(&(sender.clone(), rid.clone()));
					if let Some(cap_id) = owner_cap
						&& let Some(cap) = guard.exported_caps.get_mut(&(sender.clone(), cap_id))
					{
						cap.scoped_requests.remove(&rid);
					}
					guard.handle_register_resources(RegisterResources {
						holder: sender.clone(),
						items: parked,
					});
				}
				if let Some(response) = response {
					let send_res = if resp_bulk {
						let lane = match owner_cap {
							Some(cid) => packet::bulk_lane(&me, &sender, (1u8, cid.0)),
							None => packet::response_lane(&me, &sender, rid.0, true),
						};
						tx.send(RootEvent::OutgoingOnLane {
							out: response,
							lane,
						})
					} else {
						tx.send(response.into())
					};
					if send_res.is_err() {
						warn!("failed to send capability response");
					} else {
						drop(send_tokens);
						let _ = spawn_pumps(pumps);
					}
				} else {
					drop(send_tokens);
				}
				if track_promise == TrackPromise::Yes {
					resolve_promise_slot(&inner, &me, &tx, sender, rid, promise_outcome);
				}
			});
		}
		(Some(CapMethodFlags::Notification { .. } | CapMethodFlags::Proxy), None) => {
			let _ = tokio::task::spawn(server.dispatch_notification(method, call));
		}
		(None, Some(rid)) => {
			inner
				.write()
				.expect("write")
				.respond_failure(rid.clone(), sender.clone(), bulk, RpcFailure::UnknownMethod);
			if track_promise == TrackPromise::Yes {
				fail_promise_slots(
					&inner,
					sender,
					rid,
					WireError::Failure(OwnedRpcFailure::UnknownMethod),
				);
			}
		}
		(None, None) => {
			warn!(
				"no handler found for capability {}/{method} notification",
				server.interface_name()
			);
		}
		(Some(CapMethodFlags::Request { .. }), None) => {
			warn!(
				"capability {}/{method} is a request, but was sent as a notification",
				server.interface_name()
			);
		}
		(Some(CapMethodFlags::Notification { .. }), Some(rid)) => {
			let msg = "method is a notification".to_owned();
			inner.write().expect("write").respond_failure(
				rid.clone(),
				sender.clone(),
				bulk,
				RpcFailure::Protocol(&msg),
			);
			if track_promise == TrackPromise::Yes {
				fail_promise_slots(
					&inner,
					sender,
					rid,
					WireError::Failure(OwnedRpcFailure::Protocol(msg)),
				);
			}
		}
	}
}

async fn handle_connection_message<C: Config>(rpc: Rpc<C>, input: ConnectionMessage<C::Address>) {
	let inner = rpc.inner;
	let ConnectionMessage {
		packet_source,
		link,
		message,
		done: _done,
	} = input;
	let header = match packet::decode(&message) {
		Ok(v) => v,
		Err(e) => {
			warn!("malformed incoming packet: {e}");
			return;
		}
	};
	let (me, tx) = {
		let inner = inner.read().expect("read");
		if !inner
			.connection(&packet_source)
			.is_some_and(|c| Arc::ptr_eq(&c.outbox, &link))
		{
			debug!("message from replaced connection to {packet_source:?}");
			return;
		}
		(inner.me.clone(), inner.tx.clone())
	};
	let (sender_index, receiver_index) = packet::indexes(&header);
	let sender = if sender_index == PEER {
		Some(packet_source.clone())
	} else {
		link.learned(sender_index)
	};
	let receiver = if receiver_index == PEER {
		Some(me.clone())
	} else {
		link.addressed(receiver_index)
	};
	let (Some(sender), Some(receiver)) = (sender, receiver) else {
		debug!(
			"unknown address index {sender_index} -> {receiver_index} in a message from {packet_source:?}"
		);
		return;
	};
	match header {
		HeaderBody::Response(response) => {
			let (from, origin) = (sender, receiver);
			if !inner
				.read()
				.expect("read")
				.set
				.may_be_forwarder_for(&packet_source, &from)
			{
				warn!(
					"messages from {:?} can't be forwarded through {:?}",
					from, packet_source,
				);
				return;
			}
			if origin == me {
				let mut inner = inner.write().expect("write");
				let rid = response.rid.clone();
				if sender_index == PEER && inner.acked(&packet_source, &rid) {
					return;
				}
				inner.handle_response(from, rid, response.status, &message);
				return;
			}
			if !C::forward(&me, &packet_source, &from, &origin, Transit::Response) {
				warn!("refused to forward a response from {from:?} to {origin:?}");
				return;
			}
			let lane = packet::response_lane(&from, &origin, response.rid.0, response.bulk == BulkFlag::Yes);
			let inner = inner.write().expect("write");
			let Some(forwarder) = inner.forwarder_for(&origin) else {
				warn!("could not forward a response to {origin:?}");
				return;
			};
			let addressing = Addressing::Transit {
				sender: &from,
				receiver: &origin,
			};
			if forwarder.outbox.route(message, addressing, lane).is_err() {
				warn!("failed to forward");
			};
		}
		HeaderBody::Request(request) => {
			let rid = match request.rid {
				HeaderBodyRequestRid::Some(r) => Some(r),
				HeaderBodyRequestRid::None => None,
			};
			let bulk = request.bulk == BulkFlag::Yes;
			let track_promise = request.track_promise;
			let transit_service = match &request.target {
				HeaderBodyRequestTarget::Service(s) => *s,
				HeaderBodyRequestTarget::Cap(_) | HeaderBodyRequestTarget::Promise(_) => 0,
			};
			if !inner
				.read()
				.expect("read")
				.set
				.may_be_forwarder_for(&packet_source, &sender)
			{
				warn!(
					"messages from {:?} can't be forwarded through {:?}",
					sender, packet_source,
				);
				return;
			}
			if receiver != me {
				let mut inner = inner.write().expect("write");
				let transit = Transit::Request {
					service: transit_service,
					method: request.method,
				};
				if !C::forward(&me, &packet_source, &sender, &receiver, transit)
					&& !inner.pipe_transit_granted(
						&sender,
						&receiver,
						transit_service,
						request.method,
						&message.slice_ref(request.body),
					) {
					warn!("refused to forward a message from {sender:?} to {receiver:?}");
					inner.refuse_pipe_frame(
						&sender,
						&receiver,
						transit_service,
						request.method,
						&message.slice_ref(request.body),
					);
					if let Some(rid) = rid {
						inner.respond_failure(
							rid,
							sender,
							bulk,
							RpcFailure::Internal("could not forward message: refused"),
						);
					};
					return;
				}
				let Some(outbox) = inner.outbox_for(&receiver) else {
					if let Some(rid) = rid {
						inner.respond_failure(
							rid,
							sender,
							bulk,
							RpcFailure::Internal("could not forward message: no connection"),
						);
					};
					warn!("could not forward a message to {receiver:?}");
					return;
				};
				let addressing = Addressing::Transit {
					sender: &sender,
					receiver: &receiver,
				};
				if internal::is_datagram(transit_service, request.method) {
					let flow = internal::datagram_flow(&sender, &receiver);
					let _ = outbox.try_route_bulk(flow, message, addressing);
					return;
				}
				let lane = if bulk {
					packet::bulk_lane(&sender, &receiver, (transit_service, request.method))
				} else {
					internal::forward_lane(
						transit_service,
						request.method,
						&sender,
						&receiver,
						request.body,
					)
				};
				if outbox.route(message, addressing, lane).is_err() {
					warn!("failed to forward a message from {sender:?} to {receiver:?}");
					if let Some(rid) = rid {
						inner.respond_failure(
							rid,
							sender,
							bulk,
							RpcFailure::Internal("could not forward message: no connection"),
						);
					}
				};
				return;
			}
			let method = request.method;
			let body = message.slice_ref(request.body);

			// If this call is promise-tracked, install a `Pending` slot BEFORE spawning/queuing so
			// subsequent pipelined calls on `rid` find it immediately.
			if track_promise == TrackPromise::Yes
				&& let Some(ref r) = rid
			{
				inner.write().expect("write").promises.insert(
					(sender.clone(), r.clone()),
					PromiseSlot::Pending {
						queued: Vec::new(),
						arg_waiters: Vec::new(),
					},
				);
			}

			match request.target {
				HeaderBodyRequestTarget::Cap(cap_id) => {
					let (server, tombstone) = {
						let guard = inner.read().expect("read");
						let s = guard
							.exported_caps
							.get(&(sender.clone(), cap_id))
							.map(|e| e.server.clone());
						let t = if s.is_none() {
							let now = guard.clock.now();
							guard
								.revoked_cap_ids
								.get(&(sender.clone(), cap_id))
								.filter(|t| t.expires_at > now)
								.map(|t| t.reason.clone())
						} else {
							None
						};
						(s, t)
					};
					match server {
						Some(server) => {
							dispatch_cap_server(
								inner,
								me,
								tx,
								sender,
								Some(cap_id),
								server,
								method,
								rid,
								bulk,
								track_promise,
								body,
							);
						}
						None => {
							if let Some(rid) = rid {
								let err = tombstone.unwrap_or(WireError::Failure(
									OwnedRpcFailure::UnknownCapability,
								));
								inner.write().expect("write").respond_wire_error(
									rid.clone(),
									sender.clone(),
									bulk,
									err.clone(),
								);
								if track_promise == TrackPromise::Yes {
									fail_promise_slots(&inner, sender, rid, err);
								}
							}
						}
					}
					return;
				}
				HeaderBodyRequestTarget::Promise(pref) => {
					let target_rid = pref.rid.clone();
					let path = pref.path;
					enum Action {
						Queued,
						QueueFull,
						Resolved(CapHandle),
						Broken(WireError),
					}
					let action = {
						let mut guard = inner.write().expect("write");
						match guard.promises.get_mut(&(sender.clone(), target_rid)) {
							Some(PromiseSlot::Pending { queued, .. }) => {
								if queued.len() >= PROMISE_QUEUE_LIMIT {
									Action::QueueFull
								} else {
									queued.push(QueuedCall {
										sender: sender.clone(),
										path,
										method,
										rid: rid.clone(),
										bulk,
										track_promise,
										body: body.clone(),
									});
									Action::Queued
								}
							}
							Some(PromiseSlot::Resolved(map)) => match map.get(&path) {
								Some(cap) => Action::Resolved(cap.clone()),
								None => Action::Broken(wire_error_broken(
									"missing capability at promise path",
								)),
							},
							Some(PromiseSlot::Failed(reason)) => Action::Broken(reason.clone()),
							None => Action::Broken(wire_error_broken("unknown or finished promise")),
						}
					};
					match action {
						Action::Queued => {}
						Action::QueueFull => {
							let msg = "promise queue full".to_owned();
							if let Some(rid) = rid {
								inner.write().expect("write").respond_failure(
									rid.clone(),
									sender.clone(),
									bulk,
									RpcFailure::Protocol(&msg),
								);
								if track_promise == TrackPromise::Yes {
									fail_promise_slots(
										&inner,
										sender,
										rid,
										WireError::Failure(OwnedRpcFailure::Protocol(msg)),
									);
								}
							}
						}
						Action::Resolved(cap) => {
							dispatch_cap_handle(
								inner,
								me,
								tx,
								sender,
								cap,
								method,
								rid,
								bulk,
								track_promise,
								body,
							);
						}
						Action::Broken(reason) => {
							if let Some(rid) = rid {
								inner.write().expect("write").respond_wire_error(
									rid.clone(),
									sender.clone(),
									bulk,
									reason.clone(),
								);
								if track_promise == TrackPromise::Yes {
									fail_promise_slots(&inner, sender, rid, reason);
								}
							}
						}
					}
					return;
				}
				HeaderBodyRequestTarget::Service(service) => {
					if service == internal::ID {
						let incoming = internal::decode::<C::Address>(method, &body);
						if internal::is_route(method) {
							if sender_index != PEER {
								warn!("route message from {sender:?} relayed by {packet_source:?}");
								return;
							}
							match incoming {
								Ok(incoming) => inner
									.write()
									.expect("write")
									.handle_route(sender, &link, incoming, rid),
								Err(e) => {
									warn!("received malformed route message from {sender:?}: {e}")
								}
							}
							return;
						}
						if let Some(rid) = rid {
							match incoming {
								Ok(Incoming::CapSync { caps }) => {
									tokio::spawn(handle_cap_sync(
										inner,
										tx,
										sender,
										rid,
										caps,
									));
								}
								_ => {
									warn!("{sender:?} sent an unexpected request to the internal service");
								}
							}
							return;
						}
						match incoming {
							Ok(Incoming::Datagram { channel, payload }) => {
								let handler = inner
									.read()
									.expect("read")
									.datagram_handlers
									.get(&channel)
									.cloned();
								match handler {
									Some(handler) => handler(sender, payload),
									None => debug!(
										"datagram on unknown channel {channel} from {sender:?}"
									),
								}
							}
							Ok(incoming) => inner
								.write()
								.expect("write")
								.handle_internal(sender, incoming),
							Err(e) => {
								warn!(
									"received malformed internal notification from {sender:?}: {e}"
								)
							}
						}
						return;
					}
					let (endpoint, service_known, resource_ids) = {
						let r = inner.read().expect("read");
						(
							r.endpoints.get(&(service, method)).cloned(),
							r.services.contains_key(&service),
							r.resource_ids.clone(),
						)
					};
					let peer_dyn = peer_host::<C>(
						Arc::downgrade(&inner),
						sender.clone(),
						tx.clone(),
						resource_ids,
					);
					let call = Call {
						peer: peer_dyn.clone(),
						from: sender.clone(),
						body,
						track_promise,
					};
					match (endpoint, rid) {
						(
							Some(Endpoint::Request {
								cancellable,
								handler,
							}),
							Some(rid),
						) => {
							let handler_task = tokio::task::spawn(handler(sender.clone(), call));
							if cancellable {
								let abort = handler_task.abort_handle();
								inner.write().expect("write").running_requests.insert(
									(sender.clone(), rid.clone()),
									RunningRequest {
										abort,
										bulk,
										owner_cap: None,
									},
								);
							}
							tokio::task::spawn(async move {
								let result = handler_task.await;
								let (response, parked, pumps, send_tokens, promise_outcome) =
									match result {
										Ok(Ok(encoded)) => {
											let map: HashMap<Vec<u32>, CapHandle> =
												encoded.promise_caps.into_iter().collect();
											(
												Some(packet::response_ok(
													&rid,
													&sender,
													bulk,
													&encoded.body,
												)),
												encoded.parked,
												encoded.pumps,
												encoded.send_tokens,
												Ok(map),
											)
										}
										Ok(Err(e)) => {
											let reason = e.to_wire_error();
											(
												Some(handler_error_packet(
													&rid,
													&sender,
													bulk,
													e,
												)),
												vec![],
												vec![],
												vec![],
												Err(reason),
											)
										}
										Err(join_err) if join_err.is_cancelled() => (
											None,
											vec![],
											vec![],
											vec![],
											Err(WireError::Failure(OwnedRpcFailure::Cancelled)),
										),
										Err(join_err) => {
											warn!("request handler panicked: {join_err}");
											(
												Some(packet::response_failed(
													&rid,
													&sender,
													bulk,
													&RpcFailure::Internal("handler panicked"),
												)),
												vec![],
												vec![],
												vec![],
												Err(WireError::Failure(OwnedRpcFailure::Internal(
													"handler panicked".to_owned(),
												))),
											)
										}
									};
								{
									let mut guard = inner.write().expect("write");
									guard
										.running_requests
										.remove(&(sender.clone(), rid.clone()));
									guard.handle_register_resources(RegisterResources {
										holder: sender.clone(),
										items: parked,
									});
								}
								if let Some(response) = response {
									let send_res = if bulk {
										let lane = packet::response_lane(&me, &sender, rid.0, true);
										tx.send(RootEvent::OutgoingOnLane { out: response, lane })
									} else {
										tx.send(response.into())
									};
									if send_res.is_err() {
										warn!("failed to send response");
									} else {
										drop(send_tokens);
										let _ = spawn_pumps(pumps);
									}
								} else {
									drop(send_tokens);
								}
								if track_promise == TrackPromise::Yes {
									resolve_promise_slot(
										&inner,
										&me,
										&tx,
										sender,
										rid,
										promise_outcome,
									);
								}
							});
						}
						(Some(Endpoint::Notification { blocking, handler }), None) => {
							let task = tokio::task::spawn(handler(sender, call));
							if blocking {
								if let Err(e) = task.await {
									warn!("blocking notification handler failed: {e:?}");
								};
							}
						}
						(None, Some(rid)) => {
							warn!("no handler found for {service:#010x}/{method} request");
							let (failure, wire_err) = if service_known {
								(
									RpcFailure::UnknownMethod,
									WireError::Failure(OwnedRpcFailure::UnknownMethod),
								)
							} else {
								(
									RpcFailure::UnknownService,
									WireError::Failure(OwnedRpcFailure::UnknownService),
								)
							};
							inner.write().expect("write").respond_failure(
								rid.clone(),
								sender.clone(),
								bulk,
								failure,
							);
							if track_promise == TrackPromise::Yes {
								fail_promise_slots(&inner, sender, rid, wire_err);
							}
						}
						(None, None) => {
							warn!("no handler found for {service:#010x}/{method} notification")
						}
						(Some(Endpoint::Request { .. }), None) => {
							warn!(
								"{service:#010x}/{method} is a request, but was sent as a notification"
							)
						}
						(Some(Endpoint::Notification { .. }), Some(rid)) => {
							let msg = "method is a notification".to_owned();
							inner.write().expect("write").respond_failure(
								rid.clone(),
								sender.clone(),
								bulk,
								RpcFailure::Protocol(&msg),
							);
							if track_promise == TrackPromise::Yes {
								fail_promise_slots(
									&inner,
									sender,
									rid,
									WireError::Failure(OwnedRpcFailure::Protocol(msg)),
								);
							}
						}
					}
				}
			}
		}
	}
}

async fn handle_cap_sync<C: Config>(
	inner: Arc<RwLock<RpcInner<C>>>,
	tx: Sender<RootEvent<C::Address>>,
	sender: C::Address,
	rid: RequestId,
	caps: Vec<CapSyncEntry>,
) {
	enum Resolution<C: Config> {
		Done(CapSyncStatus),
		InvokeHandler {
			interface_id: u32,
			resume_id: Vec<u8>,
			handler: ResumeCapFn<C>,
		},
	}

	let (plan, released) = {
		let mut guard = inner.write().expect("write");
		let mut released = guard.sweep_expired_caps();

		// Automatic zombie cleanup: any grace cap for sender omitted from caps is released immediately.
		let requested_ids: HashSet<&[u8]> =
			caps.iter().map(|e| e.resume_id.as_slice()).collect();
		let omitted: Vec<Vec<u8>> = guard
			.grace_caps
			.keys()
			.filter(|(holder, rid)| *holder == sender && !requested_ids.contains(rid.as_slice()))
			.map(|(_, rid)| rid.clone())
			.collect();
		for omitted_rid in omitted {
			if let Some(grace) = guard.grace_caps.remove(&(sender.clone(), omitted_rid)) {
				for pipe_id in grace.scoped_pipes {
					guard.reset_pipe_for_cap(&sender, pipe_id, "capability omitted from cap_sync");
				}
				released.push(grace.server);
			}
		}

		let mut plan: Vec<Resolution<C>> = Vec::with_capacity(caps.len());
		for entry in caps {
			if let Some(tombstone) = guard
				.revoked_resume_ids
				.get(&(sender.clone(), entry.resume_id.clone()))
			{
				plan.push(Resolution::Done(CapSyncStatus::Dead(
					tombstone.reason.clone(),
				)));
				continue;
			}
			if let Some((&(_, existing_id), cap)) = guard.exported_caps.iter_mut().find(|((h, _), c)| {
				*h == sender
					&& c.resumable
						.as_ref()
						.is_some_and(|(iid, r)| *iid == entry.interface_id && *r == entry.resume_id)
			}) {
				cap.refcount = cap.refcount.saturating_add(1);
				plan.push(Resolution::Done(CapSyncStatus::Alive(existing_id)));
				continue;
			}
			if let Some(grace) = guard
				.grace_caps
				.remove(&(sender.clone(), entry.resume_id.clone()))
				&& grace.interface_id == entry.interface_id
			{
				let new_id = guard.alloc_cap_id(&sender);
				if let Some(ctrl) = &grace.control {
					let tx_hook = guard.tx.clone();
					let holder_hook = sender.clone();
					let rid_hook = grace.resume_id.clone();
					if let Some(already_revoked) = ctrl.add_hook(Box::new(move |reason| {
						let _ = tx_hook.send(RootEvent::CapRevokeExported {
							holder: holder_hook.clone(),
							id: Some(new_id),
							resume_id: Some(rid_hook.clone()),
							reason,
						});
					})) {
						for pipe_id in grace.scoped_pipes {
							guard.reset_pipe_for_cap(&sender, pipe_id, "capability revoked");
						}
						released.push(grace.server);
						plan.push(Resolution::Done(CapSyncStatus::Dead(already_revoked)));
						continue;
					}
				}
				guard.exported_caps.insert(
					(sender.clone(), new_id),
					ExportedCap {
						refcount: 1,
						server: grace.server,
						concrete: grace.concrete,
						control: grace.control,
						owner_cap: None,
						resumable: Some((grace.interface_id, grace.resume_id)),
						scoped_requests: HashSet::new(),
						scoped_child_caps: HashSet::new(),
						scoped_pipes: grace.scoped_pipes,
					},
				);
				plan.push(Resolution::Done(CapSyncStatus::Alive(new_id)));
				continue;
			}
			if let Some(handler) = guard.resume_handlers.get(&entry.interface_id).cloned() {
				plan.push(Resolution::InvokeHandler {
					interface_id: entry.interface_id,
					resume_id: entry.resume_id,
					handler,
				});
			} else {
				plan.push(Resolution::Done(CapSyncStatus::Dead(WireError::Failure(
					OwnedRpcFailure::Expired,
				))));
			}
		}
		(plan, released)
	};

	for s in released {
		s.on_release();
	}

	let mut statuses = Vec::with_capacity(plan.len());
	for step in plan {
		match step {
			Resolution::Done(st) => statuses.push(st),
			Resolution::InvokeHandler {
				interface_id,
				resume_id,
				handler,
			} => match handler(sender.clone(), Bytes::from(resume_id.clone())).await {
				Ok(handle) => {
					if let Some((server, concrete, control)) = handle.as_local_parts() {
						let mut guard = inner.write().expect("write");
						let new_id = guard.alloc_cap_id(&sender);
						if let Some(ctrl) = &control {
							let tx_hook = guard.tx.clone();
							let holder_hook = sender.clone();
							let rid_hook = resume_id.clone();
							if let Some(already_revoked) = ctrl.add_hook(Box::new(move |reason| {
								let _ = tx_hook.send(RootEvent::CapRevokeExported {
									holder: holder_hook.clone(),
									id: Some(new_id),
									resume_id: Some(rid_hook.clone()),
									reason,
								});
							})) {
								statuses.push(CapSyncStatus::Dead(already_revoked));
								continue;
							}
						}
						guard.exported_caps.insert(
							(sender.clone(), new_id),
							ExportedCap {
								refcount: 1,
								server,
								concrete,
								control,
								owner_cap: None,
								resumable: Some((interface_id, resume_id)),
								scoped_requests: HashSet::new(),
								scoped_child_caps: HashSet::new(),
								scoped_pipes: HashSet::new(),
							},
						);
						statuses.push(CapSyncStatus::Alive(new_id));
					} else {
						statuses.push(CapSyncStatus::Dead(WireError::Failure(
							OwnedRpcFailure::Internal(
								"resume handler must return a local capability".to_owned(),
							),
						)));
					}
				}
				Err(err) => {
					statuses.push(CapSyncStatus::Dead(err.into_wire_error()));
				}
			},
		}
	}

	let body = internal::encode_cap_sync_response(&statuses);
	let _ = tx.send(packet::response_ok(&rid, &sender, false, &body).into());
}

pub struct WeakRpc<C: Config> {
	inner: Weak<RwLock<RpcInner<C>>>,
}
impl<C: Config> Clone for WeakRpc<C> {
	fn clone(&self) -> Self {
		Self {
			inner: self.inner.clone(),
		}
	}
}
impl<C: Config> WeakRpc<C> {
	pub fn upgrade(self) -> Option<Rpc<C>> {
		Some(Rpc {
			inner: self.inner.upgrade()?,
		})
	}
}

pub struct Remote<C: Config> {
	rpc: Rpc<C>,
	address: C::Address,
	stream_window: u32,
}
impl<C: Config> Remote<C> {
	pub async fn wait_for_connection(&self) -> Result<(), WaitError> {
		self.rpc.wait_for_connection_to(self.address.clone()).await
	}

	pub fn rpc(&self) -> Rpc<C> {
		self.rpc.clone()
	}

	pub fn address(&self) -> &C::Address {
		&self.address
	}

	/// Set the credit window size used for streaming responses opened through this `Remote`.
	pub fn with_stream_window(mut self, window: u32) -> Self {
		self.stream_window = window.max(1);
		self
	}

	/// Current per-stream credit window configured on this `Remote`.
	pub fn stream_window(&self) -> u32 {
		self.stream_window
	}

	#[doc(hidden)]
	pub fn __reconnect_waiter(&self) -> ReconnectWaiter {
		ReconnectWaiter::peer(self.peer_dyn())
	}

	#[doc(hidden)]
	pub async fn __resume_cap<E: From<RpcError>>(
		&self,
		interface_id: u32,
		resume_id: Bytes,
		decode_err: fn(u32, String, String, Bytes) -> E,
	) -> Result<CapHandle, E> {
		let peer = self.peer_dyn();
		peer.resume_cap(interface_id, resume_id)
			.await
			.map_err(|w| wire_error_into_typed(w, decode_err))
	}

	fn peer_dyn(&self) -> Arc<dyn DynPeer> {
		let (tx, resource_ids) = {
			let inner = self.rpc.inner.read().expect("read");
			(inner.tx.clone(), inner.resource_ids.clone())
		};
		peer_host(
			Arc::downgrade(&self.rpc.inner),
			self.address.clone(),
			tx,
			resource_ids,
		)
	}

	async fn request_inner<T, E: From<RpcError>>(
		&self,
		service: u32,
		method: u32,
		bulk: bool,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		deserialize: impl FnOnce(&mut DecodeInput) -> pds::LinkResult<T>,
		decode_err: impl FnOnce(u32, String, String, Bytes) -> E,
	) -> Result<T, E> {
		let peer = self.peer_dyn();
		let encoded = encode_with_peer(&peer, serialize).map_err(E::from)?;
		let (ch, mut guard) = {
			let mut inner = self.rpc.inner.write().expect("write");
			inner.request(self.address.clone(), service, method, bulk, encoded)
		};
		let res = ch.await;
		guard.defuse();
		match res {
			Ok(UnaryOutcome::Ok(body)) => DecodeContext::peer(peer)
				.decode(&body, deserialize)
				.map_err(|e| RpcError::Decode(e).into()),
			Ok(UnaryOutcome::Thrown {
				id,
				name,
				message,
				body,
			}) => Err(decode_err(id, name, message, body)),
			Ok(UnaryOutcome::Failed(e)) => Err(e.into()),
			Err(_) => Err(RpcError::Disconnected.into()),
		}
	}

	#[doc(hidden)]
	pub async fn __request<T, E: From<RpcError>>(
		&self,
		service: u32,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		deserialize: impl FnOnce(&mut DecodeInput) -> pds::LinkResult<T>,
		decode_err: impl FnOnce(u32, String, String, Bytes) -> E,
	) -> Result<T, E> {
		self.request_inner(service, method, false, serialize, deserialize, decode_err)
			.await
	}

	#[doc(hidden)]
	pub async fn __request_bulk<T, E: From<RpcError>>(
		&self,
		service: u32,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		deserialize: impl FnOnce(&mut DecodeInput) -> pds::LinkResult<T>,
		decode_err: impl FnOnce(u32, String, String, Bytes) -> E,
	) -> Result<T, E> {
		self.request_inner(service, method, true, serialize, deserialize, decode_err)
			.await
	}

	#[doc(hidden)]
	#[allow(clippy::too_many_arguments)]
	pub fn __request_pipelined<T, E, P>(
		&self,
		service: u32,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		decode: fn(&mut DecodeInput) -> pds::LinkResult<T>,
		decode_err: fn(u32, String, String, Bytes) -> E,
		build_pipeline: impl FnOnce(PromiseCtx) -> P,
		resolve: fn(&T, &mut PromiseResolver),
	) -> Promised<T, E, P>
	where
		T: Send + 'static,
		E: From<RpcError> + Send + 'static,
	{
		let peer = self.peer_dyn();
		send_remote_promised(
			peer,
			CallTarget::Service(service),
			method,
			false,
			serialize,
			Box::new(decode),
			Box::new(decode_err),
			None,
			Some(build_pipeline),
			Some(resolve),
		)
	}

	#[doc(hidden)]
	#[allow(clippy::too_many_arguments)]
	pub fn __request_pipelined_bulk<T, E, P>(
		&self,
		service: u32,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		decode: fn(&mut DecodeInput) -> pds::LinkResult<T>,
		decode_err: fn(u32, String, String, Bytes) -> E,
		build_pipeline: impl FnOnce(PromiseCtx) -> P,
		resolve: fn(&T, &mut PromiseResolver),
	) -> Promised<T, E, P>
	where
		T: Send + 'static,
		E: From<RpcError> + Send + 'static,
	{
		let peer = self.peer_dyn();
		send_remote_promised(
			peer,
			CallTarget::Service(service),
			method,
			true,
			serialize,
			Box::new(decode),
			Box::new(decode_err),
			None,
			Some(build_pipeline),
			Some(resolve),
		)
	}

	#[doc(hidden)]
	pub fn __request_stream_cap<T, E>(
		&self,
		service: u32,
		method: u32,
		window: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		deserialize: impl Fn(&mut DecodeInput) -> pds::LinkResult<T> + Send + Sync + 'static,
		decode_err: fn(u32, String, String, Bytes) -> E,
	) -> Stream<T, E>
	where
		T: Send + 'static,
		E: From<RpcError> + Send + 'static,
	{
		let promised = self.__request_pipelined(
			service,
			method,
			serialize,
			cap_wire::deserialize,
			decode_err,
			|ctx| ctx.cap_at(&[]),
			|cap, r| r.resolve_path(&[], cap.clone()),
		);
		let stream_cap = (*promised).clone();
		Stream::from_active_cap(
			stream_cap,
			window.max(1),
			Arc::new(deserialize),
			Arc::new(decode_err),
		)
	}

	#[doc(hidden)]
	pub fn __notify(
		&self,
		service: u32,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
	) -> Result<(), RpcError> {
		let peer = self.peer_dyn();
		let encoded = encode_with_peer(&peer, serialize)?;
		let mut inner = self.rpc.inner.write().expect("write");
		inner.notify(
			self.address.clone(),
			CallTarget::Service(service),
			method,
			false,
			encoded,
		);
		Ok(())
	}

	#[doc(hidden)]
	pub fn __notify_bulk(
		&self,
		service: u32,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
	) -> Result<(), RpcError> {
		let peer = self.peer_dyn();
		let encoded = encode_with_peer(&peer, serialize)?;
		let mut inner = self.rpc.inner.write().expect("write");
		inner.notify(
			self.address.clone(),
			CallTarget::Service(service),
			method,
			true,
			encoded,
		);
		Ok(())
	}

	pub fn datagram(&self, channel: u64, payload: &[u8]) -> bool {
		let (me, outbox) = {
			let inner = self.rpc.inner.read().expect("read");
			(inner.me.clone(), inner.outbox_for(&self.address))
		};
		let Some(outbox) = outbox else {
			return false;
		};
		let message = internal::datagram(&self.address, channel, payload).message;
		let flow = internal::datagram_flow(&me, &self.address);
		outbox.try_route_bulk(flow, message, Addressing::Local(&self.address)) == BulkPush::Pushed
	}

	pub async fn pipe(&self, hint: &str) -> io::Result<(Pipe, PipeAccept)> {
		let providers = self.rpc.inner.read().expect("read").pipe_providers.clone();
		let mut chosen = None;
		for (name, _, provider) in providers {
			match provider.offer(&self.address, hint).await {
				Ok(Some(offer)) => {
					chosen = Some((name, offer));
					break;
				}
				Ok(None) => {}
				Err(e) => warn!(
					"pipe provider {name} could not offer a pipe to {:?}: {e}",
					self.address
				),
			}
		}
		let id = self.rpc.inner.read().expect("read").resource_ids.next();
		let (outcome_tx, outcome) = unbounded_channel();
		let (session_tx, session_rx) = oneshot::channel();
		let tx = {
			let mut inner = self.rpc.inner.write().expect("write");
			inner.offered_pipes.insert(
				id,
				OfferedPipe {
					peer: self.address.clone(),
					outcome: outcome_tx,
				},
			);
			inner.pending_sessions.insert(
				id,
				PendingSession {
					peer: self.address.clone(),
					hint: hint.to_owned(),
					accept: session_tx,
				},
			);
			inner.tx.clone()
		};
		let forget: Forget = Arc::new(move || {
			let _ = tx.send(RootEvent::PipeForget(id));
		});
		let mut tickets = Vec::new();
		let mut accepts: Vec<(String, BoxFuture<'static, io::Result<PipeStream>>)> = Vec::new();
		if let Some((name, offer)) = chosen {
			tickets.push((name.to_owned(), offer.ticket));
			accepts.push((name.to_owned(), offer.accept));
		}
		tickets.push((SESSION.to_owned(), Vec::new()));
		accepts.push((
			SESSION.to_owned(),
			Box::pin(async move {
				session_rx
					.await
					.map_err(|_| io::Error::other("pipe session abandoned"))
			}),
		));
		let pipe = Pipe::offered(
			id,
			encode_address(&self.address),
			hint,
			tickets,
			forget.clone(),
		);
		let accept = PipeAccept::new(accepts, outcome, forget);
		Ok((pipe, accept))
	}
	/// Offer a unidirectional pipe where the remote peer reads (`PipeReader`) and
	/// this side writes (`PipeWriteAccept` -> `PipeWriteStream`).
	pub async fn read_pipe(
		&self,
		hint: &str,
	) -> io::Result<(crate::PipeReader, crate::PipeWriteAccept)> {
		let (pipe, accept) = self.pipe(hint).await?;
		Ok((
			crate::PipeReader::from_pipe(pipe),
			crate::PipeWriteAccept::from_accept(accept),
		))
	}

	/// Offer a unidirectional pipe where the remote peer writes (`PipeWriter`) and
	/// this side reads (`PipeReadAccept` -> `PipeReadStream`).
	pub async fn write_pipe(
		&self,
		hint: &str,
	) -> io::Result<(crate::PipeWriter, crate::PipeReadAccept)> {
		let (pipe, accept) = self.pipe(hint).await?;
		Ok((
			crate::PipeWriter::from_pipe(pipe),
			crate::PipeReadAccept::from_accept(accept),
		))
	}
}

impl<C: Config> Clone for Remote<C> {
	fn clone(&self) -> Self {
		Self {
			rpc: self.rpc.clone(),
			address: self.address.clone(),
			stream_window: self.stream_window,
		}
	}
}

pub struct Rpc<C: Config> {
	pub(crate) inner: Arc<RwLock<RpcInner<C>>>,
}
impl<C: Config> Clone for Rpc<C> {
	fn clone(&self) -> Self {
		Self {
			inner: self.inner.clone(),
		}
	}
}
impl<C: Config> Rpc<C> {
	pub fn downgrade(self) -> WeakRpc<C> {
		WeakRpc {
			inner: Arc::downgrade(&self.inner),
		}
	}
	/// This node's own address.
	pub fn me(&self) -> C::Address {
		self.inner.read().expect("read").me.clone()
	}

	pub fn new(me: C::Address) -> Self {
		let (etx, mut erx) = unbounded_channel::<RootEvent<C::Address>>();
		let (connection_tx, _) = broadcast::channel(1000);
		let connection_tx2 = connection_tx.clone();
		let mut set = RouteSet::new(me.clone());
		set.set_export(export_policy::<C>(me.clone(), None));

		let (set_pending, get_pending) = tokio::sync::oneshot::channel();
		let join_handle = tokio::spawn(async move {
			let inner: Arc<RwLock<RpcInner<C>>> =
				get_pending.await.map_err(|_| ()).expect("get pending");
			while let Some(erx) = erx.recv().await {
				match erx {
					RootEvent::NotifyConnectionWaiters(addr) => {
						inner.write().expect("write").flush_parked(addr.clone());
						let _ = connection_tx.send(addr);
					}
					RootEvent::ConnectionMessage(input) => {
						handle_connection_message(
							Rpc {
								inner: inner.clone(),
							},
							input,
						)
						.await;
					}
					RootEvent::ConnectionEnding(ending) => {
						let mut inner = inner.write().expect("write");
						inner.remove_direct_dead(ending.from)
					}

					RootEvent::OutgoingMessage(out) => {
						inner.write().expect("write").deliver(out.to, out.message);
					}
					RootEvent::OutgoingOnLane { out, lane } => {
						inner
							.write()
							.expect("write")
							.deliver_on_lane(out.to, out.message, lane);
					}
					RootEvent::Send {
						out,
						lane,
						rid,
						resources,
					} => {
						inner.write().expect("write").deliver_held(
							out.to,
							Held {
								message: out.message,
								lane,
								rid,
								resources,
							},
						);
					}
					RootEvent::CancelRequest { to, rid } => {
						inner.write().expect("write").cancel_request(to, rid);
					}
					RootEvent::Forget(to) => {
						inner.write().expect("write").forget(&to);
					}
					RootEvent::IndexDrained { outbox, index } => {
						inner.write().expect("write").index_drained(outbox, index);
					}
					RootEvent::PipeForget(id) => {
						let mut inner = inner.write().expect("write");
						inner.offered_pipes.remove(&id);
						inner.pending_sessions.remove(&id);
					}
					RootEvent::Rendezvous { to, message } => {
						inner.write().expect("write").rendezvous_send(to, message);
					}
					RootEvent::EndSent {
						rendezvous,
						token,
						offerer,
						holder,
					} => {
						let mut inner = inner.write().expect("write");
						if rendezvous == inner.me {
							inner.broker.sent(token, offerer, holder);
						}
					}
					RootEvent::JoinDropped {
						rendezvous,
						token,
						offerer,
					} => {
						let mut inner = inner.write().expect("write");
						inner.joins.remove(&(token, offerer));
						inner.rendezvous_send(rendezvous, Message::Leave { token, offerer });
					}
					RootEvent::PipeSettled { peer, id } => {
						inner.write().expect("write").pipe_settled(peer, id);
					}
					RootEvent::CapRevokeExported {
						holder,
						id,
						resume_id,
						reason,
					} => {
						let released = inner
							.write()
							.expect("write")
							.revoke_exported_cap(holder, id, resume_id, reason.clone());
						if !released.is_empty() {
							tokio::spawn(async move {
								for s in released {
									s.on_revoke(&reason);
								}
							});
						}
					}
					RootEvent::GraceExpire { holder, resume_id } => {
						let released = inner
							.write()
							.expect("write")
							.expire_grace_cap(holder, resume_id);
						if !released.is_empty() {
							tokio::spawn(async move {
								for s in released {
									s.on_release();
								}
							});
						}
					}
				}
			}
			warn!("rpc worker finished")
		});
		let abort = AbortOnDrop(join_handle.abort_handle());
		let inner = Arc::new(RwLock::new(RpcInner {
			me,
			set,
			connections: Vec::new(),
			abort,
			tx: etx,
			services: [(internal::ID, internal::NAME)].into_iter().collect(),
			endpoints: Default::default(),
			// polling_request_handler: Default::default(),
			running_requests: HashMap::new(),
			// polling_notification_handler: Default::default(),
			responses: Default::default(),
			connect_tx: connection_tx2,
			last_request_id: Default::default(),
			next_cap_id: 1,
			resource_ids: Default::default(),
			resources: Default::default(),
			exported_caps: Default::default(),
			cap_grace: DEFAULT_CAP_GRACE,
			grace_caps: Default::default(),
			revoked_cap_ids: Default::default(),
			revoked_resume_ids: Default::default(),
			resume_handlers: Default::default(),
			remote_caps: Default::default(),
			promises: Default::default(),
			parked: Default::default(),
			pipe_providers: Vec::new(),
			offered_pipes: Default::default(),
			this: Weak::new(),
			sessions: Default::default(),
			pending_sessions: Default::default(),
			broker: Broker::new(),
			joins: Default::default(),
			local_halves: Default::default(),
			brokered_sessions: Default::default(),
			datagram_handlers: Default::default(),
			pipe_carriers: Vec::new(),
			carrier_available: Default::default(),
			session_config: SessionConfig {
				max_frame: 16 << 10,
				..SessionConfig::default()
			},
			clock: C::clock(),
			index_capacity: CAPACITY,
			reachability: Vec::new(),
		}));
		inner.write().expect("write").this = Arc::downgrade(&inner);
		set_pending
			.send(inner.clone())
			.map_err(|_| ())
			.expect("set_pending");
		Self {
			inner: inner.clone(),
		}
	}
	pub fn remove_direct(&self, to: C::Address) {
		let mut inner = self.inner.write().expect("read");
		inner.remove_direct(to);
	}
	/// Fails if there is a link to the peer already.
	pub fn add_link(
		&self,
		link: crate::hello::Link<C::Address>,
		rtt: Rtt,
	) -> Result<(), AddLinkError<C::Address>> {
		let mut inner = self.inner.write().expect("write");
		if link.me != inner.me {
			return Err(AddLinkError::OtherAddress(link));
		}
		if inner.connection(&link.peer).is_some() {
			return Err(AddLinkError::AlreadyConnected(link));
		}
		inner.connect(link.peer, link.port, rtt);
		Ok(())
	}

	/// Closes the link to the peer that is there already, if any.
	pub fn replace_link(
		&self,
		link: crate::hello::Link<C::Address>,
		rtt: Rtt,
	) -> Result<(), AddLinkError<C::Address>> {
		let mut inner = self.inner.write().expect("write");
		if link.me != inner.me {
			return Err(AddLinkError::OtherAddress(link));
		}
		inner.replace_direct(link.peer, link.port, rtt);
		Ok(())
	}

	#[cfg(test)]
	pub(crate) fn add_direct(
		&self,
		to: C::Address,
		port: Port,
		rtt: Rtt,
	) -> Result<(), AlreadyConnected> {
		let mut inner = self.inner.write().expect("write");
		inner.add_direct(to, port, rtt)
	}
	#[cfg(test)]
	pub(crate) fn replace_direct(&self, to: C::Address, port: Port, rtt: Rtt) {
		let mut inner = self.inner.write().expect("write");
		inner.replace_direct(to, port, rtt);
	}

	pub fn set_export_filter(
		&self,
		filter: impl Fn(&C::Address, &C::Address, &[C::Address]) -> bool + Send + Sync + 'static,
	) {
		let mut inner = self.inner.write().expect("write");
		inner.set_export_filter(Arc::new(filter));
	}
	pub fn reexport(&self, neighbor: Option<&C::Address>) {
		let mut inner = self.inner.write().expect("write");
		inner.reexport(neighbor);
	}
	pub fn reachability(&self) -> UnboundedReceiver<(C::Address, Reachability)> {
		let (tx, rx) = unbounded_channel();
		let mut inner = self.inner.write().expect("write");
		inner.reachability.push(tx);
		rx
	}

	#[doc(hidden)]
	pub fn __register_service(&self, id: u32, name: &'static str) {
		self.inner
			.write()
			.expect("write")
			.register_service(id, name);
	}

	#[doc(hidden)]
	pub fn __register_request<F, Fut>(
		&self,
		service: u32,
		method: u32,
		cancellable: bool,
		handler: F,
	) where
		F: Fn(C::Address, Call<C>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = Result<Encoded, HandlerError>> + Send + 'static,
	{
		let handler: RequestFn<C> = Arc::new(move |from, call| Box::pin(handler(from, call)));
		self.inner.write().expect("write").register_endpoint(
			service,
			method,
			Endpoint::Request {
				cancellable,
				handler,
			},
		);
	}

	/// Configure the server-side grace TTL for resumable capabilities after peer disconnect
	/// (defaults to [`DEFAULT_CAP_GRACE`], 60 seconds).
	pub fn set_cap_grace(&self, grace: Duration) {
		self.inner.write().expect("write").cap_grace = grace;
	}

	/// How long a pipe opened from now on waits for a transport before it fails (defaults to 60
	/// seconds). Each side of a pipe has its own.
	pub fn set_pipe_grace(&self, grace: Duration) {
		self.inner.write().expect("write").session_config.grace = grace;
	}

	#[doc(hidden)]
	pub fn __register_resume_cap<F>(&self, interface_id: u32, handler: F)
	where
		F: Fn(C::Address, Bytes) -> BoxFuture<'static, Result<CapHandle, HandlerError>>
			+ Send
			+ Sync
			+ 'static,
	{
		self.inner
			.write()
			.expect("write")
			.resume_handlers
			.insert(interface_id, Arc::new(handler));
	}

	#[doc(hidden)]
	pub fn __register_notification<F, Fut>(
		&self,
		service: u32,
		method: u32,
		blocking: bool,
		handler: F,
	) where
		F: Fn(C::Address, Call<C>) -> Fut + Send + Sync + 'static,
		Fut: Future<Output = ()> + Send + 'static,
	{
		let handler: NotificationFn<C> = Arc::new(move |from, call| Box::pin(handler(from, call)));
		self.inner.write().expect("write").register_endpoint(
			service,
			method,
			Endpoint::Notification { blocking, handler },
		);
	}

	pub fn add_pipe_provider(
		&self,
		name: &'static str,
		priority: i32,
		provider: impl PipeProvider<C>,
	) {
		self.inner
			.write()
			.expect("write")
			.add_pipe_provider(name, priority, Arc::new(provider));
	}

	pub fn on_datagram(
		&self,
		channel: u64,
		handler: impl Fn(C::Address, Bytes) + Send + Sync + 'static,
	) {
		let mut inner = self.inner.write().expect("write");
		assert!(
			!inner.datagram_handlers.contains_key(&channel),
			"datagram channel {channel} already has a handler"
		);
		inner.datagram_handlers.insert(channel, Arc::new(handler));
	}

	pub fn add_pipe_carrier(&self, name: &'static str, rank: u8, carrier: impl PipeCarrier<C>) {
		self.inner
			.write()
			.expect("write")
			.add_pipe_carrier(name, rank, Arc::new(carrier));
	}

	pub fn set_pipe_carrier_available(
		&self,
		name: &'static str,
		peer: &C::Address,
		available: bool,
	) {
		self.inner
			.write()
			.expect("write")
			.set_pipe_carrier_available(name, peer, available);
	}

	pub fn accept_pipe_carrier(
		&self,
		name: &'static str,
		peer: C::Address,
		mut stream: PipeStream,
	) {
		let rpc = Arc::downgrade(&self.inner);
		tokio::spawn(async move {
			let mut read_buf = bytes::BytesMut::new();
			let hello = match driver::read_hello(&mut stream, &mut read_buf).await {
				Ok(hello) => hello,
				Err(e) => {
					debug!("pipe carrier {name} from {peer:?} sent no hello: {e}");
					return;
				}
			};
			let key = SessionKey {
				peer,
				id: hello.id,
				role: if hello.from_offerer {
					Role::Connector
				} else {
					Role::Offerer
				},
			};
			let Some(rpc) = rpc.upgrade() else {
				return;
			};
			let found = {
				let inner = rpc.read().expect("read");
				let rank = inner
					.pipe_carriers
					.iter()
					.find(|(n, ..)| *n == name)
					.map(|(_, rank, _)| *rank);
				inner
					.sessions
					.get(&key)
					.cloned()
					.zip(rank)
					.map(|(shared, rank)| {
						(shared, rank, inner.pipe_carrier_usable(name, &key.peer))
					})
			};
			match found {
				Some((shared, rank, usable)) => shared.attach(name, rank, usable, stream, read_buf),
				None => debug!("pipe carrier {name} for unknown session {key:?}"),
			}
		});
	}

	#[cfg(test)]
	pub(crate) fn sim_state(&self) -> crate::sim::NodeState<C::Address> {
		let inner = self.inner.read().expect("read");
		let destinations = inner.set.destinations();
		crate::sim::NodeState {
			links: inner
				.connections
				.iter()
				.map(|c| {
					let link = crate::sim::LinkState {
						table: c.outbox.table_state(),
						acks: c.acks.len(),
						told: inner.set.told_to(&c.address),
						closed: c.is_closed(),
					};
					(c.address.clone(), link)
				})
				.collect(),
			next_hops: destinations
				.iter()
				.filter_map(|to| Some((to.clone(), inner.set.next_hop(to)?)))
				.collect(),
			routes: destinations,
			parked: inner
				.parked
				.iter()
				.filter(|(_, held)| !held.is_empty())
				.map(|(to, _)| to.clone())
				.collect(),
		}
	}

	#[cfg(test)]
	pub(crate) fn set_index_capacity(&self, capacity: u16) {
		self.inner.write().expect("write").index_capacity = capacity;
	}

	#[cfg(all(test, madsim))]
	pub(crate) fn set_session_config(&self, config: SessionConfig) {
		self.inner.write().expect("write").session_config = config;
	}

	pub fn forget(&self, address: C::Address) {
		let inner = self.inner.read().expect("read");
		let _ = inner.tx.send(RootEvent::Forget(address));
	}

	pub async fn wait_for_connection_to(&self, address: C::Address) -> Result<(), WaitError> {
		let mut wait = {
			let inner = self.inner.write().expect("write");
			let listener = inner.connect_tx.subscribe();
			if inner.set.has(&address) {
				return Ok(());
			}
			listener
		};
		loop {
			match wait.recv().await {
				Ok(a) if a == address => return Ok(()),
				Ok(_) => {}
				Err(_) => return Err(WaitError),
			}
		}
	}

	pub fn pipe_pair(&self, hint: &str) -> (Pipe, Pipe) {
		let token: Token = rand::random();
		let (me, tx, this, resource_ids) = {
			let mut inner = self.inner.write().expect("write");
			inner.broker.create(token);
			(
				inner.me.clone(),
				inner.tx.clone(),
				inner.this.clone(),
				inner.resource_ids.clone(),
			)
		};
		let host = peer_host::<C>(this, me.clone(), tx, resource_ids);
		let end = |offerer| {
			let ticket = Ticket {
				rendezvous: me.clone(),
				token,
				offerer,
			};
			Pipe::end(ticket.encode(), hint, host.clone())
		};
		(end(true), end(false))
	}

	/// Create a unidirectional rendezvous pipe pair `(PipeWriter, PipeReader)`.
	/// Either end may be connected locally or sent to another peer; the two ends
	/// rendezvous directly (upgrading to an out-of-band carrier such as Iroh when
	/// available) without proxying bytes through any intermediary.
	pub fn uni_pipe_pair(&self, hint: &str) -> (crate::PipeWriter, crate::PipeReader) {
		let (w, r) = self.pipe_pair(hint);
		(crate::PipeWriter::from_pipe(w), crate::PipeReader::from_pipe(r))
	}

	pub fn remote(&self, address: C::Address) -> Remote<C> {
		Remote {
			rpc: self.clone(),
			address,
			stream_window: DEFAULT_STREAM_WINDOW,
		}
	}
}

pub struct WaitError;

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct AlreadyConnected(pub Port);

#[derive(Debug, thiserror::Error)]
pub enum AddLinkError<A: AddressT> {
	#[error("there is a link to {:?} already", .0.peer)]
	AlreadyConnected(crate::hello::Link<A>),
	#[error("the link is one of {:?}", .0.me)]
	OtherAddress(crate::hello::Link<A>),
}

#[cfg(test)]
mod tests {
	#[cfg(madsim)]
	use std::time::Duration;

	use bytes::Bytes;
	#[cfg(madsim)]
	use pds_bytes_runtime::protobuf::write_varint;
	#[cfg(madsim)]
	use tokio::sync::mpsc::{Receiver, UnboundedReceiver, unbounded_channel};

	use super::{Encoded, MAX_REQUEST_ID};
	#[cfg(madsim)]
	use super::{JoinGuard, JoinWait, Joined, Reachability};
	use crate::generated::TrackPromise;
	use crate::generated::view::{HeaderBody, ResponseStatus, RpcFailure};
	#[cfg(madsim)]
	use crate::generated::{PipeHandle, ResourceId};
	#[cfg(madsim)]
	use crate::internal::{self, Incoming};
	#[cfg(madsim)]
	use crate::link::PEER;
	#[cfg(madsim)]
	use crate::outbox::Lane;
	use crate::packet::{self, RequestId};
	use crate::peer::CallTarget;
	#[cfg(madsim)]
	use crate::pipe::rendezvous::{Message, Ticket};
	#[cfg(madsim)]
	use crate::testing::connect_throttled;
	use crate::testing::generated::test::pinger;
	#[cfg(madsim)]
	use crate::testing::time::{now, sleep, timeout};
	#[cfg(madsim)]
	use crate::testing::{Pinger, connect};
	use crate::testing::{TestConfig, answering};
	#[cfg(madsim)]
	use crate::testing::{link, linked};
	#[cfg(madsim)]
	use crate::{Port, Rtt};
	use crate::{Resource, Rpc, pds};

	#[cfg(madsim)]
	const WAIT: Duration = Duration::from_secs(5);

	#[cfg(madsim)]
	fn client(rpc: &Rpc<TestConfig>, to: u32) -> pinger::Client<TestConfig> {
		crate::testing::pinger(rpc, to)
	}

	#[derive(Default, Clone)]
	struct Counting {
		pings: std::sync::Arc<std::sync::atomic::AtomicUsize>,
		seen: std::sync::Arc<std::sync::atomic::AtomicUsize>,
	}
	impl Counting {
		#[cfg(madsim)]
		fn counts(&self) -> (usize, usize) {
			use std::sync::atomic::Ordering::SeqCst;
			(self.pings.load(SeqCst), self.seen.load(SeqCst))
		}
	}
	impl pinger::Server<TestConfig> for Counting {
		async fn ping(&self, _from: u32, value: u64) -> Result<u64, pinger::Error> {
			self.pings.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
			Ok(value + 1)
		}
		async fn seen(&self, _from: u32, _value: u64) {
			self.seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
		}
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn a_cancelled_request_that_waits_for_a_route_is_never_sent() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let counting = Counting::default();
		pinger::Server::register_endpoints(counting.clone(), &b);

		let pending = tokio::spawn({
			let c = client(&a, 2);
			async move { c.ping(1).await }
		});
		sleep(Duration::from_millis(50)).await;
		pending.abort();
		let _ = pending.await;
		sleep(Duration::from_millis(50)).await;

		link(&a, &b);
		let answer = timeout(WAIT, client(&a, 2).ping(5))
			.await
			.expect("answered")
			.expect("response");
		assert_eq!(answer, 6);
		sleep(Duration::from_millis(50)).await;
		assert_eq!(counting.counts(), (1, 0));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn forgetting_an_address_drops_everything_that_waits_for_it() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let counting = Counting::default();
		pinger::Server::register_endpoints(counting.clone(), &b);

		let pending = tokio::spawn({
			let c = client(&a, 2);
			async move { c.ping(1).await }
		});
		client(&a, 2).seen(7).expect("notified");
		sleep(Duration::from_millis(50)).await;
		a.forget(2);
		let failed = timeout(WAIT, pending)
			.await
			.expect("failed in time")
			.expect("joined");
		assert!(failed.is_err());

		link(&a, &b);
		let answer = timeout(WAIT, client(&a, 2).ping(2))
			.await
			.expect("answered")
			.expect("response");
		assert_eq!(answer, 3);
		sleep(Duration::from_millis(50)).await;
		assert_eq!(counting.counts(), (1, 0));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn request_waits_for_route() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		answering(&b);

		let pending = tokio::spawn({
			let c = client(&a, 2);
			async move { c.ping(1).await }
		});
		sleep(Duration::from_millis(50)).await;
		assert!(!pending.is_finished());

		link(&a, &b);
		let answer = timeout(WAIT, pending)
			.await
			.expect("answered")
			.expect("joined");
		assert_eq!(answer.expect("response"), 2);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn an_offer_answering_an_abandoned_join_is_refused() {
		let b = Rpc::<TestConfig>::new(2);
		let token = [3; 16];
		let (tx, waiter) = tokio::sync::oneshot::channel();
		drop(waiter);
		{
			let mut inner = b.inner.write().expect("write");
			inner
				.joins
				.insert((token, false), JoinWait { rendezvous: 1, tx });
			let handle = PipeHandle {
				id: ResourceId(77),
				hint: "late".to_owned(),
				candidates: Vec::new(),
			};
			inner.rendezvous(
				1,
				Message::Joined {
					token,
					offerer: false,
					peer: 1,
					handle: Some(handle),
				},
			);
		}
		sleep(SETTLE).await;
		assert!(
			refused(&b, 1, 77),
			"the offerer was not told the join is gone"
		);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn an_offer_left_unread_by_a_cancelled_join_is_refused() {
		let b = Rpc::<TestConfig>::new(2);
		let (tx, joined) = tokio::sync::oneshot::channel();
		let handle = PipeHandle {
			id: ResourceId(78),
			hint: "unread".to_owned(),
			candidates: Vec::new(),
		};
		let delivered = tx.send(Ok(Joined::Peer {
			peer: 1,
			handle: Some(handle),
		}));
		assert!(delivered.is_ok());
		drop(JoinGuard {
			tx: b.inner.read().expect("read").tx.clone(),
			ticket: Ticket {
				rendezvous: 1,
				token: [4; 16],
				offerer: false,
			},
			joined,
			armed: true,
		});
		sleep(SETTLE).await;
		assert!(
			refused(&b, 1, 78),
			"the offerer was not told the join is gone"
		);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn the_other_local_end_sees_an_abandoned_end_close() {
		use tokio::io::AsyncReadExt as _;
		let a = Rpc::<TestConfig>::new(2);
		let token = [5; 16];
		let (gone, abandoned) = tokio::sync::oneshot::channel();
		drop(abandoned);
		let (tx, waiting) = tokio::sync::oneshot::channel();
		{
			let mut inner = a.inner.write().expect("write");
			inner.joins.insert(
				(token, true),
				JoinWait {
					rendezvous: 2,
					tx: gone,
				},
			);
			inner
				.joins
				.insert((token, false), JoinWait { rendezvous: 2, tx });
			for offerer in [true, false] {
				inner.rendezvous(
					2,
					Message::Joined {
						token,
						offerer,
						peer: 2,
						handle: None,
					},
				);
			}
			assert!(inner.local_halves.is_empty());
		}
		let Ok(Ok(Joined::Local(mut stream))) = waiting.await else {
			panic!("the waiting end got its stream");
		};
		let mut buf = [0; 1];
		let read = timeout(WAIT, stream.read(&mut buf)).await.expect("closed");
		assert_eq!(read.expect("read"), 0);
	}

	#[cfg(madsim)]
	fn refused(rpc: &Rpc<TestConfig>, offerer: u32, pipe: u64) -> bool {
		let inner = rpc.inner.read().expect("read");
		inner
			.parked
			.get(&offerer)
			.into_iter()
			.flatten()
			.any(|held| {
				let Ok(HeaderBody::Request(request)) = packet::decode(&held.message) else {
					return false;
				};
				let body = held.message.slice_ref(request.body);
				matches!(
					internal::decode::<u32>(request.method, &body),
					Ok(Incoming::PipeFailed { id, .. }) if id.0 == pipe
				)
			})
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn stale_connection_is_refused_until_replaced() {
		let (a, b) = linked();
		answering(&a);
		answering(&b);
		assert_eq!(client(&a, 2).ping(1).await.expect("response"), 2);

		a.remove_direct(2);
		let (pa, pb) = connect();
		a.add_direct(2, pa, Rtt(0))
			.expect("a dropped its old connection");
		let refused = b
			.add_direct(1, pb, Rtt(0))
			.expect_err("b still holds its old connection");
		b.replace_direct(1, refused.0, Rtt(0));

		let there = timeout(WAIT, client(&a, 2).ping(10))
			.await
			.expect("answered");
		assert_eq!(there.expect("response"), 11);
		let back = timeout(WAIT, client(&b, 1).ping(20))
			.await
			.expect("answered");
		assert_eq!(back.expect("response"), 21);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn request_waits_for_reconnect() {
		let (a, b) = linked();
		answering(&b);
		assert_eq!(client(&a, 2).ping(1).await.expect("response"), 2);

		a.remove_direct(2);
		b.remove_direct(1);
		let pending = tokio::spawn({
			let c = client(&a, 2);
			async move { c.ping(5).await }
		});
		sleep(Duration::from_millis(50)).await;
		assert!(!pending.is_finished());

		link(&a, &b);
		let answer = timeout(WAIT, pending)
			.await
			.expect("answered")
			.expect("joined");
		assert_eq!(answer.expect("response"), 6);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn held_messages_keep_order() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let (tx, mut rx) = unbounded_channel();
		pinger::Server::register_endpoints(
			Pinger {
				seen: Some(tx),
				..Default::default()
			},
			&b,
		);

		let c = client(&a, 2);
		for i in 0..10 {
			c.seen(i).expect("sent");
		}
		sleep(Duration::from_millis(50)).await;
		link(&a, &b);
		c.seen(10).expect("sent");

		let mut got = Vec::new();
		while got.len() < 11 {
			got.push(
				timeout(WAIT, rx.recv())
					.await
					.expect("delivered")
					.expect("open"),
			);
		}
		assert_eq!(got, (0..=10).collect::<Vec<_>>());
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn refused_transit_is_reported_to_the_sender() {
		use crate::testing::SEALED;

		let (a, hub) = linked();
		let sealed = Rpc::<TestConfig>::new(SEALED);
		let open = Rpc::<TestConfig>::new(3);
		link(&hub, &sealed);
		link(&hub, &open);
		answering(&sealed);
		answering(&open);
		for to in [SEALED, 3] {
			assert!(
				timeout(WAIT, a.wait_for_connection_to(to))
					.await
					.expect("routed")
					.is_ok()
			);
		}

		let refused = timeout(WAIT, client(&a, SEALED).ping(1))
			.await
			.expect("refusal reported");
		assert!(
			refused
				.expect_err("refused")
				.to_string()
				.contains("refused")
		);
		let through = timeout(WAIT, client(&a, 3).ping(1))
			.await
			.expect("answered");
		assert_eq!(through.expect("response"), 2);
		let direct = timeout(WAIT, client(&hub, SEALED).ping(1))
			.await
			.expect("answered");
		assert_eq!(direct.expect("response"), 2);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn refused_routes_are_not_learned() {
		use crate::testing::UNROUTED;

		let (a, hub) = linked();
		let unrouted = Rpc::<TestConfig>::new(UNROUTED);
		let open = Rpc::<TestConfig>::new(3);
		link(&hub, &unrouted);
		link(&hub, &open);
		answering(&unrouted);
		assert!(
			timeout(WAIT, a.wait_for_connection_to(3))
				.await
				.expect("routed")
				.is_ok()
		);
		assert!(
			timeout(WAIT, hub.wait_for_connection_to(UNROUTED))
				.await
				.expect("linked")
				.is_ok()
		);
		sleep(Duration::from_millis(100)).await;
		assert!(!a.inner.read().expect("read").set.has(&UNROUTED));

		drop(unrouted);
		sleep(Duration::from_millis(100)).await;
		assert!(a.inner.read().expect("read").set.has(&3));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn forward_failure_completes_the_right_request() {
		let (x, n) = linked();
		pinger::Server::register_endpoints(
			Pinger {
				delay: Some(Duration::from_millis(200)),
				..Default::default()
			},
			&n,
		);
		sleep(Duration::from_millis(50)).await;
		{
			let index = n
				.inner
				.read()
				.expect("read")
				.connection(&1)
				.expect("connected")
				.outbox
				.assign(99)
				.expect("free index");
			let mut inner = x.inner.write().expect("write");
			let outbox = &inner.connection(&2).expect("connected").outbox;
			assert!(outbox.learn(index, 99));
			let events = inner.set.advertised(2, 99, Rtt(0), vec![99]);
			inner.apply(events);
		}
		let to_n = tokio::spawn({
			let c = client(&x, 2);
			async move { c.ping(1).await }
		});
		sleep(Duration::from_millis(20)).await;
		let unreachable = timeout(WAIT, client(&x, 99).ping(1))
			.await
			.expect("forward failure reported");
		assert!(unreachable.is_err());
		let answer = timeout(WAIT, to_n)
			.await
			.expect("answered")
			.expect("joined");
		assert_eq!(answer.expect("response"), 2);
	}

	#[cfg(madsim)]
	fn unlink(a: &Rpc<TestConfig>, b: &Rpc<TestConfig>) {
		a.remove_direct(b.me());
		b.remove_direct(a.me());
	}
	#[cfg(madsim)]
	fn has(rpc: &Rpc<TestConfig>, address: u32) -> bool {
		rpc.inner.read().expect("read").set.has(&address)
	}
	#[cfg(madsim)]
	const SETTLE: Duration = Duration::from_millis(100);

	#[cfg(madsim)]
	#[tokio::test]
	async fn no_route_to_self() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		link(&a, &b);
		link(&b, &c);
		sleep(SETTLE).await;
		assert!(!has(&a, 1) && !has(&b, 2) && !has(&c, 3));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn dropped_peer_takes_its_subtree() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let e = Rpc::<TestConfig>::new(3);
		link(&a, &b);
		link(&a, &e);
		sleep(SETTLE).await;
		assert!(has(&e, 1) && has(&e, 2));
		unlink(&a, &e);
		sleep(SETTLE).await;
		assert!(!has(&e, 1) && !has(&e, 2));
		assert!(!has(&a, 3) && !has(&b, 3));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn vanished_node_leaves_cycle() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		let d = Rpc::<TestConfig>::new(4);
		answering(&d);
		link(&a, &b);
		link(&b, &c);
		link(&c, &a);
		link(&d, &a);
		sleep(SETTLE).await;
		for rpc in [&a, &b, &c] {
			let answer = timeout(WAIT, client(rpc, 4).ping(1))
				.await
				.expect("answered");
			assert_eq!(answer.expect("response"), 2);
		}
		unlink(&d, &a);
		sleep(SETTLE).await;
		assert!(!has(&a, 4) && !has(&b, 4) && !has(&c, 4));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn isolated_node_forgets_cycle() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		answering(&b);
		link(&a, &b);
		link(&b, &c);
		link(&c, &a);
		sleep(SETTLE).await;
		unlink(&a, &b);
		sleep(SETTLE).await;
		let answer = timeout(WAIT, client(&a, 2).ping(1))
			.await
			.expect("answered");
		assert_eq!(answer.expect("response via c"), 2);
		unlink(&a, &c);
		sleep(SETTLE).await;
		assert!(!has(&a, 2) && !has(&a, 3));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn reconnect_keeps_subtree_reachable() {
		let user = Rpc::<TestConfig>::new(1);
		let agent = Rpc::<TestConfig>::new(2);
		let plugin = Rpc::<TestConfig>::new(3);
		answering(&plugin);
		link(&user, &agent);
		link(&agent, &plugin);
		sleep(SETTLE).await;
		for _ in 0..3 {
			unlink(&user, &agent);
			link(&user, &agent);
		}
		let answer = timeout(WAIT, client(&user, 3).ping(1))
			.await
			.expect("answered");
		assert_eq!(answer.expect("response"), 2);
		sleep(SETTLE).await;
		assert!(has(&user, 3) && has(&plugin, 1));
	}

	#[cfg(madsim)]
	fn fake_peer(rpc: &Rpc<TestConfig>, address: u32) -> Port {
		let (ours, theirs) = connect();
		rpc.add_direct(address, ours, Rtt(0))
			.expect("first connection");
		theirs
	}
	#[cfg(madsim)]
	fn index_of(address: u32) -> u16 {
		u16::try_from(address).expect("small test address")
	}
	fn wire(message: Bytes, sender: u16, receiver: u16) -> Bytes {
		let slots = packet::slots(&message).expect("well-formed");
		packet::stamp(message, slots, sender, receiver)
	}
	#[cfg(madsim)]
	fn learn(rpc: &Rpc<TestConfig>, from: u32, to: u32, rtt: u32) {
		let mut inner = rpc.inner.write().expect("write");
		let outbox = &inner.connection(&from).expect("connected").outbox;
		assert!(outbox.learn(index_of(to), to));
		let events = inner.set.advertised(from, to, Rtt(rtt), vec![to]);
		inner.apply(events);
	}
	#[cfg(madsim)]
	async fn forwarded_rid(rx: &mut Receiver<Bytes>, to: u32) -> RequestId {
		loop {
			let bytes = timeout(WAIT, rx.recv())
				.await
				.expect("forwarded")
				.expect("open");
			if let Ok(header) = packet::decode(&bytes) {
				let (_, receiver) = packet::indexes(&header);
				if let HeaderBody::Request(request) = header {
					if let crate::generated::HeaderBodyRequestRid::Some(rid) = request.rid {
						if receiver == index_of(to) {
							return rid;
						}
					}
				}
			}
		}
	}
	#[cfg(madsim)]
	fn varint(value: u64) -> Vec<u8> {
		let mut output = pds::Output::new();
		write_varint(&mut output, value);
		output.into_inner()
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn forward_error_survives_route_withdrawal() {
		let r = Rpc::<TestConfig>::new(1);
		let m = Rpc::<TestConfig>::new(3);
		link(&r, &m);
		let Port {
			sender: n_tx,
			receiver: mut n_rx,
			abort_handle: _n_abort,
		} = fake_peer(&r, 2);
		sleep(SETTLE).await;
		learn(&r, 2, 99, 0);
		learn(&r, 3, 99, 5);
		let pending = tokio::spawn({
			let c = client(&r, 99);
			async move { c.ping(1).await }
		});
		let rid = forwarded_rid(&mut n_rx, 99).await;
		{
			let mut inner = r.inner.write().expect("write");
			let events = inner.set.withdrawn(2, 99);
			inner.apply(events);
		}
		assert!(has(&r, 99));
		n_tx.send(packet::response_failed(&rid, &1u32, false, &RpcFailure::Internal("no route")).message)
			.await
			.expect("open");
		let result = timeout(WAIT, pending)
			.await
			.expect("completed")
			.expect("joined");
		assert!(result.is_err());
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn success_only_from_target() {
		let r = Rpc::<TestConfig>::new(1);
		let Port {
			sender: n_tx,
			receiver: mut n_rx,
			abort_handle: _n_abort,
		} = fake_peer(&r, 2);
		sleep(SETTLE).await;
		learn(&r, 2, 99, 0);
		let pending = tokio::spawn({
			let c = client(&r, 99);
			async move { c.ping(1).await }
		});
		let rid = forwarded_rid(&mut n_rx, 99).await;
		n_tx.send(packet::response_ok(&rid, &1u32, false, &varint(41)).message)
			.await
			.expect("open");
		sleep(SETTLE).await;
		assert!(!pending.is_finished());
		let relayed = packet::response_ok(&rid, &1u32, false, &varint(2)).message;
		n_tx.send(wire(relayed, index_of(99), PEER))
			.await
			.expect("open");
		let result = timeout(WAIT, pending)
			.await
			.expect("completed")
			.expect("joined");
		assert_eq!(result.expect("response"), 2);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn stalled_peer_is_dropped() {
		let a = Rpc::<TestConfig>::new(1);
		let deaf = Port::new(|rx, tx| async move {
			let _held = (rx, tx);
			std::future::pending::<()>().await
		});
		a.add_direct(2, deaf, Rtt(0)).expect("first connection");
		assert!(has(&a, 2));
		let remote = a.remote(2);
		for _ in 0..(crate::outbox::CONTROL_HIGH / (64 << 10) + 4) {
			remote
				.__notify(pinger::SERVICE_ID, pinger::method::SEEN, |output| {
					output.write(&[0; 64 << 10]);
					Ok(())
				})
				.expect("queued");
		}
		timeout(WAIT, async {
			while has(&a, 2) {
				sleep(Duration::from_millis(10)).await;
			}
		})
		.await
		.expect("the deaf peer was dropped");
	}

	struct Stuck;
	impl pinger::Server<TestConfig> for Stuck {
		async fn ping(&self, _from: u32, value: u64) -> Result<u64, pinger::Error> {
			Ok(value)
		}
		async fn seen(&self, _from: u32, _value: u64) {
			std::future::pending::<()>().await
		}
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn inbound_is_bounded_while_the_rpc_is_busy() {
		let b = Rpc::<TestConfig>::new(2);
		pinger::Server::register_endpoints(Stuck, &b);
		let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
		let port = Port::new({
			let accepted = accepted.clone();
			move |rx, tx| async move {
				let _rx = rx;
				for i in 0..1000u64 {
					let message = packet::request(
						&2u32,
						&CallTarget::Service(pinger::SERVICE_ID),
						pinger::method::SEEN,
						None,
						false,
						TrackPromise::No,
						&varint(i),
					)
					.message;
					if tx.send(message).await.is_err() {
						return;
					}
					accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
				}
			}
		});
		b.add_direct(1, port, Rtt(0)).expect("first connection");
		sleep(SETTLE).await;
		let accepted = accepted.load(std::sync::atomic::Ordering::SeqCst);
		assert!(
			accepted <= crate::port::INBOUND + 2,
			"{accepted} packets were accepted while the rpc was blocked"
		);
	}

	fn empty() -> Encoded {
		Encoded::raw(vec![])
	}

	#[tokio::test]
	async fn request_id_wraps_within_js_safe_range() {
		let x = Rpc::<TestConfig>::new(1);
		let mut inner = x.inner.write().expect("write");
		inner.last_request_id = MAX_REQUEST_ID - 1;
		let (_a, a) = inner.request(99, 0, 0, false, empty());
		let (_b, b) = inner.request(99, 0, 0, false, empty());
		let (_c, c) = inner.request(99, 0, 0, false, empty());
		inner.last_request_id = MAX_REQUEST_ID;
		let (_d, d) = inner.request(99, 0, 0, false, empty());
		let ids: Vec<u64> = [&a, &b, &c, &d].iter().map(|g| g.rid.0).collect();
		assert_eq!(ids, vec![MAX_REQUEST_ID, 1, 2, 3]);
		assert_eq!(MAX_REQUEST_ID, 9_007_199_254_740_991);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn control_overtakes_queued_bulk() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		answering(&b);
		let (pa, pb) = connect_throttled(Duration::from_millis(2));
		a.add_direct(2, pa, Rtt(0)).expect("first connection");
		b.add_direct(1, pb, Rtt(0)).expect("first connection");
		sleep(SETTLE).await;
		let outbox = a
			.inner
			.read()
			.expect("read")
			.connection(&2)
			.expect("connected")
			.outbox
			.clone();
		let filler = packet::request(
			&2u32,
			&CallTarget::Service(0xdead_beef),
			0,
			None,
			false,
			TrackPromise::No,
			&[0; 1024],
		)
		.message;
		for _ in 0..200 {
			outbox.push(filler.clone(), Lane::Bulk(0)).expect("open");
		}
		let started = now();
		let answer = timeout(WAIT, client(&a, 2).ping(1))
			.await
			.expect("answered");
		assert_eq!(answer.expect("response"), 2);
		assert!(
			started.elapsed() < Duration::from_millis(100),
			"ping waited {:?} behind bulk data",
			started.elapsed()
		);
		assert!(
			outbox.bulk_bytes() > 100 << 10,
			"bulk drained before the ping: {}",
			outbox.bulk_bytes()
		);
	}

	#[cfg(madsim)]
	fn datagram_sink(rpc: &Rpc<TestConfig>, channel: u64) -> UnboundedReceiver<(u32, Bytes)> {
		let (tx, rx) = unbounded_channel();
		rpc.on_datagram(channel, move |from, payload| {
			let _ = tx.send((from, payload));
		});
		rx
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn datagrams_arrive_directly_and_over_hops() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		link(&a, &b);
		link(&b, &c);
		let mut at_b = datagram_sink(&b, 7);
		let mut at_c = datagram_sink(&c, 7);
		sleep(SETTLE).await;
		assert!(a.remote(2).datagram(7, b"near"));
		assert!(a.remote(3).datagram(7, b"far"));
		let near = timeout(WAIT, at_b.recv())
			.await
			.expect("near")
			.expect("open");
		let far = timeout(WAIT, at_c.recv())
			.await
			.expect("far")
			.expect("open");
		assert_eq!(near, (1, Bytes::from_static(b"near")));
		assert_eq!(far, (1, Bytes::from_static(b"far")));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn datagrams_are_dropped_not_queued() {
		let a = Rpc::<TestConfig>::new(1);
		assert!(!a.remote(2).datagram(7, b"nowhere"), "no route");
		let b = Rpc::<TestConfig>::new(2);
		let (pa, pb) = connect_throttled(Duration::from_millis(50));
		a.add_direct(2, pa, Rtt(0)).expect("first connection");
		b.add_direct(1, pb, Rtt(0)).expect("first connection");
		sleep(SETTLE).await;
		let mut sent = 0;
		while a.remote(2).datagram(7, &[0; 16 << 10]) {
			sent += 1;
			assert!(sent < 1000, "the bulk budget never filled");
		}
		assert!(sent >= 4);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn unknown_endpoint_answers_with_an_error() {
		let (a, _b) = linked();
		let result = timeout(WAIT, client(&a, 2).ping(1))
			.await
			.expect("answered");
		let error = result.expect_err("nobody serves ping");
		assert!(
			matches!(error, pinger::Error::Rpc(crate::RpcError::UnknownService)),
			"{error}"
		);
	}

	#[tokio::test]
	#[should_panic(expected = "have the same id")]
	async fn colliding_service_ids_panic() {
		let a = Rpc::<TestConfig>::new(1);
		a.__register_service(pinger::SERVICE_ID, "other::Service");
		answering(&a);
	}

	#[tokio::test]
	#[should_panic(expected = "have the same id")]
	async fn internal_service_id_is_reserved() {
		let a = Rpc::<TestConfig>::new(1);
		a.__register_service(crate::internal::ID, "other::Service");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn withdrawn_index_is_reused_after_ack() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		b.set_index_capacity(1);
		link(&a, &b);
		let _first = fake_peer(&b, 3);
		sleep(SETTLE).await;
		let _second = fake_peer(&b, 4);
		sleep(SETTLE).await;
		assert!(has(&a, 3));
		assert!(!has(&a, 4), "the only index is taken");

		b.remove_direct(3);
		sleep(SETTLE).await;
		assert!(!has(&a, 3));
		assert!(has(&a, 4), "freed index went to the waiting route");
		let outbox = |rpc: &Rpc<TestConfig>, to: u32| {
			let inner = rpc.inner.read().expect("read");
			inner.connection(&to).expect("connected").outbox.clone()
		};
		assert_eq!(outbox(&b, 1).assigned(&4), Some(1));
		assert_eq!(outbox(&a, 2).learned(1), Some(4));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn requests_cross_an_indexed_hop() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		answering(&c);
		link(&a, &b);
		link(&b, &c);
		sleep(SETTLE).await;
		let answer = timeout(WAIT, client(&a, 3).ping(20))
			.await
			.expect("answered");
		assert_eq!(answer.expect("response"), 21);
		let Port {
			sender: _tap_tx,
			receiver: mut tap,
			abort_handle: _tap_abort,
		} = fake_peer(&b, 9);
		sleep(SETTLE).await;
		while tap.try_recv().is_ok() {}
		let remote = a.remote(9);
		remote
			.__notify(pinger::SERVICE_ID, pinger::method::SEEN, |output| {
				output.write(&varint(5));
				Ok(())
			})
			.map_err(|_| ())
			.expect("sent");
		let forwarded = timeout(WAIT, tap.recv())
			.await
			.expect("forwarded")
			.expect("open");
		let header = packet::decode(&forwarded).expect("well-formed");
		let (sender, receiver) = packet::indexes(&header);
		assert_eq!(receiver, PEER, "the last hop addresses its peer");
		let b_to_9 = {
			let inner = b.inner.read().expect("read");
			inner.connection(&9).expect("connected").outbox.clone()
		};
		assert_eq!(b_to_9.assigned(&1), Some(sender));
	}

	#[cfg(madsim)]
	type Hidden = std::sync::Arc<std::sync::Mutex<std::collections::HashSet<(u32, u32)>>>;
	#[cfg(madsim)]
	fn hiding(rpc: &Rpc<TestConfig>, pairs: &[(u32, u32)]) -> Hidden {
		let hidden = Hidden::default();
		hidden.lock().expect("lock").extend(pairs.iter().copied());
		rpc.set_export_filter({
			let hidden = hidden.clone();
			move |neighbor, to, _path| !hidden.lock().expect("lock").contains(&(*neighbor, *to))
		});
		hidden
	}
	#[cfg(madsim)]
	fn seen_by(rpc: &Rpc<TestConfig>) -> UnboundedReceiver<u64> {
		let (tx, rx) = unbounded_channel();
		pinger::Server::register_endpoints(
			Pinger {
				#[cfg(madsim)]
				delay: None,
				seen: Some(tx),
			},
			rpc,
		);
		rx
	}
	#[cfg(madsim)]
	fn seen(value: u64) -> Bytes {
		packet::request(
			&0u32,
			&CallTarget::Service(pinger::SERVICE_ID),
			pinger::method::SEEN,
			None,
			false,
			TrackPromise::No,
			&varint(value),
		)
		.message
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn export_refused_routes_are_not_offered() {
		use crate::testing::UNEXPORTED;

		let (a, hub) = linked();
		let b = Rpc::<TestConfig>::new(3);
		let unexported = Rpc::<TestConfig>::new(UNEXPORTED);
		let _hidden = hiding(&hub, &[(3, 1)]);
		let mut seen = seen_by(&b);
		link(&hub, &b);
		link(&hub, &unexported);
		sleep(SETTLE).await;
		assert!(has(&a, 3) && !has(&b, 1));
		assert!(has(&hub, UNEXPORTED) && !has(&a, UNEXPORTED) && !has(&b, UNEXPORTED));
		assert!(has(&unexported, 1) && has(&unexported, 3));

		let refused = timeout(WAIT, client(&a, 3).ping(1))
			.await
			.expect("refusal reported");
		assert!(
			refused
				.expect_err("refused")
				.to_string()
				.contains("could not forward")
		);
		client(&a, 3).seen(1).expect("sent");
		sleep(SETTLE).await;
		assert!(seen.try_recv().is_err());
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn sender_which_was_not_offered_is_dropped() {
		let b = Rpc::<TestConfig>::new(3);
		let mut seen = seen_by(&b);
		let Port {
			sender: hub,
			receiver: _hub_rx,
			abort_handle: _hub_abort,
		} = fake_peer(&b, 2);

		hub.send(wire(self::seen(1), index_of(1), PEER))
			.await
			.expect("open");
		sleep(SETTLE).await;
		assert!(seen.try_recv().is_err());

		hub.send(internal::add_forwarded(&3u32, index_of(1), &1u32, Rtt(0), &[]).message)
			.await
			.expect("open");
		hub.send(wire(self::seen(2), index_of(1), PEER))
			.await
			.expect("open");
		let got = timeout(WAIT, seen.recv()).await.expect("delivered");
		assert_eq!(got, Some(2));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn reexport_applies_a_changed_filter() {
		let (a, hub) = linked();
		let b = Rpc::<TestConfig>::new(3);
		let far = Rpc::<TestConfig>::new(4);
		answering(&a);
		let hidden = hiding(&hub, &[(3, 1)]);
		link(&hub, &b);
		link(&b, &far);
		sleep(SETTLE).await;
		assert!(has(&a, 4) && !has(&b, 1) && !has(&far, 1));

		hidden.lock().expect("lock").clear();
		sleep(SETTLE).await;
		assert!(!has(&b, 1), "the filter is applied on reexport");
		hub.reexport(Some(&3));
		for rpc in [&b, &far] {
			let answer = timeout(WAIT, client(rpc, 1).ping(1))
				.await
				.expect("answered");
			assert_eq!(answer.expect("response"), 2);
		}

		hidden.lock().expect("lock").extend([(3, 1), (1, 3)]);
		hub.reexport(None);
		sleep(SETTLE).await;
		assert!(!has(&b, 1) && !has(&far, 1) && !has(&a, 3));
		assert!(has(&a, 4) && has(&b, 4) && has(&far, 2));

		hidden.lock().expect("lock").clear();
		hub.reexport(None);
		let answer = timeout(WAIT, client(&far, 1).ping(2))
			.await
			.expect("answered");
		assert_eq!(answer.expect("response"), 3);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn setting_a_filter_withdraws_offered_routes() {
		let (a, hub) = linked();
		let b = Rpc::<TestConfig>::new(3);
		link(&hub, &b);
		sleep(SETTLE).await;
		assert!(has(&b, 1));
		let _hidden = hiding(&hub, &[(3, 1)]);
		sleep(SETTLE).await;
		assert!(!has(&b, 1) && has(&a, 3));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn refused_route_is_not_leaked_by_updates() {
		let a = Rpc::<TestConfig>::new(1);
		let via = Rpc::<TestConfig>::new(4);
		let hub = Rpc::<TestConfig>::new(2);
		let b = Rpc::<TestConfig>::new(3);
		let _hidden = hiding(&hub, &[(3, 1)]);
		let (pa, pv) = connect();
		a.add_direct(4, pa, Rtt(5)).expect("first connection");
		via.add_direct(1, pv, Rtt(5)).expect("first connection");
		let (pv, ph) = connect();
		via.add_direct(2, pv, Rtt(5)).expect("first connection");
		hub.add_direct(4, ph, Rtt(5)).expect("first connection");
		link(&hub, &b);
		sleep(SETTLE).await;
		assert!(has(&hub, 1) && has(&b, 4) && !has(&b, 1));

		link(&a, &hub);
		sleep(SETTLE).await;
		assert!(!has(&b, 1));
		unlink(&a, &hub);
		sleep(SETTLE).await;
		assert!(has(&hub, 1) && !has(&b, 1));
		unlink(&hub, &b);
		link(&hub, &b);
		sleep(SETTLE).await;
		assert!(has(&b, 4) && !has(&b, 1));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn refused_route_is_not_leaked_by_index_reuse() {
		let hub = Rpc::<TestConfig>::new(2);
		let b = Rpc::<TestConfig>::new(3);
		hub.set_index_capacity(1);
		let hidden = hiding(&hub, &[]);
		link(&hub, &b);
		let _first = fake_peer(&hub, 4);
		sleep(SETTLE).await;
		let _waiting = fake_peer(&hub, 1);
		sleep(SETTLE).await;
		assert!(has(&b, 4) && !has(&b, 1), "the only index is taken");

		hidden.lock().expect("lock").insert((3, 1));
		hub.reexport(Some(&3));
		hub.remove_direct(4);
		sleep(SETTLE).await;
		assert!(!has(&b, 4));
		assert!(!has(&b, 1), "freed index is not given to a refused route");

		let _later = fake_peer(&hub, 5);
		sleep(SETTLE).await;
		assert!(has(&b, 5) && !has(&b, 1));

		hidden.lock().expect("lock").clear();
		hub.reexport(Some(&3));
		hub.remove_direct(5);
		sleep(SETTLE).await;
		assert!(has(&b, 1), "freed index went to the allowed route");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn reachability_is_reported() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		let mut events = a.reachability();
		let dropped = a.reachability();
		let mut next = async || timeout(WAIT, events.recv()).await.expect("reported");
		link(&a, &b);
		assert_eq!(next().await, Some((2, Reachability::Reachable)));
		link(&b, &c);
		assert_eq!(next().await, Some((3, Reachability::Reachable)));
		unlink(&b, &c);
		assert_eq!(next().await, Some((3, Reachability::Unreachable)));
		link(&b, &c);
		assert_eq!(next().await, Some((3, Reachability::Reachable)));

		drop(dropped);
		unlink(&a, &b);
		assert_eq!(next().await, Some((3, Reachability::Unreachable)));
		assert_eq!(next().await, Some((2, Reachability::Unreachable)));
		assert_eq!(a.inner.read().expect("read").reachability.len(), 1);
	}

	#[test]
	fn envelope_round_trips() {
		let message = packet::request(
			&2u32,
			&CallTarget::Service(0xdeadbeef),
			300,
			Some(&RequestId(7)),
			false,
			TrackPromise::No,
			b"body",
		)
		.message;
		let message = wire(message, 513, 7);
		let header = packet::decode(&message).expect("request envelope");
		assert_eq!(packet::indexes(&header), (513, 7));
		let HeaderBody::Request(view) = header else {
			panic!("request envelope");
		};
		assert_eq!(
			(view.target, view.method, view.rid, view.bulk),
			(
				crate::generated::HeaderBodyRequestTarget::Service(0xdeadbeef),
				300,
				crate::generated::HeaderBodyRequestRid::Some(RequestId(7)),
				crate::generated::BulkFlag::No,
			)
		);
		assert_eq!(view.body, b"body");
		let owned = crate::decode_shared(&message, crate::generated::header::deserialize).unwrap();
		assert!(
			matches!(owned.body, crate::generated::HeaderBody::Request(r) if r.body[..] == b"body"[..])
		);

		let message =
			packet::response_failed(&RequestId(7), &1u32, false, &RpcFailure::Internal("boom")).message;
		let message = wire(message, 3, 65535);
		let header = packet::decode(&message).expect("response envelope");
		assert_eq!(packet::indexes(&header), (3, 65535));
		let HeaderBody::Response(view) = header else {
			panic!("response envelope");
		};
		assert_eq!(
			(view.rid, view.status),
			(
				RequestId(7),
				ResponseStatus::Failed(RpcFailure::Internal("boom"))
			)
		);
	}

	fn encode_context(rpc: &Rpc<TestConfig>) -> pds::EncodeContext {
		pds::EncodeContext::peer(rpc.remote(9).peer_dyn())
	}

	fn serialized_resource_id(rpc: &Rpc<TestConfig>, resource: &Resource<u64>) -> Vec<u8> {
		let mut output = pds::Output::with_sink(encode_context(rpc));
		pds::resource::serialize(resource, &mut output).expect("serialized");
		output.into_inner()
	}

	#[tokio::test]
	async fn resource_ids_are_allocated_per_rpc() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let resource = || Resource::new(0u64, || {});
		assert_eq!(serialized_resource_id(&a, &resource()), [1]);
		assert_eq!(serialized_resource_id(&a, &resource()), [2]);
		assert_eq!(serialized_resource_id(&b, &resource()), [1]);
		assert_eq!(serialized_resource_id(&a, &resource()), [3]);
		assert_eq!(serialized_resource_id(&b, &resource()), [2]);
	}

	#[tokio::test]
	async fn resource_takes_its_id_from_the_context_it_is_encoded_under() {
		use crate::testing::generated::varu64_resource;

		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		for _ in 0..200 {
			a.inner.read().expect("read").resource_ids.next();
		}

		let sized = Resource::new(0u64, || {});
		let mut abandoned = encode_context(&a);
		assert_eq!(varu64_resource::size_of(&sized, &mut abandoned), 3);
		assert_eq!(varu64_resource::size_of(&sized, &mut abandoned), 3);
		let mut output = pds::Output::with_sink(encode_context(&b));
		let size = varu64_resource::size_of(&sized, output.sink_mut());
		assert_eq!(size, 2);
		varu64_resource::serialize(&sized, &mut output).expect("serialized");
		assert_eq!(output.into_inner(), [1, 0]);

		let unsized_again = Resource::new(0u64, || {});
		assert_eq!(pds::resource::id_size(&unsized_again, &mut abandoned), 2);
		assert_eq!(serialized_resource_id(&b, &unsized_again), [2]);
		assert_eq!(
			serialized_resource_id(&a, &Resource::new(0u64, || {})),
			[203, 1]
		);
	}
}
