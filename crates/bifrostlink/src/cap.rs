use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::sync::{Notify, oneshot};
use tokio::task::AbortHandle;

use crate::context::{DecodeContext, DecodeInput, EncodeContext, EncodeOutput};
use crate::error::{
	HandlerError, RpcError, rpc_error_to_wire_error, wire_error_broken, wire_error_into_typed,
	wire_error_revoked, wire_error_to_handler_error, wire_error_to_rpc_error,
};
pub use crate::generated::CapId;
use crate::generated::{RpcFailure, TrackPromise, WireError, WireThrownError};
use crate::packet::RequestId;
use crate::pds;
use crate::peer::{CallTarget, DynPeer, UnaryOutcome};
use crate::resume::ReconnectWaiter;
use crate::rpc::Encoded;
use crate::stream::Stream;

/// Method dispatch classification reported by a [`DynCapServer`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapMethodFlags {
	Request {
		cancel: bool,
		bulk: bool,
	},
	Notification {
		blocking: bool,
		bulk: bool,
	},
	/// Transparent proxy forwarding to an upstream capability.
	Proxy,
}

/// Type-erased server-side call context handed to generated interface::Server dispatchers.
#[doc(hidden)]
pub struct DynCall {
	peer: Option<Arc<dyn DynPeer>>,
	owner_cap: Option<CapId>,
	body: Bytes,
	local_caps: Vec<CapHandle>,
	track_promise: TrackPromise,
	bulk: bool,
}

impl DynCall {
	pub(crate) fn remote(
		peer: Arc<dyn DynPeer>,
		owner_cap: Option<CapId>,
		body: Bytes,
		track_promise: TrackPromise,
		bulk: bool,
	) -> Self {
		Self {
			peer: Some(peer),
			owner_cap,
			body,
			local_caps: Vec::new(),
			track_promise,
			bulk,
		}
	}

	pub(crate) fn local(
		body: Bytes,
		local_caps: Vec<CapHandle>,
		track_promise: TrackPromise,
		bulk: bool,
	) -> Self {
		Self {
			peer: None,
			owner_cap: None,
			body,
			local_caps,
			track_promise,
			bulk,
		}
	}

	pub(crate) fn raw_body(&self) -> &[u8] {
		&self.body
	}

	pub(crate) fn track_promise(&self) -> TrackPromise {
		self.track_promise
	}

	pub(crate) fn is_bulk(&self) -> bool {
		self.bulk
	}

	pub fn decode<T, X: Into<pds::LinkError>>(
		&self,
		decode: impl FnOnce(&mut DecodeInput) -> Result<T, X>,
	) -> Result<T, HandlerError> {
		let res = match &self.peer {
			Some(peer) => DecodeContext::peer(peer.clone()).decode(&self.body, decode),
			None => DecodeContext::local(&self.local_caps).decode(&self.body, decode),
		};
		res.map_err(|e| HandlerError::BadRequest(e.to_string()))
	}

	pub fn encode(
		&self,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
	) -> Result<Encoded, HandlerError> {
		encode_for_peer_scoped(self.peer.as_ref(), self.owner_cap, serialize)
			.map_err(HandlerError::Rpc)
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

/// Type-erased capability server trait implemented by generated `interface` wrappers.
#[doc(hidden)]
pub trait DynCapServer: Send + Sync + 'static {
	fn interface_id(&self) -> u32;
	fn interface_name(&self) -> &'static str;
	fn method_flags(&self, method: u32) -> Option<CapMethodFlags>;

	/// Invoked when the capability is released (client drop, disconnect without grace, or grace expiry).
	fn on_release(&self) {}

	fn on_revoke(&self, _reason: &WireError) {
		self.on_release();
	}

	/// True for interfaces declared with `interface(Name, resume)`.
	fn is_resumable(&self) -> bool {
		false
	}

	/// Optional server-chosen stable opaque resume token for resumable interfaces.
	fn resume_id(&self) -> Option<Vec<u8>> {
		None
	}

	fn dispatch_request(
		&self,
		method: u32,
		call: DynCall,
	) -> BoxFuture<'static, Result<Encoded, HandlerError>>;

	fn dispatch_notification(&self, method: u32, call: DynCall) -> BoxFuture<'static, ()>;
}

/// Helper used by generated code for void/unit responses.
#[doc(hidden)]
pub fn decode_unit(_input: &mut DecodeInput) -> pds::LinkResult<()> {
	Ok(())
}

// ---------------------------------------------------------------------------
// Server-side Capability Revocation Controller (`RawCapControl` & `CapControl<E>`)
// ---------------------------------------------------------------------------

type RevokeHook = Box<dyn Fn(WireError) + Send + Sync>;

struct RawControlState {
	revoked: Option<WireError>,
	hooks: Vec<RevokeHook>,
}

/// Type-erased server-side revocation handle shared across all exports of a local capability.
#[doc(hidden)]
pub struct RawCapControl {
	state: Mutex<RawControlState>,
}

impl RawCapControl {
	pub(crate) fn new() -> Arc<Self> {
		Arc::new(Self {
			state: Mutex::new(RawControlState {
				revoked: None,
				hooks: Vec::new(),
			}),
		})
	}

	pub(crate) fn revoke(&self, reason: WireError) {
		let hooks = {
			let mut st = self.state.lock().expect("cap control lock");
			if st.revoked.is_some() {
				return;
			}
			st.revoked = Some(reason.clone());
			std::mem::take(&mut st.hooks)
		};
		for hook in hooks {
			hook(reason.clone());
		}
	}

	pub(crate) fn revoked_reason(&self) -> Option<WireError> {
		self.state.lock().expect("cap control lock").revoked.clone()
	}

	pub(crate) fn is_revoked(&self) -> bool {
		self.state
			.lock()
			.expect("cap control lock")
			.revoked
			.is_some()
	}

	/// Register a revocation listener (used when exporting to a peer or proxying).
	/// Returns `Some(err)` immediately if already revoked.
	pub(crate) fn add_hook(&self, hook: RevokeHook) -> Option<WireError> {
		let mut st = self.state.lock().expect("cap control lock");
		if let Some(reason) = &st.revoked {
			return Some(reason.clone());
		}
		st.hooks.push(hook);
		None
	}
}

/// Typed server-side revocation controller returned by `interface::Client::controlled`.
///
/// Calling [`CapControl::revoke`] revokes the capability across all peers to which it was
/// exported (including while detached in the grace table), aborts all scoped requests and
/// child streams, resets scoped pipes, and delivers the typed error to clients.
pub struct CapControl<E> {
	raw: Arc<RawCapControl>,
	encode_err: fn(E) -> HandlerError,
}

impl<E> Clone for CapControl<E> {
	fn clone(&self) -> Self {
		Self {
			raw: self.raw.clone(),
			encode_err: self.encode_err,
		}
	}
}

impl<E> fmt::Debug for CapControl<E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("CapControl")
			.field("revoked", &self.is_revoked())
			.finish()
	}
}

impl<E> CapControl<E> {
	#[doc(hidden)]
	pub fn __new(raw: Arc<RawCapControl>, encode_err: fn(E) -> HandlerError) -> Self {
		Self { raw, encode_err }
	}

	/// Revoke this capability with a typed error (encoded using the interface's `throws(...)` schema)
	/// or an `RpcError`.
	pub fn revoke(&self, error: E) {
		let wire = (self.encode_err)(error).into_wire_error();
		self.raw.revoke(wire);
	}

	/// Revoke this capability with a plain string message (`RpcError::Revoked(reason)`).
	pub fn revoke_message(&self, reason: impl Into<String>) {
		self.raw.revoke(wire_error_revoked(reason));
	}

	/// Returns `true` if this capability has been revoked.
	pub fn is_revoked(&self) -> bool {
		self.raw.is_revoked()
	}
}

// ---------------------------------------------------------------------------
// Promise Pipelining (`PromiseAnchor`, `IncomingPromiseState`)
// ---------------------------------------------------------------------------

/// Helper used during promise resolution to bind capability paths.
#[doc(hidden)]
pub struct PromiseResolver {
	caps: HashMap<Vec<u32>, CapHandle>,
}

impl PromiseResolver {
	fn new() -> Self {
		Self {
			caps: HashMap::new(),
		}
	}

	pub fn resolve_path(&mut self, path: &[u32], handle: CapHandle) {
		self.caps.insert(path.to_vec(), handle);
	}
}

/// Builder context passed to generated pipeline constructors.
#[doc(hidden)]
pub struct PromiseCtx {
	anchor: Arc<PromiseAnchor>,
}

impl PromiseCtx {
	pub(crate) fn new(anchor: Arc<PromiseAnchor>) -> Self {
		Self { anchor }
	}

	pub fn cap_at(&self, path: &[u32]) -> CapHandle {
		self.anchor.cap_at(path)
	}
}

enum AnchorState {
	Pending {
		handles: Vec<(Vec<u32>, Arc<OnceLock<Result<CapHandle, WireError>>>)>,
		pending_sends: usize,
	},
	Resolved {
		caps: HashMap<Vec<u32>, CapHandle>,
		pending_sends: usize,
	},
	Failed {
		reason: WireError,
		pending_sends: usize,
	},
}

pub(crate) struct AnchorSendToken {
	anchor: Arc<PromiseAnchor>,
}

impl Drop for AnchorSendToken {
	fn drop(&mut self) {
		let mut st = self.anchor.state.lock().expect("anchor lock");
		let should_finish = match &mut *st {
			AnchorState::Pending { pending_sends, .. } => {
				*pending_sends -= 1;
				false
			}
			AnchorState::Resolved { pending_sends, .. }
			| AnchorState::Failed { pending_sends, .. } => {
				*pending_sends -= 1;
				*pending_sends == 0
			}
		};
		if should_finish {
			self.anchor.send_finish_once();
		}
	}
}

pub(crate) struct PromiseAnchor {
	peer: Option<Arc<dyn DynPeer>>,
	rid: RequestId,
	state: Mutex<AnchorState>,
	notify: Notify,
	finished: AtomicBool,
	pipelined: AtomicBool,
}

impl PromiseAnchor {
	pub(crate) fn new_remote(peer: Arc<dyn DynPeer>, rid: RequestId) -> Arc<Self> {
		Arc::new(Self {
			peer: Some(peer),
			rid,
			state: Mutex::new(AnchorState::Pending {
				handles: Vec::new(),
				pending_sends: 0,
			}),
			notify: Notify::new(),
			finished: AtomicBool::new(false),
			pipelined: AtomicBool::new(false),
		})
	}

	pub(crate) fn new_local() -> Arc<Self> {
		Arc::new(Self {
			peer: None,
			rid: RequestId(0),
			state: Mutex::new(AnchorState::Pending {
				handles: Vec::new(),
				pending_sends: 0,
			}),
			notify: Notify::new(),
			finished: AtomicBool::new(false),
			pipelined: AtomicBool::new(false),
		})
	}

	pub(crate) fn mark_pipelined(&self) {
		self.pipelined.store(true, Ordering::Release);
	}

	pub(crate) fn was_pipelined(&self) -> bool {
		self.pipelined.load(Ordering::Acquire)
	}

	fn send_finish_once(&self) {
		if !self.finished.swap(true, Ordering::AcqRel)
			&& let Some(peer) = &self.peer
		{
			peer.finish_promise(self.rid.clone());
		}
	}

	pub(crate) fn cap_at(self: &Arc<Self>, path: &[u32]) -> CapHandle {
		let mut st = self.state.lock().expect("anchor lock");
		match &mut *st {
			AnchorState::Pending { handles, .. } => {
				let cell = Arc::new(OnceLock::new());
				handles.push((path.to_vec(), cell.clone()));
				CapHandle(Arc::new(CapInner::Promised {
					peer: self.peer.clone(),
					anchor: self.clone(),
					path: path.to_vec(),
					resolved: cell,
				}))
			}
			AnchorState::Resolved { caps, .. } => caps
				.get(path)
				.cloned()
				.unwrap_or_else(|| CapHandle::broken("missing capability at promise path")),
			AnchorState::Failed { reason, .. } => CapHandle::broken_wire(reason.clone()),
		}
	}

	pub(crate) fn commit_resolved(&self, caps: HashMap<Vec<u32>, CapHandle>) {
		let mut st = self.state.lock().expect("anchor lock");
		if let AnchorState::Pending {
			handles,
			pending_sends,
		} = std::mem::replace(
			&mut *st,
			AnchorState::Resolved {
				caps: HashMap::new(),
				pending_sends: 0,
			},
		) {
			for (path, cell) in handles {
				let res = caps
					.get(&path)
					.cloned()
					.ok_or_else(|| wire_error_broken("missing capability at promise path"));
				let _ = cell.set(res);
			}
			*st = AnchorState::Resolved {
				caps,
				pending_sends,
			};
			if pending_sends == 0 {
				self.send_finish_once();
			}
			self.notify.notify_waiters();
		}
	}

	pub(crate) fn commit_failed(&self, reason: WireError) {
		let mut st = self.state.lock().expect("anchor lock");
		if let AnchorState::Pending {
			handles,
			pending_sends,
		} = std::mem::replace(
			&mut *st,
			AnchorState::Failed {
				reason: reason.clone(),
				pending_sends: 0,
			},
		) {
			for (_, cell) in handles {
				let _ = cell.set(Err(reason.clone()));
			}
			*st = AnchorState::Failed {
				reason,
				pending_sends,
			};
			if pending_sends == 0 {
				self.send_finish_once();
			}
			self.notify.notify_waiters();
		}
	}

	async fn wait_resolved(&self, path: &[u32]) -> Result<CapHandle, WireError> {
		loop {
			let notified = self.notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			{
				let st = self.state.lock().expect("anchor lock");
				match &*st {
					AnchorState::Resolved { caps, .. } => {
						return caps
							.get(path)
							.cloned()
							.ok_or_else(|| wire_error_broken("missing capability at promise path"));
					}
					AnchorState::Failed { reason, .. } => return Err(reason.clone()),
					AnchorState::Pending { .. } => {}
				}
			}
			notified.await;
		}
	}
}

/// Shared state for an incoming `CapRef::Promise` received as a method argument before
/// the referenced promise finishes executing on the server.
pub(crate) struct IncomingPromiseState {
	state: Mutex<IncomingState>,
	notify: Notify,
}

enum IncomingState {
	Pending,
	Resolved(CapHandle),
	Failed(WireError),
}

impl IncomingPromiseState {
	pub(crate) fn new_pending() -> Arc<Self> {
		Arc::new(Self {
			state: Mutex::new(IncomingState::Pending),
			notify: Notify::new(),
		})
	}

	pub(crate) fn resolve(&self, handle: CapHandle) {
		let mut st = self.state.lock().expect("incoming promise lock");
		if matches!(*st, IncomingState::Pending) {
			*st = IncomingState::Resolved(handle);
			self.notify.notify_waiters();
		}
	}

	pub(crate) fn fail(&self, reason: WireError) {
		let mut st = self.state.lock().expect("incoming promise lock");
		if matches!(*st, IncomingState::Pending) {
			*st = IncomingState::Failed(reason);
			self.notify.notify_waiters();
		}
	}

	fn try_get(&self) -> Option<Result<CapHandle, WireError>> {
		let st = self.state.lock().expect("incoming promise lock");
		match &*st {
			IncomingState::Pending => None,
			IncomingState::Resolved(h) => Some(Ok(h.clone())),
			IncomingState::Failed(r) => Some(Err(r.clone())),
		}
	}

	async fn wait(&self) -> Result<CapHandle, WireError> {
		loop {
			let notified = self.notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			if let Some(res) = self.try_get() {
				return res;
			}
			notified.await;
		}
	}
}

// ---------------------------------------------------------------------------
// Client-side Remote Capability State (`RemoteCapState` — supports revoke + resume)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub(crate) enum RemoteCapLifecycle {
	Active(CapId),
	Detached,
	Revoked(WireError),
}

pub(crate) struct RemoteCapState {
	pub(crate) peer: Arc<dyn DynPeer>,
	pub(crate) resumable: Option<(u32, Bytes)>,
	lifecycle: Mutex<RemoteCapLifecycle>,
	notify: Notify,
	revoke_hooks: Mutex<Vec<RevokeHook>>,
}

impl RemoteCapState {
	fn new(peer: Arc<dyn DynPeer>, id: CapId, resumable: Option<(u32, Bytes)>) -> Arc<Self> {
		let state = Arc::new(Self {
			peer: peer.clone(),
			resumable,
			lifecycle: Mutex::new(RemoteCapLifecycle::Active(id)),
			notify: Notify::new(),
			revoke_hooks: Mutex::new(Vec::new()),
		});
		peer.register_remote_cap(state.clone());
		state
	}

	pub(crate) fn lifecycle(&self) -> RemoteCapLifecycle {
		self.lifecycle.lock().expect("remote cap lock").clone()
	}

	pub(crate) fn active_id(&self) -> Option<CapId> {
		match *self.lifecycle.lock().expect("remote cap lock") {
			RemoteCapLifecycle::Active(id) => Some(id),
			_ => None,
		}
	}

	pub(crate) fn on_disconnect(&self) {
		let mut st = self.lifecycle.lock().expect("remote cap lock");
		if matches!(*st, RemoteCapLifecycle::Active(_)) {
			*st = RemoteCapLifecycle::Detached;
			self.notify.notify_waiters();
		}
	}

	pub(crate) fn on_resumed(&self, new_id: CapId) {
		let mut st = self.lifecycle.lock().expect("remote cap lock");
		if !matches!(*st, RemoteCapLifecycle::Revoked(_)) {
			*st = RemoteCapLifecycle::Active(new_id);
			self.notify.notify_waiters();
		}
	}

	pub(crate) fn on_revoked(&self, reason: WireError) {
		let hooks = {
			let mut st = self.lifecycle.lock().expect("remote cap lock");
			if matches!(*st, RemoteCapLifecycle::Revoked(_)) {
				return;
			}
			*st = RemoteCapLifecycle::Revoked(reason.clone());
			std::mem::take(&mut *self.revoke_hooks.lock().expect("revoke hooks lock"))
		};
		self.notify.notify_waiters();
		for hook in hooks {
			hook(reason.clone());
		}
	}

	pub(crate) fn add_revoke_hook(&self, hook: RevokeHook) -> Option<WireError> {
		let st = self.lifecycle.lock().expect("remote cap lock");
		if let RemoteCapLifecycle::Revoked(err) = &*st {
			return Some(err.clone());
		}
		self.revoke_hooks
			.lock()
			.expect("revoke hooks lock")
			.push(hook);
		None
	}

	pub(crate) async fn wait_resumed(&self) -> Result<(), WireError> {
		loop {
			let notified = self.notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			match self.lifecycle() {
				RemoteCapLifecycle::Active(_) => return Ok(()),
				RemoteCapLifecycle::Revoked(err) => return Err(err),
				RemoteCapLifecycle::Detached => {
					if self.resumable.is_none() {
						return Err(WireError::Failure(RpcFailure::Internal(
							"peer disconnected".to_owned(),
						)));
					}
				}
			}
			notified.await;
		}
	}
}

struct RemoteCapDrop {
	state: Arc<RemoteCapState>,
}

impl Drop for RemoteCapDrop {
	fn drop(&mut self) {
		let active = self.state.active_id();
		let resume_bytes = self.state.resumable.as_ref().map(|(_, b)| b.as_ref());
		self.state.peer.unregister_remote_cap(active, resume_bytes);
		if let Some(id) = active {
			self.state.peer.release_cap(id, 1);
		}
	}
}

// ---------------------------------------------------------------------------
// `CapHandle`
// ---------------------------------------------------------------------------

enum CapInner {
	Local {
		server: Arc<dyn DynCapServer>,
		concrete: Arc<dyn Any + Send + Sync>,
		control: Option<Arc<RawCapControl>>,
	},
	Remote {
		state: Arc<RemoteCapState>,
		_drop_guard: Arc<RemoteCapDrop>,
	},
	Promised {
		peer: Option<Arc<dyn DynPeer>>,
		anchor: Arc<PromiseAnchor>,
		path: Vec<u32>,
		resolved: Arc<OnceLock<Result<CapHandle, WireError>>>,
	},
	IncomingPromise {
		state: Arc<IncomingPromiseState>,
	},
	Broken(WireError),
}

/// Type-erased handle to a local, remote, or in-flight promised capability.
///
/// Generated `interface` `Client` structs wrap this handle.
#[derive(Clone)]
pub struct CapHandle(Arc<CapInner>);

impl fmt::Debug for CapHandle {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self.0.as_ref() {
			CapInner::Local { server, .. } => f
				.debug_struct("CapHandle::Local")
				.field("interface", &server.interface_name())
				.finish(),
			CapInner::Remote { state, .. } => f
				.debug_struct("CapHandle::Remote")
				.field("lifecycle", &state.lifecycle())
				.finish(),
			CapInner::Promised { anchor, path, .. } => f
				.debug_struct("CapHandle::Promised")
				.field("rid", &anchor.rid)
				.field("path", path)
				.finish(),
			CapInner::IncomingPromise { .. } => f.write_str("CapHandle::IncomingPromise"),
			CapInner::Broken(reason) => f.debug_tuple("CapHandle::Broken").field(reason).finish(),
		}
	}
}

impl CapHandle {
	#[doc(hidden)]
	pub fn __local(server: Arc<dyn DynCapServer>, concrete: Arc<dyn Any + Send + Sync>) -> Self {
		Self(Arc::new(CapInner::Local {
			server,
			concrete,
			control: None,
		}))
	}

	#[doc(hidden)]
	pub fn __local_controlled(
		server: Arc<dyn DynCapServer>,
		concrete: Arc<dyn Any + Send + Sync>,
	) -> (Self, Arc<RawCapControl>) {
		let control = RawCapControl::new();
		let handle = Self(Arc::new(CapInner::Local {
			server,
			concrete,
			control: Some(control.clone()),
		}));
		(handle, control)
	}

	pub(crate) fn remote(peer: Arc<dyn DynPeer>, id: CapId) -> Self {
		let state = RemoteCapState::new(peer, id, None);
		let drop_guard = Arc::new(RemoteCapDrop {
			state: state.clone(),
		});
		Self(Arc::new(CapInner::Remote {
			state,
			_drop_guard: drop_guard,
		}))
	}

	pub(crate) fn remote_resumable(
		peer: Arc<dyn DynPeer>,
		id: CapId,
		interface_id: u32,
		resume_id: Bytes,
	) -> Self {
		let state = RemoteCapState::new(peer, id, Some((interface_id, resume_id)));
		let drop_guard = Arc::new(RemoteCapDrop {
			state: state.clone(),
		});
		Self(Arc::new(CapInner::Remote {
			state,
			_drop_guard: drop_guard,
		}))
	}

	pub(crate) fn incoming_promise(state: Arc<IncomingPromiseState>) -> Self {
		Self(Arc::new(CapInner::IncomingPromise { state }))
	}

	pub(crate) fn broken(reason: impl Into<String>) -> Self {
		Self(Arc::new(CapInner::Broken(wire_error_broken(reason))))
	}

	pub(crate) fn broken_wire(reason: WireError) -> Self {
		Self(Arc::new(CapInner::Broken(reason)))
	}

	/// Stable opaque resume token for a resumable capability, if available.
	pub fn resume_id(&self) -> Option<Bytes> {
		match self.0.as_ref() {
			CapInner::Remote { state, .. } => {
				state.resumable.as_ref().map(|(_, id)| id.clone())
			}
			CapInner::Local { server, .. } => server.resume_id().map(Bytes::from),
			CapInner::Promised { resolved, .. } => match resolved.get() {
				Some(Ok(h)) => h.resume_id(),
				_ => None,
			},
			CapInner::IncomingPromise { state } => match state.try_get() {
				Some(Ok(h)) => h.resume_id(),
				_ => None,
			},
			CapInner::Broken(_) => None,
		}
	}

	/// Downcast a locally-hosted capability back to its concrete server type `S`.
	pub fn as_local<S: Any + Send + Sync + 'static>(&self) -> Option<Arc<S>> {
		match self.0.as_ref() {
			CapInner::Local { concrete, .. } => concrete.clone().downcast::<S>().ok(),
			CapInner::Promised { resolved, .. } => match resolved.get() {
				Some(Ok(h)) => h.as_local::<S>(),
				_ => None,
			},
			CapInner::IncomingPromise { state } => match state.try_get() {
				Some(Ok(h)) => h.as_local::<S>(),
				_ => None,
			},
			CapInner::Remote { .. } | CapInner::Broken(_) => None,
		}
	}

	pub(crate) fn as_local_server(&self) -> Option<Arc<dyn DynCapServer>> {
		match self.0.as_ref() {
			CapInner::Local { server, .. } => Some(server.clone()),
			CapInner::Promised { resolved, .. } => match resolved.get() {
				Some(Ok(h)) => h.as_local_server(),
				_ => None,
			},
			CapInner::IncomingPromise { state } => match state.try_get() {
				Some(Ok(h)) => h.as_local_server(),
				_ => None,
			},
			CapInner::Remote { .. } | CapInner::Broken(_) => None,
		}
	}

	pub(crate) fn as_local_parts(
		&self,
	) -> Option<(
		Arc<dyn DynCapServer>,
		Arc<dyn Any + Send + Sync>,
		Option<Arc<RawCapControl>>,
	)> {
		match self.0.as_ref() {
			CapInner::Local {
				server,
				concrete,
				control,
			} => Some((server.clone(), concrete.clone(), control.clone())),
			CapInner::Promised { resolved, .. } => match resolved.get() {
				Some(Ok(h)) => h.as_local_parts(),
				_ => None,
			},
			CapInner::IncomingPromise { state } => match state.try_get() {
				Some(Ok(h)) => h.as_local_parts(),
				_ => None,
			},
			CapInner::Remote { .. } | CapInner::Broken(_) => None,
		}
	}

	pub(crate) fn add_upstream_revoke_hook(&self, hook: RevokeHook) -> Option<WireError> {
		match self.0.as_ref() {
			CapInner::Remote { state, .. } => state.add_revoke_hook(hook),
			CapInner::Local {
				control: Some(ctrl),
				..
			} => ctrl.add_hook(hook),
			CapInner::Broken(err) => Some(err.clone()),
			_ => None,
		}
	}

	#[doc(hidden)]
	pub fn __reconnect_waiter(&self) -> ReconnectWaiter {
		ReconnectWaiter::cap(self.clone())
	}

	pub(crate) async fn wait_resumed(&self) -> Result<(), WireError> {
		match self.0.as_ref() {
			CapInner::Remote { state, .. } => state.wait_resumed().await,
			CapInner::Promised { anchor, path, .. } => {
				let h = anchor.wait_resolved(path).await?;
				Box::pin(h.wait_resumed()).await
			}
			CapInner::IncomingPromise { state } => {
				let h = state.wait().await?;
				Box::pin(h.wait_resumed()).await
			}
			CapInner::Local {
				control: Some(ctrl),
				..
			} => match ctrl.revoked_reason() {
				Some(err) => Err(err),
				None => Ok(()),
			},
			CapInner::Local { .. } => Ok(()),
			CapInner::Broken(err) => Err(err.clone()),
		}
	}

	#[doc(hidden)]
	pub fn __request<T, E>(
		&self,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		decode: fn(&mut DecodeInput) -> pds::LinkResult<T>,
		decode_err: fn(u32, String, String, Bytes) -> E,
	) -> Promised<T, E, ()>
	where
		T: Send + 'static,
		E: From<RpcError> + Send + 'static,
	{
		start_request(
			self,
			method,
			false,
			serialize,
			Box::new(decode),
			Box::new(decode_err),
			None::<fn(PromiseCtx) -> ()>,
			None,
		)
	}

	#[doc(hidden)]
	pub fn __request_bulk<T, E>(
		&self,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		decode: fn(&mut DecodeInput) -> pds::LinkResult<T>,
		decode_err: fn(u32, String, String, Bytes) -> E,
	) -> Promised<T, E, ()>
	where
		T: Send + 'static,
		E: From<RpcError> + Send + 'static,
	{
		start_request(
			self,
			method,
			true,
			serialize,
			Box::new(decode),
			Box::new(decode_err),
			None::<fn(PromiseCtx) -> ()>,
			None,
		)
	}

	pub(crate) fn __request_bulk_dyn<T, E>(
		&self,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		decode: impl FnOnce(&mut DecodeInput) -> pds::LinkResult<T> + Send + 'static,
		decode_err: impl FnOnce(u32, String, String, Bytes) -> E + Send + 'static,
	) -> Promised<T, E, ()>
	where
		T: Send + 'static,
		E: From<RpcError> + Send + 'static,
	{
		start_request(
			self,
			method,
			true,
			serialize,
			Box::new(decode),
			Box::new(decode_err),
			None::<fn(PromiseCtx) -> ()>,
			None,
		)
	}

	#[doc(hidden)]
	pub fn __request_pipelined<T, E, P>(
		&self,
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
		start_request(
			self,
			method,
			false,
			serialize,
			Box::new(decode),
			Box::new(decode_err),
			Some(build_pipeline),
			Some(resolve),
		)
	}

	#[doc(hidden)]
	pub fn __request_pipelined_bulk<T, E, P>(
		&self,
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
		start_request(
			self,
			method,
			true,
			serialize,
			Box::new(decode),
			Box::new(decode_err),
			Some(build_pipeline),
			Some(resolve),
		)
	}

	/// 0-RTT pipelined stream capability request on an interface capability:
	/// sends Request(method, track_promise: Yes) and immediately pipelines
	/// Stream::pull(max) onto Promise(rid, []) in the same flight.
	#[doc(hidden)]
	pub fn __request_stream_cap<T, E>(
		&self,
		method: u32,
		window: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
		decode: impl Fn(&mut DecodeInput) -> pds::LinkResult<T> + Send + Sync + 'static,
		decode_err: fn(u32, String, String, Bytes) -> E,
	) -> Stream<T, E>
	where
		T: Send + 'static,
		E: From<RpcError> + Send + 'static,
	{
		let promised = self.__request_pipelined(
			method,
			serialize,
			crate::cap::wire::deserialize,
			decode_err,
			|ctx| ctx.cap_at(&[]),
			|cap, r| r.resolve_path(&[], cap.clone()),
		);
		let stream_cap = (*promised).clone();
		Stream::from_active_cap(stream_cap, window, Arc::new(decode), Arc::new(decode_err))
	}

	#[doc(hidden)]
	pub fn __notify(
		&self,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
	) -> Result<(), RpcError> {
		self.notify_inner(method, false, serialize)
	}

	#[doc(hidden)]
	pub fn __notify_bulk(
		&self,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
	) -> Result<(), RpcError> {
		self.notify_inner(method, true, serialize)
	}

	fn notify_inner(
		&self,
		method: u32,
		bulk: bool,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
	) -> Result<(), RpcError> {
		match self.0.as_ref() {
			CapInner::Remote { state, .. } => match state.lifecycle() {
				RemoteCapLifecycle::Active(id) => {
					let encoded = encode_for_peer(Some(&state.peer), serialize)?;
					state
						.peer
						.send_notify(CallTarget::Cap(id), method, bulk, encoded)
				}
				RemoteCapLifecycle::Detached => Err(RpcError::Disconnected),
				RemoteCapLifecycle::Revoked(err) => Err(wire_error_to_rpc_error(&err)),
			},
			CapInner::Promised {
				peer,
				anchor,
				path,
				resolved,
			} => {
				if let Some(res) = resolved.get() {
					return match res {
						Ok(h) => h.notify_inner(method, bulk, serialize),
						Err(err) => Err(wire_error_to_rpc_error(err)),
					};
				}
				if let Some(peer) = peer {
					let encoded = encode_for_peer(Some(peer), serialize)?;
					let resolved_now = {
						let st = anchor.state.lock().expect("anchor lock");
						match &*st {
							AnchorState::Pending { .. } => {
								anchor.mark_pipelined();
								return peer.send_notify(
									CallTarget::Promise {
										rid: anchor.rid.clone(),
										path: path.clone(),
									},
									method,
									bulk,
									encoded,
								);
							}
							AnchorState::Resolved { caps, .. } => {
								Ok(caps.get(path).cloned().unwrap_or_else(|| {
									CapHandle::broken("missing capability at promise path")
								}))
							}
							AnchorState::Failed { reason, .. } => Err(reason.clone()),
						}
					};
					return match resolved_now {
						Ok(h) => h.proxy_notify_encoded(method, bulk, encoded),
						Err(err) => Err(wire_error_to_rpc_error(&err)),
					};
				}
				let encoded = encode_for_peer(None, serialize)?;
				let anchor = anchor.clone();
				let path = path.clone();
				tokio::spawn(async move {
					if let Ok(h) = anchor.wait_resolved(&path).await {
						let _ = h.proxy_notify_encoded(method, bulk, encoded);
					}
				});
				Ok(())
			}
			CapInner::Local {
				server, control, ..
			} => {
				if let Some(ctrl) = control
					&& let Some(err) = ctrl.revoked_reason()
				{
					return Err(wire_error_to_rpc_error(&err));
				}
				let encoded = encode_for_peer(None, serialize)?;
				let call = DynCall::local(
					Bytes::from(encoded.body),
					encoded.local_caps,
					TrackPromise::No,
					bulk,
				);
				tokio::spawn(server.dispatch_notification(method, call));
				Ok(())
			}
			CapInner::IncomingPromise { state } => {
				if let Some(res) = state.try_get() {
					return match res {
						Ok(h) => h.notify_inner(method, bulk, serialize),
						Err(err) => Err(wire_error_to_rpc_error(&err)),
					};
				}
				let encoded = encode_for_peer(None, serialize)?;
				let state = state.clone();
				tokio::spawn(async move {
					if let Ok(h) = state.wait().await {
						let _ = h.proxy_notify_encoded(method, bulk, encoded);
					}
				});
				Ok(())
			}
			CapInner::Broken(err) => Err(wire_error_to_rpc_error(err)),
		}
	}

	async fn proxy_request_encoded(
		&self,
		method: u32,
		bulk: bool,
		encoded: Encoded,
		track_promise: TrackPromise,
	) -> Result<Encoded, HandlerError> {
		match self.0.as_ref() {
			CapInner::Local {
				server, control, ..
			} => {
				if let Some(ctrl) = control
					&& let Some(err) = ctrl.revoked_reason()
				{
					return Err(wire_error_to_handler_error(err));
				}
				let call = DynCall::local(
					Bytes::from(encoded.body),
					encoded.local_caps,
					track_promise,
					bulk,
				);
				server.dispatch_request(method, call).await
			}
			CapInner::Remote { state, .. } => match state.lifecycle() {
				RemoteCapLifecycle::Active(id) => {
					let (rid, rx, _pumps) = state
						.peer
						.send_request(CallTarget::Cap(id), method, bulk, TrackPromise::No, encoded)
						.map_err(HandlerError::Rpc)?;
					let mut cancel = SimpleCancel {
						peer: state.peer.clone(),
						rid,
						armed: true,
					};
					let outcome = rx.await;
					cancel.armed = false;
					match outcome {
						Ok(UnaryOutcome::Ok(body)) => Ok(Encoded::raw(body.to_vec())),
						Ok(UnaryOutcome::Thrown {
							id,
							name,
							message,
							body,
						}) => Err(HandlerError::Thrown {
							id,
							name: Cow::Owned(name),
							message,
							body: body.to_vec(),
						}),
						Ok(UnaryOutcome::Failed(e)) => Err(HandlerError::Rpc(e)),
						Err(_) => Err(HandlerError::Rpc(RpcError::Disconnected)),
					}
				}
				RemoteCapLifecycle::Detached => Err(HandlerError::Rpc(RpcError::Disconnected)),
				RemoteCapLifecycle::Revoked(err) => Err(wire_error_to_handler_error(err)),
			},
			CapInner::Promised {
				peer,
				anchor,
				path,
				resolved,
			} => {
				if let Some(res) = resolved.get() {
					return match res {
						Ok(h) => {
							Box::pin(h.proxy_request_encoded(method, bulk, encoded, track_promise))
								.await
						}
						Err(err) => Err(wire_error_to_handler_error(err.clone())),
					};
				}
				if let Some(peer) = peer {
					let mut encoded = Some(encoded);
					let sent = {
						let st = anchor.state.lock().expect("anchor lock");
						match &*st {
							AnchorState::Pending { .. } => Some(peer.send_request(
								CallTarget::Promise {
									rid: anchor.rid.clone(),
									path: path.clone(),
								},
								method,
								bulk,
								TrackPromise::No,
								encoded.take().expect("once"),
							)),
							_ => None,
						}
					};
					if let Some(sent) = sent {
						let (rid, rx, _pumps) = sent.map_err(HandlerError::Rpc)?;
						let mut cancel = SimpleCancel {
							peer: peer.clone(),
							rid,
							armed: true,
						};
						let outcome = rx.await;
						cancel.armed = false;
						return match outcome {
							Ok(UnaryOutcome::Ok(body)) => Ok(Encoded::raw(body.to_vec())),
							Ok(UnaryOutcome::Thrown {
								id,
								name,
								message,
								body,
							}) => Err(HandlerError::Thrown {
								id,
								name: Cow::Owned(name),
								message,
								body: body.to_vec(),
							}),
							Ok(UnaryOutcome::Failed(e)) => Err(HandlerError::Rpc(e)),
							Err(_) => Err(HandlerError::Rpc(RpcError::Disconnected)),
						};
					}
					let h = anchor
						.wait_resolved(path)
						.await
						.map_err(wire_error_to_handler_error)?;
					return Box::pin(h.proxy_request_encoded(
						method,
						bulk,
						encoded.take().expect("still present"),
						track_promise,
					))
					.await;
				}
				let h = anchor
					.wait_resolved(path)
					.await
					.map_err(wire_error_to_handler_error)?;
				Box::pin(h.proxy_request_encoded(method, bulk, encoded, track_promise)).await
			}
			CapInner::IncomingPromise { state } => {
				let h = state.wait().await.map_err(wire_error_to_handler_error)?;
				Box::pin(h.proxy_request_encoded(method, bulk, encoded, track_promise)).await
			}
			CapInner::Broken(err) => Err(wire_error_to_handler_error(err.clone())),
		}
	}

	fn proxy_notify_encoded(
		&self,
		method: u32,
		bulk: bool,
		encoded: Encoded,
	) -> Result<(), RpcError> {
		match self.0.as_ref() {
			CapInner::Local {
				server, control, ..
			} => {
				if let Some(ctrl) = control
					&& let Some(err) = ctrl.revoked_reason()
				{
					return Err(wire_error_to_rpc_error(&err));
				}
				let call = DynCall::local(
					Bytes::from(encoded.body),
					encoded.local_caps,
					TrackPromise::No,
					bulk,
				);
				tokio::spawn(server.dispatch_notification(method, call));
				Ok(())
			}
			CapInner::Remote { state, .. } => match state.lifecycle() {
				RemoteCapLifecycle::Active(id) => {
					state
						.peer
						.send_notify(CallTarget::Cap(id), method, bulk, encoded)
				}
				RemoteCapLifecycle::Detached => Err(RpcError::Disconnected),
				RemoteCapLifecycle::Revoked(err) => Err(wire_error_to_rpc_error(&err)),
			},
			CapInner::Promised {
				peer,
				anchor,
				path,
				resolved,
			} => {
				if let Some(res) = resolved.get() {
					return match res {
						Ok(h) => h.proxy_notify_encoded(method, bulk, encoded),
						Err(err) => Err(wire_error_to_rpc_error(err)),
					};
				}
				if let Some(peer) = peer {
					let mut encoded = Some(encoded);
					let resolved_now = {
						let st = anchor.state.lock().expect("anchor lock");
						match &*st {
							AnchorState::Pending { .. } => {
								anchor.mark_pipelined();
								return peer.send_notify(
									CallTarget::Promise {
										rid: anchor.rid.clone(),
										path: path.clone(),
									},
									method,
									bulk,
									encoded.take().expect("once"),
								);
							}
							AnchorState::Resolved { caps, .. } => {
								Ok(caps.get(path).cloned().unwrap_or_else(|| {
									CapHandle::broken("missing capability at promise path")
								}))
							}
							AnchorState::Failed { reason, .. } => Err(reason.clone()),
						}
					};
					return match resolved_now {
						Ok(h) => h.proxy_notify_encoded(method, bulk, encoded.take().expect("still")),
						Err(err) => Err(wire_error_to_rpc_error(&err)),
					};
				}
				let anchor = anchor.clone();
				let path = path.clone();
				tokio::spawn(async move {
					if let Ok(h) = anchor.wait_resolved(&path).await {
						let _ = h.proxy_notify_encoded(method, bulk, encoded);
					}
				});
				Ok(())
			}
			CapInner::IncomingPromise { state } => {
				if let Some(res) = state.try_get() {
					return match res {
						Ok(h) => h.proxy_notify_encoded(method, bulk, encoded),
						Err(err) => Err(wire_error_to_rpc_error(&err)),
					};
				}
				let state = state.clone();
				tokio::spawn(async move {
					if let Ok(h) = state.wait().await {
						let _ = h.proxy_notify_encoded(method, bulk, encoded);
					}
				});
				Ok(())
			}
			CapInner::Broken(err) => Err(wire_error_to_rpc_error(err)),
		}
	}
}

struct SimpleCancel {
	peer: Arc<dyn DynPeer>,
	rid: RequestId,
	armed: bool,
}

impl Drop for SimpleCancel {
	fn drop(&mut self) {
		if self.armed {
			self.peer.cancel_request(self.rid.clone());
		}
	}
}

/// Transparent proxy DynCapServer created when forwarding a remote/promised capability
/// to a third peer.
pub(crate) struct ProxyCapServer(pub(crate) CapHandle);

impl DynCapServer for ProxyCapServer {
	fn interface_id(&self) -> u32 {
		0
	}

	fn interface_name(&self) -> &'static str {
		"<proxy>"
	}

	fn method_flags(&self, _method: u32) -> Option<CapMethodFlags> {
		Some(CapMethodFlags::Proxy)
	}

	fn dispatch_request(
		&self,
		method: u32,
		call: DynCall,
	) -> BoxFuture<'static, Result<Encoded, HandlerError>> {
		let handle = self.0.clone();
		let encoded = Encoded::raw(call.raw_body().to_vec());
		let track = call.track_promise();
		let bulk = call.is_bulk();
		Box::pin(async move {
			handle
				.proxy_request_encoded(method, bulk, encoded, track)
				.await
		})
	}

	fn dispatch_notification(&self, method: u32, call: DynCall) -> BoxFuture<'static, ()> {
		let handle = self.0.clone();
		let encoded = Encoded::raw(call.raw_body().to_vec());
		let bulk = call.is_bulk();
		Box::pin(async move {
			let _ = handle.proxy_notify_encoded(method, bulk, encoded);
		})
	}
}

pub(crate) fn encode_for_peer(
	peer: Option<&Arc<dyn DynPeer>>,
	serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
) -> Result<Encoded, RpcError> {
	encode_for_peer_scoped(peer, None, serialize)
}

pub(crate) fn encode_for_peer_scoped(
	peer: Option<&Arc<dyn DynPeer>>,
	owner_cap: Option<CapId>,
	serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
) -> Result<Encoded, RpcError> {
	let context = match peer {
		Some(peer) => EncodeContext::peer_scoped(peer.clone(), owner_cap),
		None => EncodeContext::local(),
	};
	let (body, collected) = context.encode(serialize);
	Ok(Encoded {
		body: body.map_err(RpcError::Encode)?,
		parked: collected.parked,
		pumps: collected.pumps,
		promise_caps: Vec::new(),
		local_caps: collected.local_caps,
		send_tokens: collected.send_tokens,
	})
}

type BoxDecode<T> = Box<dyn FnOnce(&mut DecodeInput) -> pds::LinkResult<T> + Send>;
type BoxDecodeErr<E> = Box<dyn FnOnce(u32, String, String, Bytes) -> E + Send>;

#[allow(clippy::too_many_arguments)]
fn dispatch_encoded_on_handle<T, E, P>(
	handle: CapHandle,
	method: u32,
	bulk: bool,
	encoded: Encoded,
	decode: BoxDecode<T>,
	decode_err: BoxDecodeErr<E>,
	build_pipeline: Option<impl FnOnce(PromiseCtx) -> P>,
	resolve: Option<fn(&T, &mut PromiseResolver)>,
) -> Promised<T, E, P>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	let track_promise = if resolve.is_some() {
		TrackPromise::Yes
	} else {
		TrackPromise::No
	};
	match handle.0.as_ref() {
		CapInner::Remote { state, .. } => match state.lifecycle() {
			RemoteCapLifecycle::Active(id) => {
				let sent = state.peer.send_request(
					CallTarget::Cap(id),
					method,
					bulk,
					track_promise,
					encoded,
				);
				finish_remote_send(
					state.peer.clone(),
					sent,
					decode,
					decode_err,
					None,
					build_pipeline,
					resolve,
				)
			}
			RemoteCapLifecycle::Detached => fail_promised_wire(
				WireError::Failure(RpcFailure::Internal("peer disconnected".to_owned())),
				RpcError::Disconnected.into(),
				build_pipeline,
			),
			RemoteCapLifecycle::Revoked(err) => {
				let typed = wire_error_into_typed(err.clone(), decode_err);
				fail_promised_wire(err, typed, build_pipeline)
			}
		},
		_ => {
			let fut = Box::pin(async move {
				handle
					.proxy_request_encoded(method, bulk, encoded, track_promise)
					.await
			});
			make_local_promised(fut, decode, decode_err, build_pipeline, resolve)
		}
	}
}

fn fail_promised_wire<T, E, P>(
	wire_err: WireError,
	typed: E,
	build_pipeline: Option<impl FnOnce(PromiseCtx) -> P>,
) -> Promised<T, E, P>
where
	T: Send + 'static,
	E: Send + 'static,
{
	let pipeline = match build_pipeline {
		Some(build) => {
			let anchor = PromiseAnchor::new_local();
			anchor.commit_failed(wire_err);
			build(PromiseCtx::new(anchor))
		}
		None => unsafe { std::mem::zeroed() },
	};
	Promised {
		state: PromisedState::Ready(Some(Err(typed))),
		pipeline: ManuallyDrop::new(pipeline),
	}
}

fn decode_local_outcome<T, E>(
	outcome: Result<Encoded, HandlerError>,
	decode: BoxDecode<T>,
	decode_err: BoxDecodeErr<E>,
	anchor: Option<&PromiseAnchor>,
	resolve: Option<fn(&T, &mut PromiseResolver)>,
) -> Result<T, E>
where
	E: From<RpcError>,
{
	match outcome {
		Ok(encoded) => match DecodeContext::local(&encoded.local_caps)
			.decode(&Bytes::copy_from_slice(&encoded.body), decode)
		{
			Ok(val) => {
				if let Some(anchor) = anchor {
					let mut resolver = PromiseResolver::new();
					if let Some(res_fn) = resolve {
						res_fn(&val, &mut resolver);
					}
					anchor.commit_resolved(resolver.caps);
				}
				Ok(val)
			}
			Err(e) => {
				if let Some(anchor) = anchor {
					anchor.commit_failed(wire_error_broken(format!("decode error: {e}")));
				}
				Err(RpcError::Decode(e).into())
			}
		},
		Err(HandlerError::Thrown {
			id,
			name,
			message,
			body,
		}) => {
			if let Some(anchor) = anchor {
				anchor.commit_failed(WireError::Thrown(Box::new(WireThrownError {
					id,
					name: name.as_ref().to_owned(),
					message: message.clone(),
					body: body.clone(),
				})));
			}
			Err(decode_err(
				id,
				name.into_owned(),
				message,
				Bytes::from(body),
			))
		}
		Err(HandlerError::BadRequest(msg)) => {
			if let Some(anchor) = anchor {
				anchor.commit_failed(WireError::Failure(RpcFailure::BadRequest(msg.clone())));
			}
			Err(RpcError::BadRequest(msg).into())
		}
		Err(HandlerError::Rpc(e)) => {
			if let Some(anchor) = anchor {
				anchor.commit_failed(rpc_error_to_wire_error(&e));
			}
			Err(e.into())
		}
	}
}

fn make_local_promised<T, E, P>(
	fut: BoxFuture<'static, Result<Encoded, HandlerError>>,
	decode: BoxDecode<T>,
	decode_err: BoxDecodeErr<E>,
	build_pipeline: Option<impl FnOnce(PromiseCtx) -> P>,
	resolve: Option<fn(&T, &mut PromiseResolver)>,
) -> Promised<T, E, P>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	match build_pipeline {
		Some(build) => {
			let anchor = PromiseAnchor::new_local();
			let pipeline = build(PromiseCtx::new(anchor.clone()));
			if let Ok(rt) = tokio::runtime::Handle::try_current() {
				let (tx, rx) = oneshot::channel();
				let task_anchor = anchor.clone();
				let handle = rt.spawn(async move {
					let outcome = fut.await;
					let res = decode_local_outcome(
						outcome,
						decode,
						decode_err,
						Some(&task_anchor),
						resolve,
					);
					let _ = tx.send(res);
				});
				Promised {
					state: PromisedState::LocalEager {
						rx,
						anchor,
						abort: handle.abort_handle(),
					},
					pipeline: ManuallyDrop::new(pipeline),
				}
			} else {
				Promised {
					state: PromisedState::Local {
						fut,
						decode: Some(decode),
						decode_err: Some(decode_err),
						anchor: Some(anchor),
						resolve,
					},
					pipeline: ManuallyDrop::new(pipeline),
				}
			}
		}
		None => Promised {
			state: PromisedState::Local {
				fut,
				decode: Some(decode),
				decode_err: Some(decode_err),
				anchor: None,
				resolve,
			},
			pipeline: ManuallyDrop::new(unsafe { std::mem::zeroed() }),
		},
	}
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn send_remote_promised<T, E, P>(
	peer: Arc<dyn DynPeer>,
	target: CallTarget,
	method: u32,
	bulk: bool,
	serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
	decode: BoxDecode<T>,
	decode_err: BoxDecodeErr<E>,
	upstream_anchor: Option<Arc<PromiseAnchor>>,
	build_pipeline: Option<impl FnOnce(PromiseCtx) -> P>,
	resolve: Option<fn(&T, &mut PromiseResolver)>,
) -> Promised<T, E, P>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	let track_promise = if resolve.is_some() {
		TrackPromise::Yes
	} else {
		TrackPromise::No
	};
	let encoded = match encode_for_peer(Some(&peer), serialize) {
		Ok(e) => e,
		Err(err) => {
			let wire = rpc_error_to_wire_error(&err);
			return fail_promised_wire(wire, err.into(), build_pipeline);
		}
	};
	let sent = peer.send_request(target, method, bulk, track_promise, encoded);
	finish_remote_send(
		peer,
		sent,
		decode,
		decode_err,
		upstream_anchor,
		build_pipeline,
		resolve,
	)
}

#[allow(clippy::too_many_arguments)]
fn finish_remote_send<T, E, P>(
	peer: Arc<dyn DynPeer>,
	sent: Result<(RequestId, oneshot::Receiver<UnaryOutcome>, Vec<AbortHandle>), RpcError>,
	decode: BoxDecode<T>,
	decode_err: BoxDecodeErr<E>,
	upstream_anchor: Option<Arc<PromiseAnchor>>,
	build_pipeline: Option<impl FnOnce(PromiseCtx) -> P>,
	resolve: Option<fn(&T, &mut PromiseResolver)>,
) -> Promised<T, E, P>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	match sent {
		Ok((rid, rx, pumps)) => {
			let (anchor, pipeline) = match build_pipeline {
				Some(build) => {
					let a = PromiseAnchor::new_remote(peer.clone(), rid.clone());
					let p = build(PromiseCtx::new(a.clone()));
					(Some(a), p)
				}
				None => (None, unsafe { std::mem::zeroed() }),
			};
			Promised {
				state: PromisedState::Remote {
					rx,
					guard: DynCancelGuard {
						peer,
						rid,
						pumps,
						anchor,
						_upstream: upstream_anchor,
						defused: false,
					},
					decode: Some(decode),
					decode_err: Some(decode_err),
					resolve,
				},
				pipeline: ManuallyDrop::new(pipeline),
			}
		}
		Err(err) => {
			let wire = rpc_error_to_wire_error(&err);
			fail_promised_wire(wire, err.into(), build_pipeline)
		}
	}
}

#[allow(clippy::too_many_arguments)]
fn start_request<T, E, P>(
	cap: &CapHandle,
	method: u32,
	bulk: bool,
	serialize: impl FnOnce(&mut EncodeOutput) -> pds::LinkResult<()>,
	decode: BoxDecode<T>,
	decode_err: BoxDecodeErr<E>,
	build_pipeline: Option<impl FnOnce(PromiseCtx) -> P>,
	resolve: Option<fn(&T, &mut PromiseResolver)>,
) -> Promised<T, E, P>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	let track_promise = if resolve.is_some() {
		TrackPromise::Yes
	} else {
		TrackPromise::No
	};

	match cap.0.as_ref() {
		CapInner::Local {
			server, control, ..
		} => {
			if let Some(ctrl) = control
				&& let Some(err) = ctrl.revoked_reason()
			{
				let typed = wire_error_into_typed(err.clone(), decode_err);
				return fail_promised_wire(err, typed, build_pipeline);
			}
			let encoded = match encode_for_peer(None, serialize) {
				Ok(e) => e,
				Err(e) => {
					let wire = rpc_error_to_wire_error(&e);
					return fail_promised_wire(wire, e.into(), build_pipeline);
				}
			};
			let call = DynCall::local(
				Bytes::from(encoded.body),
				encoded.local_caps,
				track_promise,
				bulk,
			);
			let fut: BoxFuture<'static, Result<Encoded, HandlerError>> = if build_pipeline.is_some() {
				server.dispatch_request(method, call)
			} else {
				let server = server.clone();
				Box::pin(async move { server.dispatch_request(method, call).await })
			};
			make_local_promised(fut, decode, decode_err, build_pipeline, resolve)
		}
		CapInner::Remote { state, .. } => match state.lifecycle() {
			RemoteCapLifecycle::Active(id) => send_remote_promised(
				state.peer.clone(),
				CallTarget::Cap(id),
				method,
				bulk,
				serialize,
				decode,
				decode_err,
				None,
				build_pipeline,
				resolve,
			),
			RemoteCapLifecycle::Detached => fail_promised_wire(
				WireError::Failure(RpcFailure::Internal("peer disconnected".to_owned())),
				RpcError::Disconnected.into(),
				build_pipeline,
			),
			RemoteCapLifecycle::Revoked(err) => {
				let typed = wire_error_into_typed(err.clone(), decode_err);
				fail_promised_wire(err, typed, build_pipeline)
			}
		},
		CapInner::Promised {
			peer,
			anchor,
			path,
			resolved,
		} => {
			if let Some(res) = resolved.get() {
				return match res {
					Ok(h) => start_request(
						h,
						method,
						bulk,
						serialize,
						decode,
						decode_err,
						build_pipeline,
						resolve,
					),
					Err(err) => {
						let typed = wire_error_into_typed(err.clone(), decode_err);
						fail_promised_wire(err.clone(), typed, build_pipeline)
					}
				};
			}

			if let Some(peer) = peer {
				let encoded = match encode_for_peer(Some(peer), serialize) {
					Ok(e) => e,
					Err(e) => {
						let wire = rpc_error_to_wire_error(&e);
						return fail_promised_wire(wire, e.into(), build_pipeline);
					}
				};
				let resolved_now = {
					let st = anchor.state.lock().expect("anchor lock");
					match &*st {
						AnchorState::Pending { .. } => {
							anchor.mark_pipelined();
							let sent = peer.send_request(
								CallTarget::Promise {
									rid: anchor.rid.clone(),
									path: path.clone(),
								},
								method,
								bulk,
								track_promise,
								encoded,
							);
							return finish_remote_send(
								peer.clone(),
								sent,
								decode,
								decode_err,
								Some(anchor.clone()),
								build_pipeline,
								resolve,
							);
						}
						AnchorState::Resolved { caps, .. } => {
							Ok(caps.get(path).cloned().unwrap_or_else(|| {
								CapHandle::broken("missing capability at promise path")
							}))
						}
						AnchorState::Failed { reason, .. } => Err(reason.clone()),
					}
				};
				return match resolved_now {
					Ok(h) => dispatch_encoded_on_handle(
						h,
						method,
						bulk,
						encoded,
						decode,
						decode_err,
						build_pipeline,
						resolve,
					),
					Err(err) => {
						let typed = wire_error_into_typed(err.clone(), decode_err);
						fail_promised_wire(err, typed, build_pipeline)
					}
				};
			}

			let encoded = match encode_for_peer(None, serialize) {
				Ok(e) => e,
				Err(e) => {
					let wire = rpc_error_to_wire_error(&e);
					return fail_promised_wire(wire, e.into(), build_pipeline);
				}
			};
			let anchor_wait = anchor.clone();
			let path_wait = path.clone();
			anchor_wait.mark_pipelined();
			let fut: BoxFuture<'static, Result<Encoded, HandlerError>> = Box::pin(async move {
				let h = anchor_wait
					.wait_resolved(&path_wait)
					.await
					.map_err(wire_error_to_handler_error)?;
				h.proxy_request_encoded(method, bulk, encoded, track_promise)
					.await
			});
			make_local_promised(fut, decode, decode_err, build_pipeline, resolve)
		}
		CapInner::IncomingPromise { state } => {
			if let Some(res) = state.try_get() {
				return match res {
					Ok(h) => start_request(
						&h,
						method,
						bulk,
						serialize,
						decode,
						decode_err,
						build_pipeline,
						resolve,
					),
					Err(err) => {
						let typed = wire_error_into_typed(err.clone(), decode_err);
						fail_promised_wire(err, typed, build_pipeline)
					}
				};
			}
			let encoded = match encode_for_peer(None, serialize) {
				Ok(e) => e,
				Err(e) => {
					let wire = rpc_error_to_wire_error(&e);
					return fail_promised_wire(wire, e.into(), build_pipeline);
				}
			};
			let state = state.clone();
			let fut: BoxFuture<'static, Result<Encoded, HandlerError>> = Box::pin(async move {
				let h = state.wait().await.map_err(wire_error_to_handler_error)?;
				h.proxy_request_encoded(method, bulk, encoded, track_promise)
					.await
			});
			make_local_promised(fut, decode, decode_err, build_pipeline, resolve)
		}
		CapInner::Broken(err) => {
			let typed = wire_error_into_typed(err.clone(), decode_err);
			fail_promised_wire(err.clone(), typed, build_pipeline)
		}
	}
}

struct DynCancelGuard {
	peer: Arc<dyn DynPeer>,
	rid: RequestId,
	pumps: Vec<AbortHandle>,
	anchor: Option<Arc<PromiseAnchor>>,
	_upstream: Option<Arc<PromiseAnchor>>,
	defused: bool,
}

impl DynCancelGuard {
	fn defuse(&mut self) {
		self.defused = true;
		for p in &self.pumps {
			p.abort();
		}
	}
}

impl Drop for DynCancelGuard {
	fn drop(&mut self) {
		if !self.defused {
			for p in &self.pumps {
				p.abort();
			}
			self.peer.cancel_request(self.rid.clone());
			if let Some(anchor) = &self.anchor {
				anchor.commit_failed(WireError::Failure(RpcFailure::Cancelled));
			}
		}
	}
}

enum PromisedState<T, E> {
	Ready(Option<Result<T, E>>),
	Remote {
		rx: oneshot::Receiver<UnaryOutcome>,
		guard: DynCancelGuard,
		decode: Option<BoxDecode<T>>,
		decode_err: Option<BoxDecodeErr<E>>,
		resolve: Option<fn(&T, &mut PromiseResolver)>,
	},
	Local {
		fut: BoxFuture<'static, Result<Encoded, HandlerError>>,
		decode: Option<BoxDecode<T>>,
		decode_err: Option<BoxDecodeErr<E>>,
		anchor: Option<Arc<PromiseAnchor>>,
		resolve: Option<fn(&T, &mut PromiseResolver)>,
	},
	LocalEager {
		rx: oneshot::Receiver<Result<T, E>>,
		anchor: Arc<PromiseAnchor>,
		abort: AbortHandle,
	},
	Done,
}

/// Eager RPC call future supporting direct Cap'n Proto-style promise pipelining via Deref.
pub struct Promised<T: Send + 'static, E: Send + 'static, P = ()> {
	state: PromisedState<T, E>,
	pipeline: ManuallyDrop<P>,
}

impl<T: Send + 'static, E: Send + 'static, P> fmt::Debug for Promised<T, E, P> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("Promised").finish_non_exhaustive()
	}
}

impl<T: Send + 'static, E: Send + 'static, P> Unpin for Promised<T, E, P> {}

impl<T: Send + 'static, E: Send + 'static, P> Deref for Promised<T, E, P> {
	type Target = P;
	fn deref(&self) -> &P {
		&self.pipeline
	}
}

impl<T: Send + 'static, E: Send + 'static, P> Promised<T, E, P> {
	pub fn cancel(mut self) {
		match &mut self.state {
			PromisedState::Remote { guard, .. } => {
				if !guard.defused {
					guard.defused = true;
					for p in &guard.pumps {
						p.abort();
					}
					guard.peer.cancel_request(guard.rid.clone());
					if let Some(anchor) = &guard.anchor {
						anchor.commit_failed(WireError::Failure(RpcFailure::Cancelled));
					}
				}
			}
			PromisedState::Local { anchor, .. } => {
				if let Some(anchor) = anchor.take() {
					anchor.commit_failed(WireError::Failure(RpcFailure::Cancelled));
				}
			}
			PromisedState::LocalEager { anchor, abort, .. } => {
				abort.abort();
				anchor.commit_failed(WireError::Failure(RpcFailure::Cancelled));
			}
			_ => {}
		}
		self.state = PromisedState::Done;
	}
}

impl<T: Send + 'static, E: Send + 'static, P> Drop for Promised<T, E, P> {
	fn drop(&mut self) {
		unsafe {
			ManuallyDrop::drop(&mut self.pipeline);
		}
		let state = std::mem::replace(&mut self.state, PromisedState::Done);
		match state {
			PromisedState::Remote {
				mut rx,
				mut guard,
				mut decode,
				resolve,
				..
			} if !guard.defused => {
				if let Some(anchor) = guard.anchor.take() {
					if (Arc::strong_count(&anchor) > 1 || anchor.was_pipelined())
						&& let Ok(rt) = tokio::runtime::Handle::try_current()
					{
						guard.defused = true;
						let peer = guard.peer.clone();
						let pumps = std::mem::take(&mut guard.pumps);
						let upstream = guard._upstream.take();
						let decode = decode.take().expect("decode present");
						rt.spawn(async move {
							let _upstream = upstream;
							let outcome = rx.await;
							for p in &pumps {
								p.abort();
							}
							match outcome {
								Ok(UnaryOutcome::Ok(body)) => {
									let decoded = DecodeContext::peer(peer).decode(&body, decode);
									match decoded {
										Ok(val) => {
											let mut resolver = PromiseResolver::new();
											if let Some(res_fn) = resolve {
												res_fn(&val, &mut resolver);
											}
											anchor.commit_resolved(resolver.caps);
											drop(val);
										}
										Err(e) => {
											anchor.commit_failed(wire_error_broken(format!(
												"decode error: {e}"
											)));
										}
									}
								}
								Ok(UnaryOutcome::Thrown {
									id,
									name,
									message,
									body,
								}) => {
									anchor.commit_failed(WireError::Thrown(Box::new(WireThrownError {
										id,
										name,
										message,
										body: body.to_vec(),
									})));
								}
								Ok(UnaryOutcome::Failed(e)) => {
									anchor.commit_failed(rpc_error_to_wire_error(&e));
								}
								Err(_) => {
									anchor.commit_failed(wire_error_broken("peer disconnected"));
								}
							}
						});
						return;
					}
					if let Ok(UnaryOutcome::Ok(body)) = rx.try_recv() {
						guard.defuse();
						if let Some(decode) = decode.take() {
							let _ = DecodeContext::peer(guard.peer.clone()).decode(&body, decode);
						}
						anchor.commit_failed(WireError::Failure(RpcFailure::Cancelled));
						return;
					}
					guard.anchor = Some(anchor);
				}
				drop(guard);
			}
			PromisedState::Local {
				fut,
				mut decode,
				anchor: Some(anchor),
				resolve,
				..
			} if Arc::strong_count(&anchor) > 1 || anchor.was_pipelined() => {
				if let Ok(rt) = tokio::runtime::Handle::try_current() {
					let decode = decode.take().expect("decode present");
					rt.spawn(async move {
						match fut.await {
							Ok(encoded) => {
								let decoded = DecodeContext::local(&encoded.local_caps)
									.decode(&Bytes::copy_from_slice(&encoded.body), decode);
								match decoded {
									Ok(val) => {
										let mut resolver = PromiseResolver::new();
										if let Some(res_fn) = resolve {
											res_fn(&val, &mut resolver);
										}
										anchor.commit_resolved(resolver.caps);
									}
									Err(e) => {
										anchor.commit_failed(wire_error_broken(format!(
											"decode error: {e}"
										)));
									}
								}
							}
							Err(e) => {
								anchor.commit_failed(e.into_wire_error());
							}
						}
					});
				} else {
					anchor.commit_failed(WireError::Failure(RpcFailure::Cancelled));
				}
			}
			PromisedState::Local {
				anchor: Some(anchor),
				..
			} => {
				anchor.commit_failed(WireError::Failure(RpcFailure::Cancelled));
			}
			PromisedState::LocalEager { anchor, abort, .. }
				if Arc::strong_count(&anchor) <= 2 && !anchor.was_pipelined() =>
			{
				abort.abort();
				anchor.commit_failed(WireError::Failure(RpcFailure::Cancelled));
			}
			_ => {}
		}
	}
}

impl<T, E, P> Future for Promised<T, E, P>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	type Output = Result<T, E>;

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		let this = self.get_mut();
		match &mut this.state {
			PromisedState::Ready(slot) => {
				let res = slot.take().expect("Promised polled after completion");
				this.state = PromisedState::Done;
				Poll::Ready(res)
			}
			PromisedState::Remote {
				rx,
				guard,
				decode,
				decode_err,
				resolve,
			} => match Pin::new(rx).poll(cx) {
				Poll::Pending => Poll::Pending,
				Poll::Ready(outcome) => {
					guard.defuse();
					let anchor = guard.anchor.take();
					let peer = guard.peer.clone();
					let decode = decode.take().expect("decode present");
					let decode_err = decode_err.take().expect("decode_err present");
					let resolve = *resolve;
					this.state = PromisedState::Done;
					let result = match outcome {
						Ok(UnaryOutcome::Ok(body)) => {
							match DecodeContext::peer(peer).decode(&body, decode) {
								Ok(val) => {
									if let Some(anchor) = anchor {
										let mut resolver = PromiseResolver::new();
										if let Some(res_fn) = resolve {
											res_fn(&val, &mut resolver);
										}
										anchor.commit_resolved(resolver.caps);
									}
									Ok(val)
								}
								Err(e) => {
									if let Some(anchor) = anchor {
										anchor.commit_failed(wire_error_broken(format!(
											"decode error: {e}"
										)));
									}
									Err(RpcError::Decode(e).into())
								}
							}
						}
						Ok(UnaryOutcome::Thrown {
							id,
							name,
							message,
							body,
						}) => {
							if let Some(anchor) = anchor {
								anchor.commit_failed(WireError::Thrown(Box::new(WireThrownError {
									id,
									name: name.clone(),
									message: message.clone(),
									body: body.to_vec(),
								})));
							}
							Err(decode_err(id, name, message, body))
						}
						Ok(UnaryOutcome::Failed(e)) => {
							if let Some(anchor) = anchor {
								anchor.commit_failed(rpc_error_to_wire_error(&e));
							}
							Err(e.into())
						}
						Err(_) => {
							if let Some(anchor) = anchor {
								anchor.commit_failed(wire_error_broken("peer disconnected"));
							}
							Err(RpcError::Disconnected.into())
						}
					};
					Poll::Ready(result)
				}
			},
			PromisedState::Local {
				fut,
				decode,
				decode_err,
				anchor,
				resolve,
			} => match fut.as_mut().poll(cx) {
				Poll::Pending => Poll::Pending,
				Poll::Ready(outcome) => {
					let anchor = anchor.take();
					let decode = decode.take().expect("decode present");
					let decode_err = decode_err.take().expect("decode_err present");
					let resolve = *resolve;
					this.state = PromisedState::Done;
					Poll::Ready(decode_local_outcome(
						outcome,
						decode,
						decode_err,
						anchor.as_deref(),
						resolve,
					))
				}
			},
			PromisedState::LocalEager { rx, .. } => match Pin::new(rx).poll(cx) {
				Poll::Pending => Poll::Pending,
				Poll::Ready(res) => {
					this.state = PromisedState::Done;
					Poll::Ready(res.unwrap_or_else(|_| Err(RpcError::Cancelled.into())))
				}
			},
			PromisedState::Done => panic!("Promised polled after completion"),
		}
	}
}

pub mod wire {
	use std::any::Any;
	use std::sync::Arc;

	use bytes::Bytes;
	use tracing::warn;

	use super::{
		AnchorState, CapHandle, CapId, CapInner, ProxyCapServer, RawCapControl,
		RemoteCapLifecycle,
	};
	use crate::context::{DecodeBacking, DecodeMode, EncodeSink};
	use crate::generated::{CapRef, PromiseRef, ResumableCapRef, cap_ref};
	use crate::pds::{LinkError as Error, Output, LinkResult as Result};

	pub fn serialize<S: EncodeSink>(handle: &CapHandle, output: &mut Output<S>) -> Result<()> {
		let context = output.sink_mut().encode_context();
		if let Some(idx) = context.push_local_cap(handle.clone()) {
			return cap_ref::serialize(&CapRef::SenderHosted(CapId(idx)), output).map_err(Into::into);
		}
		let Some(peer) = context.encode_peer().cloned() else {
			warn!("Capability can only be serialized inside a bifrostlink message");
			return Err(Error::from(crate::pds::CapNotSerializable {}));
		};
		let owner_cap = context.owner_cap();
		serialize_to_peer(handle, &peer, owner_cap, output)
	}

	fn export_proxy<S: EncodeSink>(
		handle: &CapHandle,
		peer: &Arc<dyn crate::peer::DynPeer>,
		owner_cap: Option<CapId>,
		output: &mut Output<S>,
	) -> Result<()> {
		let proxy: Arc<dyn super::DynCapServer> = Arc::new(ProxyCapServer(handle.clone()));
		let concrete: Arc<dyn Any + Send + Sync> = Arc::new(());
		let ctrl = RawCapControl::new();
		let ctrl_hook = ctrl.clone();
		if let Some(err) = handle.add_upstream_revoke_hook(Box::new(move |reason| {
			ctrl_hook.revoke(reason);
		})) {
			ctrl.revoke(err);
		}
		let info = peer
			.export_cap(proxy, concrete, Some(ctrl), owner_cap)
			.map_err(|_| Error::from(crate::pds::CapNotSerializable {}))?;
		cap_ref::serialize(&CapRef::SenderHosted(info.id), output).map_err(Into::into)
	}

	fn serialize_to_peer<S: EncodeSink>(
		handle: &CapHandle,
		peer: &Arc<dyn crate::peer::DynPeer>,
		owner_cap: Option<CapId>,
		output: &mut Output<S>,
	) -> Result<()> {
		match handle.0.as_ref() {
			CapInner::Local {
				server,
				concrete,
				control,
			} => {
				let info = peer
					.export_cap(server.clone(), concrete.clone(), control.clone(), owner_cap)
					.map_err(|_| Error::from(crate::pds::CapNotSerializable {}))?;
				if let Some((interface_id, resume_id)) = info.resumable {
					cap_ref::serialize(
						&CapRef::Resumable(ResumableCapRef {
							id: info.id,
							interface_id,
							resume_id,
						}),
						output,
					).map_err(Into::into)
				} else {
					cap_ref::serialize(&CapRef::SenderHosted(info.id), output).map_err(Into::into)
				}
			}
			CapInner::Remote { state, .. } => {
				if state.peer.rpc_id() == peer.rpc_id()
					&& state.peer.peer_bytes() == peer.peer_bytes()
					&& let RemoteCapLifecycle::Active(id) = state.lifecycle()
				{
					cap_ref::serialize(&CapRef::ReceiverHosted(id), output).map_err(Into::into)
				} else {
					export_proxy(handle, peer, owner_cap, output)
				}
			}
			CapInner::Promised {
				peer: cap_peer,
				anchor,
				path,
				resolved,
			} => {
				if let Some(Ok(h)) = resolved.get() {
					return serialize_to_peer(h, peer, owner_cap, output);
				}
				if let Some(cap_peer) = cap_peer
					&& cap_peer.rpc_id() == peer.rpc_id()
					&& cap_peer.peer_bytes() == peer.peer_bytes()
				{
					let mut st = anchor.state.lock().expect("anchor lock");
					match &mut *st {
						AnchorState::Pending { pending_sends, .. } => {
							anchor.mark_pipelined();
							*pending_sends += 1;
							output.sink_mut().encode_context().push_send_token(
								super::AnchorSendToken {
									anchor: anchor.clone(),
								},
							);
							return cap_ref::serialize(
								&CapRef::Promise(PromiseRef {
									rid: anchor.rid.clone(),
									path: path.clone(),
								}),
								output,
							).map_err(Into::into);
						}
						AnchorState::Resolved { caps, .. } => {
							if let Some(h) = caps.get(path).cloned() {
								drop(st);
								return serialize_to_peer(&h, peer, owner_cap, output);
							}
						}
						AnchorState::Failed { .. } => {}
					}
				}
				export_proxy(handle, peer, owner_cap, output)
			}
			CapInner::IncomingPromise { state } => {
				if let Some(Ok(h)) = state.try_get() {
					return serialize_to_peer(&h, peer, owner_cap, output);
				}
				export_proxy(handle, peer, owner_cap, output)
			}
			CapInner::Broken(_) => export_proxy(handle, peer, owner_cap, output),
		}
	}

	pub fn deserialize<B: crate::pds::Backing<'static> + DecodeBacking>(
		input: &mut crate::pds::Input<'static, B>,
	) -> Result<CapHandle> {
		let wire = cap_ref::deserialize(input)?;
		let peer = match input.backing().decode_context().mode() {
			DecodeMode::Local(caps) => {
				return match wire {
					CapRef::SenderHosted(idx) => {
						caps.get(idx.0 as usize).cloned().ok_or(Error::from(crate::pds::UnknownCap {}))
					}
					_ => Err(Error::from(crate::pds::UnknownCap {})),
				};
			}
			DecodeMode::Peer(peer) => peer.clone(),
		};
		Ok(match wire {
			CapRef::SenderHosted(id) => CapHandle::remote(peer, id),
			CapRef::Resumable(r) => {
				CapHandle::remote_resumable(peer, r.id, r.interface_id, Bytes::from(r.resume_id))
			}
			CapRef::ReceiverHosted(id) => peer
				.resolve_receiver_hosted(id)
				.unwrap_or_else(|| CapHandle::broken("unknown receiver-hosted capability")),
			CapRef::Promise(pref) => peer.resolve_incoming_promise(pref.rid, pref.path),
		})
	}

	pub fn size_of(handle: &CapHandle) -> usize {
		match handle.0.as_ref() {
			CapInner::Remote { state, .. } => match state.active_id() {
				Some(id) => cap_ref::size_of(&CapRef::ReceiverHosted(id)),
				None => 5,
			},
			CapInner::Promised { anchor, path, .. } => {
				cap_ref::size_of(&CapRef::Promise(PromiseRef {
					rid: anchor.rid.clone(),
					path: path.clone(),
				}))
			}
			_ => 2,
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;
	use std::sync::atomic::{AtomicU64, Ordering};
	#[cfg(madsim)]
	use std::time::Duration;

	use tokio::sync::Notify;

	use crate::Stream;
	use crate::testing::TestConfig;
	use crate::testing::generated::test::{Counter, CounterPair, IoFailed, Session, counter, factory};
	#[cfg(madsim)]
	use crate::testing::time::sleep;
	#[cfg(madsim)]
	use crate::testing::{link, linked};
	#[cfg(madsim)]
	use crate::{Rpc, RpcError};

	struct MyCounter {
		value: AtomicU64,
		drops: Arc<AtomicU64>,
		notify_rx: Option<Arc<Notify>>,
	}

	impl MyCounter {
		fn new(initial: u64, drops: Arc<AtomicU64>) -> Self {
			Self {
				value: AtomicU64::new(initial),
				drops,
				notify_rx: None,
			}
		}

		fn with_notify(initial: u64, drops: Arc<AtomicU64>, notify_rx: Arc<Notify>) -> Self {
			Self {
				value: AtomicU64::new(initial),
				drops,
				notify_rx: Some(notify_rx),
			}
		}

		fn current(&self) -> u64 {
			self.value.load(Ordering::SeqCst)
		}
	}

	impl Drop for MyCounter {
		fn drop(&mut self) {
			self.drops.fetch_add(1, Ordering::SeqCst);
		}
	}

	impl counter::Server for MyCounter {
		async fn inc(&self, delta: u64) -> Result<u64, counter::Error> {
			Ok(self.value.fetch_add(delta, Ordering::SeqCst) + delta)
		}

		async fn get(&self) -> Result<u64, counter::Error> {
			Ok(self.value.load(Ordering::SeqCst))
		}

		async fn fork(&self) -> Result<Counter, counter::Error> {
			let cur = self.value.load(Ordering::SeqCst);
			Ok(Counter::new(MyCounter::new(cur, self.drops.clone())))
		}

		async fn add_stream(&self, count: u64) -> Result<Stream<u64, counter::Error>, counter::Error> {
			let mut vals = Vec::with_capacity(count as usize);
			for _ in 0..count {
				vals.push(self.value.fetch_add(1, Ordering::SeqCst) + 1);
			}
			Ok(Stream::from_iter(vals))
		}

		async fn add_notify(&self, delta: u64) {
			self.value.fetch_add(delta, Ordering::SeqCst);
			if let Some(n) = &self.notify_rx {
				n.notify_one();
			}
		}

		async fn fail(&self, message: String) -> Result<u64, counter::Error> {
			Err(IoFailed { message }.into())
		}
	}

	#[derive(Default)]
	struct TestFactory {
		drops: Arc<AtomicU64>,
		#[cfg(madsim)]
		delay: Option<Duration>,
	}

	impl factory::Server<TestConfig> for TestFactory {
		async fn create(
			&self,
			_from: u32,
			initial: u64,
			fail: bool,
		) -> Result<Counter, factory::Error> {
			#[cfg(madsim)]
			if let Some(d) = self.delay {
				sleep(d).await;
			}
			if fail {
				return Err(IoFailed {
					message: "factory failed".into(),
				}
				.into());
			}
			Ok(Counter::new(MyCounter::new(initial, self.drops.clone())))
		}

		async fn create_pair(
			&self,
			_from: u32,
			label: String,
			a: u64,
			b: u64,
		) -> Result<CounterPair, factory::Error> {
			#[cfg(madsim)]
			if let Some(d) = self.delay {
				sleep(d).await;
			}
			Ok(CounterPair {
				first: Counter::new(MyCounter::new(a, self.drops.clone())),
				second: Counter::new(MyCounter::new(b, self.drops.clone())),
				label,
			})
		}

		async fn sum_two(&self, _from: u32, a: Counter, b: Counter) -> Result<u64, factory::Error> {
			let va = a.get().await.map_err(|e| match e {
				counter::Error::Denied(d) => factory::Error::Denied(d),
				counter::Error::IoFailed(i) => factory::Error::IoFailed(i),
				counter::Error::Codec(c) => factory::Error::Codec(c),
				counter::Error::Rpc(r) => factory::Error::Rpc(r),
			})?;
			let vb = b.get().await.map_err(|e| match e {
				counter::Error::Denied(d) => factory::Error::Denied(d),
				counter::Error::IoFailed(i) => factory::Error::IoFailed(i),
				counter::Error::Codec(c) => factory::Error::Codec(c),
				counter::Error::Rpc(r) => factory::Error::Rpc(r),
			})?;
			Ok(va + vb)
		}

		async fn check_local(&self, _from: u32, c: Counter) -> Result<bool, factory::Error> {
			Ok(c.as_local::<MyCounter>().is_some())
		}

		async fn use_callback(
			&self,
			_from: u32,
			cb: Counter,
			delta: u64,
		) -> Result<u64, factory::Error> {
			cb.inc(delta).await.map_err(|e| match e {
				counter::Error::Denied(d) => factory::Error::Denied(d),
				counter::Error::IoFailed(i) => factory::Error::IoFailed(i),
				counter::Error::Codec(c) => factory::Error::Codec(c),
				counter::Error::Rpc(r) => factory::Error::Rpc(r),
			})
		}

		async fn stream_counters(
			&self,
			_from: u32,
			count: u64,
		) -> Result<Stream<Counter, factory::Error>, factory::Error> {
			let items: Vec<Counter> = (0..count)
				.map(|i| Counter::new(MyCounter::new(i * 10, self.drops.clone())))
				.collect();
			Ok(Stream::from_iter(items))
		}

		async fn create_session(&self, _from: u32, _name: String) -> Result<Session, factory::Error> {
			Err(IoFailed { message: "not implemented in TestFactory".into() }.into())
		}
	}

	#[cfg(madsim)]
	async fn wait_drops(drops: &AtomicU64, expected: u64) {
		for _ in 0..200 {
			if drops.load(Ordering::SeqCst) >= expected {
				return;
			}
			sleep(Duration::from_millis(5)).await;
		}
		assert_eq!(drops.load(Ordering::SeqCst), expected);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn basic_cap_clone_and_deterministic_drop() {
		let (a, b) = linked();
		let drops = Arc::new(AtomicU64::new(0));
		factory::Server::register_endpoints(
			TestFactory {
				drops: drops.clone(),
				delay: None,
			},
			&b,
		);
		let client = factory::Client::new(a.remote(2));

		let c = client.create(10, false).await.unwrap();
		let c2 = c.clone();
		let (r1, r2) = tokio::try_join!(c.inc(5), c2.inc(7)).unwrap();
		assert!(r1 + r2 == 15 + 22 || r1 + r2 == 17 + 22);
		assert_eq!(c.get().await.unwrap(), 22);

		drop(c);
		sleep(Duration::from_millis(20)).await;
		assert_eq!(drops.load(Ordering::SeqCst), 0);

		drop(c2);
		wait_drops(&drops, 1).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn peer_disconnect_drops_exported_caps() {
		let (a, b) = linked();
		let drops = Arc::new(AtomicU64::new(0));
		factory::Server::register_endpoints(
			TestFactory {
				drops: drops.clone(),
				delay: None,
			},
			&b,
		);
		let client = factory::Client::new(a.remote(2));
		let c = client.create(1, false).await.unwrap();
		assert_eq!(c.get().await.unwrap(), 1);

		a.remove_direct(2);
		wait_drops(&drops, 1).await;

		// Reconnecting after disconnect: non-resumable cap stays detached/disconnected!
		link(&a, &b);
		let err = c.get().await.unwrap_err();
		assert!(matches!(
			err,
			counter::Error::Rpc(RpcError::Disconnected)
		));
	}

	#[tokio::test]
	async fn local_in_process_cap_and_pipelining() {
		let drops = Arc::new(AtomicU64::new(0));
		let notified = Arc::new(Notify::new());
		let c = Counter::new(MyCounter::with_notify(10, drops.clone(), notified.clone()));
		assert_eq!(c.as_local::<MyCounter>().unwrap().current(), 10);
		assert_eq!(c.inc(5).await.unwrap(), 15);
		assert_eq!(c.fork().inc(3).await.unwrap(), 18);
		assert_eq!(c.get().await.unwrap(), 15);

		let _ = c.add_notify(4);
		notified.notified().await;
		assert_eq!(c.get().await.unwrap(), 19);

		let mut stream = c.add_stream(3);
		let mut items = Vec::new();
		while let Some(v) = stream.next().await {
			items.push(v.unwrap());
		}
		assert_eq!(items, vec![20, 21, 22]);

		let err = c.fail("boom".into()).await.unwrap_err();
		assert!(matches!(err, counter::Error::IoFailed(IoFailed { message }) if message == "boom"));

		drop(c);
		assert_eq!(drops.load(Ordering::SeqCst), 2); // original + forked
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn callback_cap_and_receiver_hosted_downcast() {
		let (a, b) = linked();
		let server_drops = Arc::new(AtomicU64::new(0));
		let client_drops = Arc::new(AtomicU64::new(0));
		factory::Server::register_endpoints(
			TestFactory {
				drops: server_drops.clone(),
				delay: None,
			},
			&b,
		);
		let client = factory::Client::new(a.remote(2));

		// Client-hosted callback passed to server
		let local_cb = Counter::new(MyCounter::new(100, client_drops.clone()));
		assert!(!client.check_local(local_cb.clone()).await.unwrap());
		assert_eq!(
			client.use_callback(local_cb.clone(), 23).await.unwrap(),
			123
		);
		assert_eq!(local_cb.as_local::<MyCounter>().unwrap().current(), 123);
		drop(local_cb);
		wait_drops(&client_drops, 1).await;

		// Server-hosted cap round-tripped back to server => ReceiverHosted => as_local succeeds!
		let remote_c = client.create(50, false).await.unwrap();
		assert!(remote_c.as_local::<MyCounter>().is_none());
		assert!(client.check_local(remote_c.clone()).await.unwrap());
		assert_eq!(
			client
				.sum_two(remote_c.clone(), remote_c.clone())
				.await
				.unwrap(),
			100
		);
		drop(remote_c);
		wait_drops(&server_drops, 1).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn proxy_on_forward_multi_hop() {
		// Topology: A (1) -- B (2) -- C (3), but A holds a cap from C and forwards it to B
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		link(&a, &b);
		link(&a, &c);

		let c_drops = Arc::new(AtomicU64::new(0));
		factory::Server::register_endpoints(
			TestFactory {
				drops: c_drops.clone(),
				delay: None,
			},
			&c,
		);

		// B stores a forwarded cap and calls methods on it
		struct ForwardReceiver {
			held: std::sync::Mutex<Option<Counter>>,
		}
		impl factory::Server<TestConfig> for ForwardReceiver {
			async fn create(
				&self,
				_from: u32,
				_i: u64,
				_f: bool,
			) -> Result<Counter, factory::Error> {
				unimplemented!()
			}
			async fn create_pair(
				&self,
				_from: u32,
				_l: String,
				_a: u64,
				_b: u64,
			) -> Result<CounterPair, factory::Error> {
				unimplemented!()
			}
			async fn sum_two(
				&self,
				_from: u32,
				x: Counter,
				y: Counter,
			) -> Result<u64, factory::Error> {
				let v1 = x.inc(5).await.unwrap();
				let v2 = y.get().await.unwrap();
				*self.held.lock().unwrap() = Some(x);
				Ok(v1 + v2)
			}
			async fn check_local(&self, _from: u32, _c: Counter) -> Result<bool, factory::Error> {
				let held = self.held.lock().unwrap().take();
				if let Some(h) = held {
					assert_eq!(h.inc(10).await.unwrap(), 25);
					drop(h);
					return Ok(true);
				}
				Ok(false)
			}
			async fn use_callback(
				&self,
				_from: u32,
				cb: Counter,
				delta: u64,
			) -> Result<u64, factory::Error> {
				Ok(cb.inc(delta).await.unwrap())
			}
			async fn stream_counters(
				&self,
				_from: u32,
				_count: u64,
			) -> Result<Stream<Counter, factory::Error>, factory::Error> {
				Ok(Stream::empty())
			}
			async fn create_session(&self, _from: u32, _name: String) -> Result<Session, factory::Error> {
				Err(IoFailed { message: "not implemented".into() }.into())
			}
		}

		factory::Server::register_endpoints(
			ForwardReceiver {
				held: std::sync::Mutex::new(None),
			},
			&b,
		);

		let c_factory = factory::Client::new(a.remote(3));
		let b_factory = factory::Client::new(a.remote(2));

		let cap_from_c = c_factory.create(10, false).await.unwrap();
		// A forwards C's cap to B (proxy-on-forward!). B calls inc(5) -> 15, get() -> 15, and holds it.
		let sum = b_factory
			.sum_two(cap_from_c.clone(), cap_from_c.clone())
			.await
			.unwrap();
		assert_eq!(sum, 30);

		// A drops its local reference; proxy on A must keep C's cap alive while B holds it!
		drop(cap_from_c);
		sleep(Duration::from_millis(25)).await;
		assert_eq!(c_drops.load(Ordering::SeqCst), 0);

		// B calls inc(10) -> 25 through A's proxy, then drops its reference -> C drops!
		let dummy = Counter::new(MyCounter::new(0, Arc::new(AtomicU64::new(0))));
		assert!(b_factory.check_local(dummy).await.unwrap());
		wait_drops(&c_drops, 1).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn cap_streaming_notifications_and_typed_errors() {
		let (a, b) = linked();
		let drops = Arc::new(AtomicU64::new(0));
		factory::Server::register_endpoints(
			TestFactory {
				drops: drops.clone(),
				delay: None,
			},
			&b,
		);
		let client = factory::Client::new(a.remote(2));

		let c = client.create(1, false).await.unwrap();
		// Streaming on capability
		let mut s = c.add_stream(4);
		let mut vals = Vec::new();
		while let Some(v) = s.next().await {
			vals.push(v.unwrap());
		}
		assert_eq!(vals, vec![2, 3, 4, 5]);

		// Notification on capability
		let _ = c.add_notify(7);
		assert_eq!(c.get().await.unwrap(), 12);

		// Typed error on capability
		let err = c.fail("disk full".into()).await.unwrap_err();
		assert!(
			matches!(err, counter::Error::IoFailed(IoFailed { message }) if message == "disk full")
		);
		drop(c);
		wait_drops(&drops, 1).await;

		// Streaming capabilities from factory
		let mut cs = client.stream_counters(3);
		let mut got = Vec::new();
		while let Some(item) = cs.next().await {
			let counter = item.unwrap();
			got.push(counter.get().await.unwrap());
			drop(counter);
		}
		assert_eq!(got, vec![0, 10, 20]);
		wait_drops(&drops, 4).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn promise_pipelining_direct_multihop_struct_args_broken_drop_and_late() {
		let (a, b) = linked();
		let drops = Arc::new(AtomicU64::new(0));
		factory::Server::register_endpoints(
			TestFactory {
				drops: drops.clone(),
				delay: Some(Duration::from_millis(25)),
			},
			&b,
		);
		let client = factory::Client::new(a.remote(2));

		// 1. Direct pipelining without awaiting outer Promised (drops outer while inner is in flight!)
		let v = client.create(10, false).inc(5).await.unwrap();
		assert_eq!(v, 15);
		wait_drops(&drops, 1).await;

		// 2. Multi-hop pipelining: create().fork().inc()
		let v = client.create(20, false).fork().inc(7).await.unwrap();
		assert_eq!(v, 27);
		wait_drops(&drops, 3).await; // created + forked both deterministically dropped!

		// 3. Struct-field pipelining: create_pair
		let pair_promise = client.create_pair("p".into(), 100, 200);
		let (r1, r2) =
			tokio::try_join!(pair_promise.first.inc(10), pair_promise.second.inc(20)).unwrap();
		assert_eq!((r1, r2), (110, 220));
		let pair = pair_promise.await.unwrap();
		assert_eq!(pair.label, "p");
		assert_eq!(pair.first.get().await.unwrap(), 110);
		drop(pair);
		wait_drops(&drops, 5).await;

		// 4. Pipelined capabilities passed as arguments while unresolved!
		let p = client.create_pair("args".into(), 30, 40);
		let sum = client
			.sum_two(p.first.clone(), p.second.clone())
			.await
			.unwrap();
		assert_eq!(sum, 70);
		drop(p);
		wait_drops(&drops, 7).await;

		// 5. Upstream typed failure propagates through promise pipelines (1-hop and multi-hop)
		let err1 = client.create(0, true).inc(1).await.unwrap_err();
		assert!(matches!(
			err1,
			counter::Error::IoFailed(IoFailed { message }) if message == "factory failed"
		));
		let err2 = client.create(0, true).fork().inc(1).await.unwrap_err();
		assert!(matches!(
			err2,
			counter::Error::IoFailed(IoFailed { message }) if message == "factory failed"
		));

		// 6. Late pipelined call after Response(rid) already arrived
		let late = client.create(5, false);
		sleep(Duration::from_millis(60)).await;
		assert_eq!(late.inc(4).await.unwrap(), 9);
		let resolved = late.await.unwrap();
		assert_eq!(resolved.get().await.unwrap(), 9);
		drop(resolved);
		wait_drops(&drops, 8).await;
	}
}

