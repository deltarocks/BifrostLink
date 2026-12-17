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
use crate::error::{HandlerError, RpcError};
pub use crate::generated::CapId;
use crate::generated::TrackPromise;
use crate::packet::RequestId;
use crate::pds;
use crate::peer::{CallTarget, DynPeer, UnaryOutcome};
use crate::rpc::Encoded;
use crate::stream::{DEFAULT_STREAM_WINDOW, DynRawSink, OutputStream, StreamEvent};

/// Method dispatch classification reported by a [`DynCapServer`].
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapMethodFlags {
	Request {
		cancel: bool,
	},
	Stream,
	Notification {
		blocking: bool,
	},
	/// Transparent proxy forwarding to an upstream capability.
	Proxy,
}

/// Type-erased server-side call context handed to generated `interface::Server` dispatchers.
#[doc(hidden)]
pub struct DynCall {
	peer: Option<Arc<dyn DynPeer>>,
	body: Bytes,
	local_caps: Vec<CapHandle>,
	track_promise: TrackPromise,
}

impl DynCall {
	pub(crate) fn remote(peer: Arc<dyn DynPeer>, body: Bytes, track_promise: TrackPromise) -> Self {
		Self {
			peer: Some(peer),
			body,
			local_caps: Vec::new(),
			track_promise,
		}
	}

	pub(crate) fn local(
		body: Bytes,
		local_caps: Vec<CapHandle>,
		track_promise: TrackPromise,
	) -> Self {
		Self {
			peer: None,
			body,
			local_caps,
			track_promise,
		}
	}

	pub(crate) fn raw_body(&self) -> &[u8] {
		&self.body
	}

	pub(crate) fn track_promise(&self) -> TrackPromise {
		self.track_promise
	}

	pub fn decode<T>(
		&self,
		decode: impl FnOnce(&mut DecodeInput) -> pds::Result<T>,
	) -> Result<T, HandlerError> {
		let res = match &self.peer {
			Some(peer) => DecodeContext::peer(peer.clone()).decode(&self.body, decode),
			None => DecodeContext::local(&self.local_caps).decode(&self.body, decode),
		};
		res.map_err(|e| HandlerError::BadRequest(e.to_string()))
	}

	pub fn encode(
		&self,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::Result<()>,
	) -> Result<Encoded, HandlerError> {
		encode_for_peer(self.peer.as_ref(), serialize).map_err(HandlerError::Rpc)
	}

	pub fn encode_promise(
		&self,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::Result<()>,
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

	fn dispatch_request(
		&self,
		method: u32,
		call: DynCall,
	) -> BoxFuture<'static, Result<Encoded, HandlerError>>;

	fn dispatch_stream(
		&self,
		method: u32,
		call: DynCall,
		sink: DynRawSink,
	) -> BoxFuture<'static, Result<(), HandlerError>>;

	fn dispatch_notification(&self, method: u32, call: DynCall) -> BoxFuture<'static, ()>;
}

/// Helper used by generated code for void/unit responses.
#[doc(hidden)]
pub fn decode_unit(_input: &mut DecodeInput) -> pds::Result<()> {
	Ok(())
}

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
		handles: Vec<(Vec<u32>, Arc<OnceLock<Result<CapHandle, String>>>)>,
		pending_sends: usize,
	},
	Resolved {
		caps: HashMap<Vec<u32>, CapHandle>,
		pending_sends: usize,
	},
	Failed {
		reason: String,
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
			AnchorState::Failed { reason, .. } => CapHandle::broken(reason.clone()),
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
					.ok_or_else(|| "missing capability at promise path".to_owned());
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

	pub(crate) fn commit_failed(&self, reason: String) {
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

	async fn wait_resolved(&self, path: &[u32]) -> Result<CapHandle, String> {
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
							.ok_or_else(|| "missing capability at promise path".to_owned());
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
	Failed(String),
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

	pub(crate) fn fail(&self, reason: String) {
		let mut st = self.state.lock().expect("incoming promise lock");
		if matches!(*st, IncomingState::Pending) {
			*st = IncomingState::Failed(reason);
			self.notify.notify_waiters();
		}
	}

	fn try_get(&self) -> Option<Result<CapHandle, String>> {
		let st = self.state.lock().expect("incoming promise lock");
		match &*st {
			IncomingState::Pending => None,
			IncomingState::Resolved(h) => Some(Ok(h.clone())),
			IncomingState::Failed(r) => Some(Err(r.clone())),
		}
	}

	async fn wait(&self) -> Result<CapHandle, String> {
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

struct RemoteCapDrop {
	peer: Arc<dyn DynPeer>,
	id: CapId,
}

impl Drop for RemoteCapDrop {
	fn drop(&mut self) {
		self.peer.release_cap(self.id, 1);
	}
}

enum CapInner {
	Local {
		server: Arc<dyn DynCapServer>,
		concrete: Arc<dyn Any + Send + Sync>,
	},
	Remote {
		peer: Arc<dyn DynPeer>,
		id: CapId,
		_drop_guard: Arc<RemoteCapDrop>,
	},
	Promised {
		peer: Option<Arc<dyn DynPeer>>,
		anchor: Arc<PromiseAnchor>,
		path: Vec<u32>,
		resolved: Arc<OnceLock<Result<CapHandle, String>>>,
	},
	IncomingPromise {
		state: Arc<IncomingPromiseState>,
	},
	Broken(String),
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
			CapInner::Remote { id, .. } => {
				f.debug_struct("CapHandle::Remote").field("id", id).finish()
			}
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
		Self(Arc::new(CapInner::Local { server, concrete }))
	}

	pub(crate) fn remote(peer: Arc<dyn DynPeer>, id: CapId) -> Self {
		let drop_guard = Arc::new(RemoteCapDrop {
			peer: peer.clone(),
			id,
		});
		Self(Arc::new(CapInner::Remote {
			peer,
			id,
			_drop_guard: drop_guard,
		}))
	}

	pub(crate) fn incoming_promise(state: Arc<IncomingPromiseState>) -> Self {
		Self(Arc::new(CapInner::IncomingPromise { state }))
	}

	pub(crate) fn broken(reason: impl Into<String>) -> Self {
		Self(Arc::new(CapInner::Broken(reason.into())))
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

	#[doc(hidden)]
	pub fn __request<T, E>(
		&self,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::Result<()>,
		decode: fn(&mut DecodeInput) -> pds::Result<T>,
		decode_err: fn(u32, String, String, Bytes) -> E,
	) -> Promised<T, E, ()>
	where
		T: Send + 'static,
		E: From<RpcError> + Send + 'static,
	{
		start_request(
			self,
			method,
			serialize,
			decode,
			decode_err,
			None::<fn(PromiseCtx) -> ()>,
			None,
		)
	}

	#[doc(hidden)]
	pub fn __request_pipelined<T, E, P>(
		&self,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::Result<()>,
		decode: fn(&mut DecodeInput) -> pds::Result<T>,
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
			serialize,
			decode,
			decode_err,
			Some(build_pipeline),
			Some(resolve),
		)
	}

	#[doc(hidden)]
	pub fn __request_stream<T, E>(
		&self,
		method: u32,
		window: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::Result<()>,
		decode: impl Fn(&mut DecodeInput) -> pds::Result<T> + Send + Sync + 'static,
		decode_err: impl FnOnce(u32, String, String, Bytes) -> E + Send + 'static,
	) -> OutputStream<T, E>
	where
		E: From<RpcError>,
	{
		match self.0.as_ref() {
			CapInner::Remote { peer, id, .. } => {
				let encoded = match encode_for_peer(Some(peer), serialize) {
					Ok(e) => e,
					Err(e) => return OutputStream::failed(e.into()),
				};
				match peer.send_stream(CallTarget::Cap(*id), method, window.max(1), encoded) {
					Ok((rid, rx, pumps)) => OutputStream::active(
						rx,
						Box::new(decode),
						Box::new(decode_err),
						peer.clone(),
						rid,
						window.max(1),
						pumps,
						None,
					),
					Err(e) => OutputStream::failed(e.into()),
				}
			}
			CapInner::Promised {
				peer,
				anchor,
				path,
				resolved,
			} => {
				if let Some(res) = resolved.get() {
					return match res {
						Ok(h) => h.__request_stream(method, window, serialize, decode, decode_err),
						Err(r) => OutputStream::failed(RpcError::BrokenPromise(r.clone()).into()),
					};
				}
				if let Some(peer) = peer {
					let encoded = match encode_for_peer(Some(peer), serialize) {
						Ok(e) => e,
						Err(e) => return OutputStream::failed(e.into()),
					};
					let resolved_now = {
						let st = anchor.state.lock().expect("anchor lock");
						match &*st {
							AnchorState::Pending { .. } => {
								anchor.mark_pipelined();
								return match peer.send_stream(
									CallTarget::Promise {
										rid: anchor.rid.clone(),
										path: path.clone(),
									},
									method,
									window.max(1),
									encoded,
								) {
									Ok((rid, rx, pumps)) => OutputStream::active(
										rx,
										Box::new(decode),
										Box::new(decode_err),
										peer.clone(),
										rid,
										window.max(1),
										pumps,
										Some(anchor.clone()),
									),
									Err(e) => OutputStream::failed(e.into()),
								};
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
						Ok(h) => h.stream_with_encoded(method, window, encoded, decode, decode_err),
						Err(r) => OutputStream::failed(RpcError::BrokenPromise(r).into()),
					};
				}
				// Local promised stream
				let encoded = match encode_for_peer(None, serialize) {
					Ok(e) => e,
					Err(e) => return OutputStream::failed(e.into()),
				};
				let anchor = anchor.clone();
				let path = path.clone();
				let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
				let sink = DynRawSink::local(tx.clone());
				let handle = tokio::spawn(async move {
					let h = match anchor.wait_resolved(&path).await {
						Ok(h) => h,
						Err(r) => {
							let _ = tx.send(StreamEvent::Failed(RpcError::BrokenPromise(r)));
							return;
						}
					};
					h.run_local_stream(method, encoded, sink, tx).await;
				});
				OutputStream::local(
					rx,
					Box::new(decode),
					Box::new(decode_err),
					handle.abort_handle(),
				)
			}
			CapInner::Local { server, .. } => {
				let encoded = match encode_for_peer(None, serialize) {
					Ok(e) => e,
					Err(e) => return OutputStream::failed(e.into()),
				};
				let server = server.clone();
				let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
				let sink = DynRawSink::local(tx.clone());
				let handle = tokio::spawn(async move {
					let call = DynCall::local(
						Bytes::from(encoded.body),
						encoded.local_caps,
						TrackPromise::No,
					);
					let res = server.dispatch_stream(method, call, sink).await;
					let terminal = match res {
						Ok(()) => StreamEvent::End,
						Err(HandlerError::Thrown {
							id,
							name,
							message,
							body,
						}) => StreamEvent::Thrown {
							id,
							name: name.into_owned(),
							message,
							body: Bytes::from(body),
						},
						Err(HandlerError::BadRequest(msg)) => {
							StreamEvent::Failed(RpcError::BadRequest(msg))
						}
						Err(HandlerError::Rpc(e)) => StreamEvent::Failed(e),
					};
					let _ = tx.send(terminal);
				});
				OutputStream::local(
					rx,
					Box::new(decode),
					Box::new(decode_err),
					handle.abort_handle(),
				)
			}
			CapInner::IncomingPromise { state } => {
				if let Some(res) = state.try_get() {
					return match res {
						Ok(h) => h.__request_stream(method, window, serialize, decode, decode_err),
						Err(r) => OutputStream::failed(RpcError::BrokenPromise(r).into()),
					};
				}
				let encoded = match encode_for_peer(None, serialize) {
					Ok(e) => e,
					Err(e) => return OutputStream::failed(e.into()),
				};
				let state = state.clone();
				let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
				let sink = DynRawSink::local(tx.clone());
				let handle = tokio::spawn(async move {
					let h = match state.wait().await {
						Ok(h) => h,
						Err(r) => {
							let _ = tx.send(StreamEvent::Failed(RpcError::BrokenPromise(r)));
							return;
						}
					};
					h.run_local_stream(method, encoded, sink, tx).await;
				});
				OutputStream::local(
					rx,
					Box::new(decode),
					Box::new(decode_err),
					handle.abort_handle(),
				)
			}
			CapInner::Broken(r) => OutputStream::failed(RpcError::BrokenPromise(r.clone()).into()),
		}
	}

	fn stream_with_encoded<T, E: From<RpcError>>(
		&self,
		method: u32,
		window: u32,
		encoded: Encoded,
		decode: impl Fn(&mut DecodeInput) -> pds::Result<T> + Send + Sync + 'static,
		decode_err: impl FnOnce(u32, String, String, Bytes) -> E + Send + 'static,
	) -> OutputStream<T, E> {
		match self.0.as_ref() {
			CapInner::Remote { peer, id, .. } => {
				match peer.send_stream(CallTarget::Cap(*id), method, window.max(1), encoded) {
					Ok((rid, rx, pumps)) => OutputStream::active(
						rx,
						Box::new(decode),
						Box::new(decode_err),
						peer.clone(),
						rid,
						window.max(1),
						pumps,
						None,
					),
					Err(e) => OutputStream::failed(e.into()),
				}
			}
			_ => {
				let me = self.clone();
				let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
				let sink = DynRawSink::local(tx.clone());
				let handle = tokio::spawn(async move {
					me.run_local_stream(method, encoded, sink, tx).await;
				});
				OutputStream::local(
					rx,
					Box::new(decode),
					Box::new(decode_err),
					handle.abort_handle(),
				)
			}
		}
	}

	async fn run_local_stream(
		&self,
		method: u32,
		encoded: Encoded,
		sink: DynRawSink,
		tx: tokio::sync::mpsc::UnboundedSender<StreamEvent>,
	) {
		match self.0.as_ref() {
			CapInner::Local { server, .. } => {
				let call = DynCall::local(
					Bytes::from(encoded.body),
					encoded.local_caps,
					TrackPromise::No,
				);
				let terminal = match server.dispatch_stream(method, call, sink).await {
					Ok(()) => StreamEvent::End,
					Err(HandlerError::Thrown {
						id,
						name,
						message,
						body,
					}) => StreamEvent::Thrown {
						id,
						name: name.into_owned(),
						message,
						body: Bytes::from(body),
					},
					Err(HandlerError::BadRequest(msg)) => {
						StreamEvent::Failed(RpcError::BadRequest(msg))
					}
					Err(HandlerError::Rpc(e)) => StreamEvent::Failed(e),
				};
				let _ = tx.send(terminal);
			}
			CapInner::Remote { peer, id, .. } => {
				match peer.send_stream(CallTarget::Cap(*id), method, DEFAULT_STREAM_WINDOW, encoded)
				{
					Ok((rid, mut rx, _pumps)) => {
						while let Some(ev) = rx.recv().await {
							let is_item = matches!(ev, StreamEvent::Item(_));
							if tx.send(ev).is_err() {
								peer.cancel_request(rid);
								break;
							}
							if is_item {
								peer.grant_stream_credit(rid.clone(), 1);
							}
						}
					}
					Err(e) => {
						let _ = tx.send(StreamEvent::Failed(e));
					}
				}
			}
			CapInner::Broken(r) => {
				let _ = tx.send(StreamEvent::Failed(RpcError::BrokenPromise(r.clone())));
			}
			CapInner::Promised { anchor, path, .. } => match anchor.wait_resolved(path).await {
				Ok(h) => Box::pin(h.run_local_stream(method, encoded, sink, tx)).await,
				Err(r) => {
					let _ = tx.send(StreamEvent::Failed(RpcError::BrokenPromise(r)));
				}
			},
			CapInner::IncomingPromise { state } => match state.wait().await {
				Ok(h) => Box::pin(h.run_local_stream(method, encoded, sink, tx)).await,
				Err(r) => {
					let _ = tx.send(StreamEvent::Failed(RpcError::BrokenPromise(r)));
				}
			},
		}
	}

	#[doc(hidden)]
	pub fn __notify(
		&self,
		method: u32,
		serialize: impl FnOnce(&mut EncodeOutput) -> pds::Result<()>,
	) -> Result<(), RpcError> {
		match self.0.as_ref() {
			CapInner::Remote { peer, id, .. } => {
				let encoded = encode_for_peer(Some(peer), serialize)?;
				peer.send_notify(CallTarget::Cap(*id), method, encoded)
			}
			CapInner::Promised {
				peer,
				anchor,
				path,
				resolved,
			} => {
				if let Some(res) = resolved.get() {
					return match res {
						Ok(h) => h.__notify(method, serialize),
						Err(r) => Err(RpcError::BrokenPromise(r.clone())),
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
						Ok(h) => h.proxy_notify_encoded(method, encoded),
						Err(r) => Err(RpcError::BrokenPromise(r)),
					};
				}
				let encoded = encode_for_peer(None, serialize)?;
				let anchor = anchor.clone();
				let path = path.clone();
				tokio::spawn(async move {
					if let Ok(h) = anchor.wait_resolved(&path).await {
						let _ = h.proxy_notify_encoded(method, encoded);
					}
				});
				Ok(())
			}
			CapInner::Local { server, .. } => {
				let encoded = encode_for_peer(None, serialize)?;
				let call = DynCall::local(
					Bytes::from(encoded.body),
					encoded.local_caps,
					TrackPromise::No,
				);
				tokio::spawn(server.dispatch_notification(method, call));
				Ok(())
			}
			CapInner::IncomingPromise { state } => {
				if let Some(res) = state.try_get() {
					return match res {
						Ok(h) => h.__notify(method, serialize),
						Err(r) => Err(RpcError::BrokenPromise(r)),
					};
				}
				let encoded = encode_for_peer(None, serialize)?;
				let state = state.clone();
				tokio::spawn(async move {
					if let Ok(h) = state.wait().await {
						let _ = h.proxy_notify_encoded(method, encoded);
					}
				});
				Ok(())
			}
			CapInner::Broken(r) => Err(RpcError::BrokenPromise(r.clone())),
		}
	}

	async fn proxy_request_encoded(
		&self,
		method: u32,
		encoded: Encoded,
		track_promise: TrackPromise,
	) -> Result<Encoded, HandlerError> {
		match self.0.as_ref() {
			CapInner::Local { server, .. } => {
				let call =
					DynCall::local(Bytes::from(encoded.body), encoded.local_caps, track_promise);
				server.dispatch_request(method, call).await
			}
			CapInner::Remote { peer, id, .. } => {
				let (rid, rx, _pumps) = peer
					.send_request(CallTarget::Cap(*id), method, TrackPromise::No, encoded)
					.map_err(HandlerError::Rpc)?;
				let mut cancel = SimpleCancel {
					peer: peer.clone(),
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
			CapInner::Promised {
				peer,
				anchor,
				path,
				resolved,
			} => {
				if let Some(res) = resolved.get() {
					return match res {
						Ok(h) => {
							Box::pin(h.proxy_request_encoded(method, encoded, track_promise)).await
						}
						Err(r) => Err(HandlerError::Rpc(RpcError::BrokenPromise(r.clone()))),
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
						.map_err(|r| HandlerError::Rpc(RpcError::BrokenPromise(r)))?;
					return Box::pin(h.proxy_request_encoded(
						method,
						encoded.take().expect("still present"),
						track_promise,
					))
					.await;
				}
				let h = anchor
					.wait_resolved(path)
					.await
					.map_err(|r| HandlerError::Rpc(RpcError::BrokenPromise(r)))?;
				Box::pin(h.proxy_request_encoded(method, encoded, track_promise)).await
			}
			CapInner::IncomingPromise { state } => {
				let h = state
					.wait()
					.await
					.map_err(|r| HandlerError::Rpc(RpcError::BrokenPromise(r)))?;
				Box::pin(h.proxy_request_encoded(method, encoded, track_promise)).await
			}
			CapInner::Broken(r) => Err(HandlerError::Rpc(RpcError::BrokenPromise(r.clone()))),
		}
	}

	fn proxy_notify_encoded(&self, method: u32, encoded: Encoded) -> Result<(), RpcError> {
		match self.0.as_ref() {
			CapInner::Local { server, .. } => {
				let call = DynCall::local(
					Bytes::from(encoded.body),
					encoded.local_caps,
					TrackPromise::No,
				);
				tokio::spawn(server.dispatch_notification(method, call));
				Ok(())
			}
			CapInner::Remote { peer, id, .. } => {
				peer.send_notify(CallTarget::Cap(*id), method, encoded)
			}
			CapInner::Promised {
				peer,
				anchor,
				path,
				resolved,
			} => {
				if let Some(res) = resolved.get() {
					return match res {
						Ok(h) => h.proxy_notify_encoded(method, encoded),
						Err(r) => Err(RpcError::BrokenPromise(r.clone())),
					};
				}
				if let Some(peer) = peer {
					let st = anchor.state.lock().expect("anchor lock");
					if matches!(*st, AnchorState::Pending { .. }) {
						return peer.send_notify(
							CallTarget::Promise {
								rid: anchor.rid.clone(),
								path: path.clone(),
							},
							method,
							encoded,
						);
					}
				}
				let anchor = anchor.clone();
				let path = path.clone();
				tokio::spawn(async move {
					if let Ok(h) = anchor.wait_resolved(&path).await {
						let _ = h.proxy_notify_encoded(method, encoded);
					}
				});
				Ok(())
			}
			CapInner::IncomingPromise { state } => {
				let state = state.clone();
				tokio::spawn(async move {
					if let Ok(h) = state.wait().await {
						let _ = h.proxy_notify_encoded(method, encoded);
					}
				});
				Ok(())
			}
			CapInner::Broken(r) => Err(RpcError::BrokenPromise(r.clone())),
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

/// Transparent proxy `DynCapServer` created when forwarding a remote/promised capability
/// to a third peer (matching BifrostLink's proxy-chain model for `Resource`).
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
		Box::pin(async move { handle.proxy_request_encoded(method, encoded, track).await })
	}

	fn dispatch_stream(
		&self,
		method: u32,
		call: DynCall,
		sink: DynRawSink,
	) -> BoxFuture<'static, Result<(), HandlerError>> {
		let handle = self.0.clone();
		let encoded = Encoded::raw(call.raw_body().to_vec());
		Box::pin(async move {
			let resolved = match handle.0.as_ref() {
				CapInner::Promised { anchor, path, .. } => anchor
					.wait_resolved(path)
					.await
					.map_err(|r| HandlerError::Rpc(RpcError::BrokenPromise(r)))?,
				CapInner::IncomingPromise { state } => state
					.wait()
					.await
					.map_err(|r| HandlerError::Rpc(RpcError::BrokenPromise(r)))?,
				_ => handle,
			};
			match resolved.0.as_ref() {
				CapInner::Local { server, .. } => {
					let call = DynCall::local(
						Bytes::from(encoded.body),
						encoded.local_caps,
						TrackPromise::No,
					);
					server.dispatch_stream(method, call, sink).await
				}
				CapInner::Remote { peer, id, .. } => {
					let (rid, mut rx, _pumps) = peer
						.send_stream(CallTarget::Cap(*id), method, DEFAULT_STREAM_WINDOW, encoded)
						.map_err(HandlerError::Rpc)?;
					let mut cancel = SimpleCancel {
						peer: peer.clone(),
						rid: rid.clone(),
						armed: true,
					};
					while let Some(ev) = rx.recv().await {
						match ev {
							StreamEvent::Item(bytes) | StreamEvent::LocalItem(bytes, _) => {
								if sink.send_raw_item(bytes.to_vec()).await.is_err() {
									break;
								}
								peer.grant_stream_credit(rid.clone(), 1);
							}
							StreamEvent::End => {
								cancel.armed = false;
								return Ok(());
							}
							StreamEvent::Thrown {
								id,
								name,
								message,
								body,
							} => {
								cancel.armed = false;
								return Err(HandlerError::Thrown {
									id,
									name: Cow::Owned(name),
									message,
									body: body.to_vec(),
								});
							}
							StreamEvent::Failed(e) => {
								cancel.armed = false;
								return Err(HandlerError::Rpc(e));
							}
						}
					}
					Ok(())
				}
				CapInner::Broken(r) => Err(HandlerError::Rpc(RpcError::BrokenPromise(r.clone()))),
				_ => Err(HandlerError::Rpc(RpcError::Internal(
					"unexpected nested promise in proxy stream".to_owned(),
				))),
			}
		})
	}

	fn dispatch_notification(&self, method: u32, call: DynCall) -> BoxFuture<'static, ()> {
		let handle = self.0.clone();
		let encoded = Encoded::raw(call.raw_body().to_vec());
		Box::pin(async move {
			let _ = handle.proxy_notify_encoded(method, encoded);
		})
	}
}

pub(crate) fn encode_for_peer(
	peer: Option<&Arc<dyn DynPeer>>,
	serialize: impl FnOnce(&mut EncodeOutput) -> pds::Result<()>,
) -> Result<Encoded, RpcError> {
	let context = match peer {
		Some(peer) => EncodeContext::peer(peer.clone()),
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

fn dispatch_encoded_on_handle<T, E, P>(
	handle: CapHandle,
	method: u32,
	encoded: Encoded,
	decode: fn(&mut DecodeInput) -> pds::Result<T>,
	decode_err: fn(u32, String, String, Bytes) -> E,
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
		CapInner::Remote { peer, id, .. } => {
			let sent = peer.send_request(CallTarget::Cap(*id), method, track_promise, encoded);
			finish_remote_send(
				peer.clone(),
				sent,
				decode,
				decode_err,
				None,
				build_pipeline,
				resolve,
			)
		}
		_ => {
			let fut = Box::pin(async move {
				handle
					.proxy_request_encoded(method, encoded, track_promise)
					.await
			});
			make_local_promised(fut, decode, decode_err, build_pipeline, resolve)
		}
	}
}

fn decode_local_outcome<T, E>(
	outcome: Result<Encoded, HandlerError>,
	decode: fn(&mut DecodeInput) -> pds::Result<T>,
	decode_err: fn(u32, String, String, Bytes) -> E,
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
					anchor.commit_failed(format!("decode error: {e}"));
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
				anchor.commit_failed(message.clone());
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
				anchor.commit_failed(msg.clone());
			}
			Err(RpcError::BadRequest(msg).into())
		}
		Err(HandlerError::Rpc(e)) => {
			if let Some(anchor) = anchor {
				anchor.commit_failed(e.to_string());
			}
			Err(e.into())
		}
	}
}

fn make_local_promised<T, E, P>(
	fut: BoxFuture<'static, Result<Encoded, HandlerError>>,
	decode: fn(&mut DecodeInput) -> pds::Result<T>,
	decode_err: fn(u32, String, String, Bytes) -> E,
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
						decode,
						decode_err,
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
				decode,
				decode_err,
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
	serialize: impl FnOnce(&mut EncodeOutput) -> pds::Result<()>,
	decode: fn(&mut DecodeInput) -> pds::Result<T>,
	decode_err: fn(u32, String, String, Bytes) -> E,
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
			let pipeline = match build_pipeline {
				Some(build) => {
					let anchor = PromiseAnchor::new_local();
					anchor.commit_failed(err.to_string());
					build(PromiseCtx::new(anchor))
				}
				None => unsafe { std::mem::zeroed() },
			};
			return Promised {
				state: PromisedState::Ready(Some(Err(err.into()))),
				pipeline: ManuallyDrop::new(pipeline),
			};
		}
	};
	let sent = peer.send_request(target, method, track_promise, encoded);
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
	decode: fn(&mut DecodeInput) -> pds::Result<T>,
	decode_err: fn(u32, String, String, Bytes) -> E,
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
					decode,
					decode_err,
					resolve,
				},
				pipeline: ManuallyDrop::new(pipeline),
			}
		}
		Err(err) => {
			let pipeline = match build_pipeline {
				Some(build) => {
					let a = PromiseAnchor::new_local();
					a.commit_failed(err.to_string());
					build(PromiseCtx::new(a))
				}
				None => unsafe { std::mem::zeroed() },
			};
			Promised {
				state: PromisedState::Ready(Some(Err(err.into()))),
				pipeline: ManuallyDrop::new(pipeline),
			}
		}
	}
}

fn start_request<T, E, P>(
	cap: &CapHandle,
	method: u32,
	serialize: impl FnOnce(&mut EncodeOutput) -> pds::Result<()>,
	decode: fn(&mut DecodeInput) -> pds::Result<T>,
	decode_err: fn(u32, String, String, Bytes) -> E,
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
	let fail_with = |err: RpcError, build_pipeline: Option<Box<dyn FnOnce(PromiseCtx) -> P>>| {
		let pipeline = match build_pipeline {
			Some(build) => {
				let anchor = PromiseAnchor::new_local();
				anchor.commit_failed(err.to_string());
				build(PromiseCtx::new(anchor))
			}
			None => {
				assert_eq!(size_of::<P>(), 0);
				// SAFETY: `build_pipeline` is `None` iff `P = ()` (ZST).
				unsafe { std::mem::zeroed() }
			}
		};
		Promised {
			state: PromisedState::Ready(Some(Err(err.into()))),
			pipeline: ManuallyDrop::new(pipeline),
		}
	};

	// Wait: avoid boxing `build_pipeline` on the hot path! Handle each variant directly.
	match cap.0.as_ref() {
		CapInner::Local { server, .. } => {
			let encoded = match encode_for_peer(None, serialize) {
				Ok(e) => e,
				Err(e) => {
					let build_box =
						build_pipeline.map(|b| Box::new(b) as Box<dyn FnOnce(PromiseCtx) -> P>);
					return fail_with(e, build_box);
				}
			};
			let call = DynCall::local(Bytes::from(encoded.body), encoded.local_caps, track_promise);
			let fut = server.dispatch_request(method, call);
			make_local_promised(fut, decode, decode_err, build_pipeline, resolve)
		}
		CapInner::Remote { peer, id, .. } => send_remote_promised(
			peer.clone(),
			CallTarget::Cap(*id),
			method,
			serialize,
			decode,
			decode_err,
			None,
			build_pipeline,
			resolve,
		),
		CapInner::Promised {
			peer,
			anchor,
			path,
			resolved,
		} => {
			// Fast path: already resolved
			if let Some(res) = resolved.get() {
				return match res {
					Ok(h) => start_request(
						h,
						method,
						serialize,
						decode,
						decode_err,
						build_pipeline,
						resolve,
					),
					Err(reason) => {
						let build_box =
							build_pipeline.map(|b| Box::new(b) as Box<dyn FnOnce(PromiseCtx) -> P>);
						fail_with(RpcError::BrokenPromise(reason.clone()), build_box)
					}
				};
			}

			// Synchronize with `anchor.commit_resolved` so we never send `CallTarget::Promise`
			// after `finish_promise` has been enqueued
			if let Some(peer) = peer {
				let encoded = match encode_for_peer(Some(peer), serialize) {
					Ok(e) => e,
					Err(e) => {
						let build_box =
							build_pipeline.map(|b| Box::new(b) as Box<dyn FnOnce(PromiseCtx) -> P>);
						return fail_with(e, build_box);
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
				// Resolved concurrently before we acquired the lock; dispatch using already-encoded payload.
				return match resolved_now {
					Ok(h) => dispatch_encoded_on_handle(
						h,
						method,
						encoded,
						decode,
						decode_err,
						build_pipeline,
						resolve,
					),
					Err(reason) => {
						let build_box =
							build_pipeline.map(|b| Box::new(b) as Box<dyn FnOnce(PromiseCtx) -> P>);
						fail_with(RpcError::BrokenPromise(reason), build_box)
					}
				};
			}

			// Local promise (no remote peer): encode locally and await `anchor.wait_resolved`.
			let encoded = match encode_for_peer(None, serialize) {
				Ok(e) => e,
				Err(e) => {
					let build_box =
						build_pipeline.map(|b| Box::new(b) as Box<dyn FnOnce(PromiseCtx) -> P>);
					return fail_with(e, build_box);
				}
			};
			let anchor_wait = anchor.clone();
			let path_wait = path.clone();
			anchor_wait.mark_pipelined();
			let fut: BoxFuture<'static, Result<Encoded, HandlerError>> = Box::pin(async move {
				let h = anchor_wait
					.wait_resolved(&path_wait)
					.await
					.map_err(|r| HandlerError::Rpc(RpcError::BrokenPromise(r)))?;
				h.proxy_request_encoded(method, encoded, track_promise)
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
						serialize,
						decode,
						decode_err,
						build_pipeline,
						resolve,
					),
					Err(reason) => {
						let build_box =
							build_pipeline.map(|b| Box::new(b) as Box<dyn FnOnce(PromiseCtx) -> P>);
						fail_with(RpcError::BrokenPromise(reason), build_box)
					}
				};
			}
			let encoded = match encode_for_peer(None, serialize) {
				Ok(e) => e,
				Err(e) => {
					let build_box =
						build_pipeline.map(|b| Box::new(b) as Box<dyn FnOnce(PromiseCtx) -> P>);
					return fail_with(e, build_box);
				}
			};
			let state = state.clone();
			let fut: BoxFuture<'static, Result<Encoded, HandlerError>> = Box::pin(async move {
				let h = state
					.wait()
					.await
					.map_err(|r| HandlerError::Rpc(RpcError::BrokenPromise(r)))?;
				h.proxy_request_encoded(method, encoded, track_promise)
					.await
			});
			make_local_promised(fut, decode, decode_err, build_pipeline, resolve)
		}
		CapInner::Broken(reason) => {
			let build_box = build_pipeline.map(|b| Box::new(b) as Box<dyn FnOnce(PromiseCtx) -> P>);
			fail_with(RpcError::BrokenPromise(reason.clone()), build_box)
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
				anchor.commit_failed("request cancelled".to_owned());
			}
		}
	}
}

enum PromisedState<T, E> {
	Ready(Option<Result<T, E>>),
	Remote {
		rx: oneshot::Receiver<UnaryOutcome>,
		guard: DynCancelGuard,
		decode: fn(&mut DecodeInput) -> pds::Result<T>,
		decode_err: fn(u32, String, String, Bytes) -> E,
		resolve: Option<fn(&T, &mut PromiseResolver)>,
	},
	Local {
		fut: BoxFuture<'static, Result<Encoded, HandlerError>>,
		decode: fn(&mut DecodeInput) -> pds::Result<T>,
		decode_err: fn(u32, String, String, Bytes) -> E,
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

/// Eager RPC call future supporting direct Cap'n Proto–style promise pipelining via [`Deref`].
///
/// For non-capability-returning methods on `interface::Client`, `P = ()` (zero-sized) and
/// no promise tracking or extra allocations occur.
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
	/// Explicitly cancel the in-flight request (even if pipelined dependents exist).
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
						anchor.commit_failed("request cancelled".to_owned());
					}
				}
			}
			PromisedState::Local { anchor, .. } => {
				if let Some(anchor) = anchor.take() {
					anchor.commit_failed("request cancelled".to_owned());
				}
			}
			PromisedState::LocalEager { anchor, abort, .. } => {
				abort.abort();
				anchor.commit_failed("request cancelled".to_owned());
			}
			_ => {}
		}
		self.state = PromisedState::Done;
	}
}

impl<T: Send + 'static, E: Send + 'static, P> Drop for Promised<T, E, P> {
	fn drop(&mut self) {
		// Drop our own pipeline handles FIRST so `Arc::strong_count(&anchor)` accurately
		// reflects whether external pipelined handles or dependent calls still exist.
		unsafe {
			ManuallyDrop::drop(&mut self.pipeline);
		}
		let state = std::mem::replace(&mut self.state, PromisedState::Done);
		match state {
			PromisedState::Remote {
				mut rx,
				mut guard,
				decode,
				resolve,
				..
			} if !guard.defused => {
				if let Some(anchor) = guard.anchor.take() {
					if (Arc::strong_count(&anchor) > 1 || anchor.was_pipelined())
						&& let Ok(rt) = tokio::runtime::Handle::try_current()
					{
						// External pipelined handles/calls depend (or depended) on this promise!
						// Keep the request alive, decode capabilities on completion to
						// upgrade live handles and release un-awaited capabilities.
						guard.defused = true;
						let peer = guard.peer.clone();
						let pumps = std::mem::take(&mut guard.pumps);
						let upstream = guard._upstream.take();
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
											// Dropping `val` now releases any capabilities that
											// were not cloned by live pipelined handles!
											drop(val);
										}
										Err(e) => {
											anchor.commit_failed(format!("decode error: {e}"));
										}
									}
								}
								Ok(UnaryOutcome::Thrown { message, .. }) => {
									anchor.commit_failed(message);
								}
								Ok(UnaryOutcome::Failed(e)) => {
									anchor.commit_failed(e.to_string());
								}
								Err(_) => {
									anchor.commit_failed("peer disconnected".to_owned());
								}
							}
						});
						return;
					}
					// If the response already arrived before drop, decode and drop it immediately
					// so exported capabilities in the response are cleanly released.
					if let Ok(UnaryOutcome::Ok(body)) = rx.try_recv() {
						guard.defuse();
						let _ = DecodeContext::peer(guard.peer.clone()).decode(&body, decode);
						anchor.commit_failed("request dropped".to_owned());
						return;
					}
					// Put anchor back so `DynCancelGuard::drop` cancels and fails it.
					guard.anchor = Some(anchor);
				}
				drop(guard);
			}
			PromisedState::Local {
				fut,
				decode,
				anchor: Some(anchor),
				resolve,
				..
			} if Arc::strong_count(&anchor) > 1 || anchor.was_pipelined() => {
				if let Ok(rt) = tokio::runtime::Handle::try_current() {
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
										anchor.commit_failed(format!("decode error: {e}"));
									}
								}
							}
							Err(e) => {
								anchor.commit_failed(format!("{e:?}"));
							}
						}
					});
				} else {
					anchor.commit_failed("request cancelled".to_owned());
				}
			}
			PromisedState::Local {
				anchor: Some(anchor),
				..
			} => {
				anchor.commit_failed("request cancelled".to_owned());
			}
			PromisedState::LocalEager { anchor, abort, .. }
				if Arc::strong_count(&anchor) <= 2 && !anchor.was_pipelined() =>
			{
				// Only `self` and the spawned task hold `anchor`; nobody pipelined on it.
				abort.abort();
				anchor.commit_failed("request cancelled".to_owned());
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
					let decode = *decode;
					let decode_err = *decode_err;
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
										anchor.commit_failed(format!("decode error: {e}"));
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
								anchor.commit_failed(message.clone());
							}
							Err(decode_err(id, name, message, body))
						}
						Ok(UnaryOutcome::Failed(e)) => {
							if let Some(anchor) = anchor {
								anchor.commit_failed(e.to_string());
							}
							Err(e.into())
						}
						Err(_) => {
							if let Some(anchor) = anchor {
								anchor.commit_failed("peer disconnected".to_owned());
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
					let decode = *decode;
					let decode_err = *decode_err;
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

	use tracing::warn;

	use super::{AnchorState, CapHandle, CapId, CapInner, ProxyCapServer};
	use crate::context::{DecodeBacking, DecodeMode, EncodeSink};
	use crate::generated::{CapRef, PromiseRef, cap_ref};
	use crate::pds::{Error, Output, Result};

	pub fn serialize<S: EncodeSink>(handle: &CapHandle, output: &mut Output<S>) -> Result<()> {
		let context = output.sink_mut().encode_context();
		if let Some(idx) = context.push_local_cap(handle.clone()) {
			return cap_ref::serialize(&CapRef::SenderHosted(CapId(idx)), output);
		}
		let Some(peer) = context.encode_peer().cloned() else {
			warn!("Capability can only be serialized inside a bifrostlink message");
			return Err(Error::InvalidValue);
		};
		serialize_to_peer(handle, &peer, output)
	}

	fn serialize_to_peer<S: EncodeSink>(
		handle: &CapHandle,
		peer: &Arc<dyn crate::peer::DynPeer>,
		output: &mut Output<S>,
	) -> Result<()> {
		match handle.0.as_ref() {
			CapInner::Local { server, concrete } => {
				let id = peer
					.export_cap(server.clone(), concrete.clone())
					.map_err(|_| Error::InvalidValue)?;
				cap_ref::serialize(&CapRef::SenderHosted(id), output)
			}
			CapInner::Remote {
				peer: cap_peer, id, ..
			} => {
				if cap_peer.rpc_id() == peer.rpc_id() && cap_peer.peer_bytes() == peer.peer_bytes()
				{
					cap_ref::serialize(&CapRef::ReceiverHosted(*id), output)
				} else {
					let proxy: Arc<dyn super::DynCapServer> =
						Arc::new(ProxyCapServer(handle.clone()));
					let concrete: Arc<dyn Any + Send + Sync> = Arc::new(());
					let new_id = peer
						.export_cap(proxy, concrete)
						.map_err(|_| Error::InvalidValue)?;
					cap_ref::serialize(&CapRef::SenderHosted(new_id), output)
				}
			}
			CapInner::Promised {
				peer: cap_peer,
				anchor,
				path,
				resolved,
			} => {
				if let Some(Ok(h)) = resolved.get() {
					return serialize_to_peer(h, peer, output);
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
							);
						}
						AnchorState::Resolved { caps, .. } => {
							if let Some(h) = caps.get(path).cloned() {
								drop(st);
								return serialize_to_peer(&h, peer, output);
							}
						}
						AnchorState::Failed { .. } => {}
					}
				}
				let proxy: Arc<dyn super::DynCapServer> = Arc::new(ProxyCapServer(handle.clone()));
				let concrete: Arc<dyn Any + Send + Sync> = Arc::new(());
				let new_id = peer
					.export_cap(proxy, concrete)
					.map_err(|_| Error::InvalidValue)?;
				cap_ref::serialize(&CapRef::SenderHosted(new_id), output)
			}
			CapInner::IncomingPromise { state } => {
				if let Some(Ok(h)) = state.try_get() {
					return serialize_to_peer(&h, peer, output);
				}
				let proxy: Arc<dyn super::DynCapServer> = Arc::new(ProxyCapServer(handle.clone()));
				let concrete: Arc<dyn Any + Send + Sync> = Arc::new(());
				let new_id = peer
					.export_cap(proxy, concrete)
					.map_err(|_| Error::InvalidValue)?;
				cap_ref::serialize(&CapRef::SenderHosted(new_id), output)
			}
			CapInner::Broken(_) => {
				let proxy: Arc<dyn super::DynCapServer> = Arc::new(ProxyCapServer(handle.clone()));
				let concrete: Arc<dyn Any + Send + Sync> = Arc::new(());
				let new_id = peer
					.export_cap(proxy, concrete)
					.map_err(|_| Error::InvalidValue)?;
				cap_ref::serialize(&CapRef::SenderHosted(new_id), output)
			}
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
						caps.get(idx.0 as usize).cloned().ok_or(Error::InvalidValue)
					}
					_ => Err(Error::InvalidValue),
				};
			}
			DecodeMode::Peer(peer) => peer.clone(),
		};
		Ok(match wire {
			CapRef::SenderHosted(id) => CapHandle::remote(peer, id),
			CapRef::ReceiverHosted(id) => peer
				.resolve_receiver_hosted(id)
				.unwrap_or_else(|| CapHandle::broken("unknown receiver-hosted capability")),
			CapRef::Promise(pref) => peer.resolve_incoming_promise(pref.rid, pref.path),
		})
	}

	pub fn size_of(handle: &CapHandle) -> usize {
		match handle.0.as_ref() {
			CapInner::Remote { id, .. } => cap_ref::size_of(&CapRef::ReceiverHosted(*id)),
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

	use crate::ResponseSink;
	use crate::testing::TestConfig;
	use crate::testing::generated::test::{Counter, CounterPair, IoFailed, counter, factory};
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

		async fn add_stream(
			&self,
			count: u64,
			sink: ResponseSink<u64>,
		) -> Result<(), counter::Error> {
			for _ in 0..count {
				let v = self.value.fetch_add(1, Ordering::SeqCst) + 1;
				if sink.send(v).await.is_err() {
					return Ok(());
				}
			}
			Ok(())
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
				counter::Error::Rpc(r) => factory::Error::Rpc(r),
			})?;
			let vb = b.get().await.map_err(|e| match e {
				counter::Error::Denied(d) => factory::Error::Denied(d),
				counter::Error::IoFailed(i) => factory::Error::IoFailed(i),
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
				counter::Error::Rpc(r) => factory::Error::Rpc(r),
			})
		}

		async fn stream_counters(
			&self,
			_from: u32,
			count: u64,
			sink: ResponseSink<Counter>,
		) -> Result<(), factory::Error> {
			for i in 0..count {
				let c = Counter::new(MyCounter::new(i * 10, self.drops.clone()));
				if sink.send(c).await.is_err() {
					return Ok(());
				}
			}
			Ok(())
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
		assert_eq!(r1 + r2, 15 + 22);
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

		// Reconnecting after disconnect: server already dropped the cap => UnknownCapability!
		link(&a, &b);
		let err = c.get().await.unwrap_err();
		assert!(matches!(
			err,
			counter::Error::Rpc(RpcError::UnknownCapability)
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
				_sink: ResponseSink<Counter>,
			) -> Result<(), factory::Error> {
				Ok(())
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

		// 5. Upstream failure -> BrokenPromise (1-hop and multi-hop)
		let err1 = client.create(0, true).inc(1).await.unwrap_err();
		assert!(matches!(
			err1,
			counter::Error::Rpc(RpcError::BrokenPromise(_))
		));
		let err2 = client.create(0, true).fork().inc(1).await.unwrap_err();
		assert!(matches!(
			err2,
			counter::Error::Rpc(RpcError::BrokenPromise(_))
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
