use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::Stream as FuturesStream;
use futures::future::BoxFuture;

use crate::cap::CapHandle;
use crate::context::{DecodeInput, EncodeOutput};
use crate::error::{RpcError, wire_error_into_typed};
use crate::generated::{RpcFailure, WireError};
use crate::pds;
use crate::peer::DynPeer;
use crate::stream::{Stream, StreamPoll};

/// Internal waiter for reconnect/resync events on either a `Remote` (service) or `CapHandle` (interface).
#[doc(hidden)]
#[derive(Clone)]
pub struct ReconnectWaiter(WaiterKind);

#[derive(Clone)]
enum WaiterKind {
	Peer(Arc<dyn DynPeer>),
	Cap(CapHandle),
}

impl ReconnectWaiter {
	pub(crate) fn peer(peer: Arc<dyn DynPeer>) -> Self {
		Self(WaiterKind::Peer(peer))
	}

	pub(crate) fn cap(handle: CapHandle) -> Self {
		Self(WaiterKind::Cap(handle))
	}

	pub(crate) async fn wait_ready(&self) -> Result<(), WireError> {
		match &self.0 {
			WaiterKind::Peer(peer) => peer
				.wait_for_connection()
				.await
				.map_err(|_| WireError::Failure(RpcFailure::Internal("rpc stopped".to_owned()))),
			WaiterKind::Cap(handle) => handle.wait_resumed().await,
		}
	}
}

/// Optional cursor wire helpers used by generated cursor-resumable stream methods.
#[doc(hidden)]
pub fn encode_opt_cursor<C>(
	cursor: Option<&C>,
	output: &mut EncodeOutput,
	encode: impl FnOnce(&C, &mut EncodeOutput) -> pds::LinkResult<()>,
) -> pds::LinkResult<()> {
	match cursor {
		None => crate::generated::u8::serialize(&0u8, output).map_err(Into::into),
		Some(c) => {
			crate::generated::u8::serialize(&1u8, output)?;
			encode(c, output)
		}
	}
}

#[doc(hidden)]
pub fn decode_opt_cursor<C>(
	input: &mut DecodeInput,
	decode: impl FnOnce(&mut DecodeInput) -> pds::LinkResult<C>,
) -> pds::LinkResult<Option<C>> {
	let tag = crate::generated::u8::deserialize(input)?;
	match tag {
		0 => Ok(None),
		1 => Ok(Some(decode(input)?)),
		_ => Err(pds::LinkError::from(crate::pds::InvalidCursorTag {})),
	}
}

#[doc(hidden)]
pub fn decode_cursor<C>(
	bytes: &Bytes,
	decode: impl FnOnce(&mut DecodeInput) -> pds::LinkResult<C>,
) -> pds::LinkResult<C> {
	crate::context::DecodeContext::local(&[]).decode(bytes, decode)
}

// ---------------------------------------------------------------------------
// `ResumableStream<T, C, E>` (cursor-resumable `iterator(resume: C) => T`)
// ---------------------------------------------------------------------------

type CursorOpenFn<T, C, E> = Box<dyn Fn(Option<&C>, u32) -> Stream<(C, T), E> + Send>;
type CursorDecodeFn<C> = fn(&Bytes) -> pds::LinkResult<C>;
type ResyncCallback = Box<dyn FnMut() + Send>;

/// Auto-resuming cursor stream generated for `=> iterator(resume: C) => T`.
///
/// Tracks `last_cursor` on every yielded item (and `StreamCheckpoint(cursor)` bookmark).
/// On `RpcError::Disconnected` or `RpcError::Lagged`, waits for reconnect / `CapSync`,
/// invokes the optional `on_resync` hook, and re-opens the stream from `after: last_cursor`.
/// Permanent errors (`RpcError::Expired`, `RpcError::Revoked`, or declared typed errors)
/// terminate immediately without retrying.
pub struct ResumableStream<T: Send + 'static, C: Send + 'static, E: From<RpcError> + Send + 'static = RpcError>
{
	waiter: ReconnectWaiter,
	window: u32,
	open: CursorOpenFn<T, C, E>,
	decode_cursor: CursorDecodeFn<C>,
	decode_err: Option<fn(u32, String, String, Bytes) -> E>,
	current: Option<Stream<(C, T), E>>,
	last_cursor: Option<C>,
	peeked: Option<T>,
	on_resync: Option<ResyncCallback>,
	is_ready: bool,
	done: bool,
}

impl<T: Send + 'static, C: Send + 'static, E: From<RpcError> + Send + 'static> fmt::Debug for ResumableStream<T, C, E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("ResumableStream").finish_non_exhaustive()
	}
}

impl<T, C, E> ResumableStream<T, C, E>
where
	T: Send + 'static,
	C: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	#[doc(hidden)]
	pub fn __new(
		waiter: ReconnectWaiter,
		window: u32,
		open: impl Fn(Option<&C>, u32) -> Stream<(C, T), E> + Send + 'static,
		decode_cursor: CursorDecodeFn<C>,
		decode_err: fn(u32, String, String, Bytes) -> E,
	) -> Self {
		Self {
			waiter,
			window: window.max(1),
			open: Box::new(open),
			decode_cursor,
			decode_err: Some(decode_err),
			current: None,
			last_cursor: None,
			peeked: None,
			on_resync: None,
			is_ready: false,
			done: false,
		}
	}

	/// Start resuming strictly after `cursor` (exclusive-after semantics).
	pub fn after(mut self, cursor: C) -> Self {
		self.last_cursor = Some(cursor);
		self
	}

	/// Override the per-stream credit window.
	pub fn with_window(mut self, window: u32) -> Self {
		self.window = window.max(1);
		self
	}

	/// Register an out-of-band callback invoked whenever the stream reconnects or recovers from lag.
	pub fn on_resync(mut self, cb: impl FnMut() + Send + 'static) -> Self {
		self.on_resync = Some(Box::new(cb));
		self
	}

	/// Returns the most recently observed cursor (from yielded items or checkpoints).
	pub fn last_cursor(&self) -> Option<&C> {
		self.last_cursor.as_ref()
	}

	/// Cancel the active underlying stream and stop resuming.
	pub fn cancel(&mut self) {
		self.done = true;
		self.peeked = None;
		if let Some(mut s) = self.current.take() {
			s.cancel();
		}
	}

	fn ensure_open(&mut self) {
		if self.current.is_none() && !self.done {
			let s = (self.open)(self.last_cursor.as_ref(), self.window);
			self.current = Some(s);
		}
	}

	async fn reconnect_and_reopen(&mut self, wait_link: bool) -> Result<(), E> {
		self.current = None;
		if wait_link {
			if let Err(wire_err) = self.waiter.wait_ready().await {
				self.done = true;
				let err = match self.decode_err {
					Some(f) => wire_error_into_typed(wire_err, f),
					None => crate::error::wire_error_to_rpc_error(&wire_err).into(),
				};
				return Err(err);
			}
		}
		if let Some(cb) = &mut self.on_resync {
			cb();
		}
		self.current = Some((self.open)(self.last_cursor.as_ref(), self.window));
		Ok(())
	}

	/// Wait until the stream is ready (checkpoint, first item, or clean end).
	/// If an item arrives, it is buffered so the next call to [`ResumableStream::next`] yields it.
	pub async fn ready(&mut self) -> Result<(), E> {
		if self.is_ready || self.done {
			return Ok(());
		}
		loop {
			self.ensure_open();
			let Some(stream) = self.current.as_mut() else {
				return Ok(());
			};
			match stream.next_or_checkpoint().await {
				StreamPoll::Item((cursor, item)) => {
					self.last_cursor = Some(cursor);
					self.peeked = Some(item);
					self.is_ready = true;
					return Ok(());
				}
				StreamPoll::Checkpoint(bytes) => {
					if !bytes.is_empty()
						&& let Ok(cursor) = (self.decode_cursor)(&bytes)
					{
						self.last_cursor = Some(cursor);
					}
					self.is_ready = true;
					return Ok(());
				}
				StreamPoll::End => {
					self.is_ready = true;
					self.done = true;
					self.current = None;
					return Ok(());
				}
				StreamPoll::Disconnected => {
					self.reconnect_and_reopen(true).await?;
				}
				StreamPoll::Lagged => {
					self.reconnect_and_reopen(false).await?;
				}
				StreamPoll::Err(e) => {
					self.is_ready = true;
					self.done = true;
					self.current = None;
					return Err(e);
				}
			}
		}
	}

	/// Receive the next item, transparently resuming across disconnects and lag.
	pub async fn next(&mut self) -> Option<Result<T, E>> {
		if let Some(item) = self.peeked.take() {
			return Some(Ok(item));
		}
		if self.done {
			return None;
		}
		loop {
			self.ensure_open();
			let stream = self.current.as_mut()?;
			match stream.next_or_checkpoint().await {
				StreamPoll::Item((cursor, item)) => {
					self.last_cursor = Some(cursor);
					self.is_ready = true;
					return Some(Ok(item));
				}
				StreamPoll::Checkpoint(bytes) => {
					if !bytes.is_empty()
						&& let Ok(cursor) = (self.decode_cursor)(&bytes)
					{
						self.last_cursor = Some(cursor);
					}
					self.is_ready = true;
					continue;
				}
				StreamPoll::End => {
					self.is_ready = true;
					self.done = true;
					self.current = None;
					return None;
				}
				StreamPoll::Disconnected => {
					if let Err(e) = self.reconnect_and_reopen(true).await {
						return Some(Err(e));
					}
				}
				StreamPoll::Lagged => {
					if let Err(e) = self.reconnect_and_reopen(false).await {
						return Some(Err(e));
					}
				}
				StreamPoll::Err(e) => {
					self.is_ready = true;
					self.done = true;
					self.current = None;
					return Some(Err(e));
				}
			}
		}
	}
}

// ---------------------------------------------------------------------------
// `WatchStream<T, E>` (client facade for `=> watch => T` and `=> watch(resume) => T`)
// ---------------------------------------------------------------------------

type StatelessOpenFn<T, E> = Box<dyn Fn(u32) -> Stream<T, E> + Send>;

struct WatchResume<T: Send + 'static, E: From<RpcError> + Send + 'static> {
	waiter: ReconnectWaiter,
	window: u32,
	open: StatelessOpenFn<T, E>,
	decode_err: fn(u32, String, String, Bytes) -> E,
	on_resync: Option<ResyncCallback>,
}

/// Client-side live value stream generated for `=> watch => T` and `=> watch(resume) => T`.
///
/// Always tracks the latest value in [`WatchStream::current`], supports [`WatchStream::ready`],
/// [`WatchStream::changed`], [`WatchStream::next`], and [`WatchStream::drive`].
pub struct WatchStream<T: Send + 'static, E: From<RpcError> + Send + 'static = RpcError>
{
	stream: Option<Stream<T, E>>,
	resume: Option<WatchResume<T, E>>,
	current: Option<T>,
	done: bool,
}

impl<T: Send + 'static, E: From<RpcError> + Send + 'static> fmt::Debug for WatchStream<T, E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("WatchStream").finish_non_exhaustive()
	}
}

impl<T, E> WatchStream<T, E>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	#[doc(hidden)]
	pub fn __from_stream(stream: Stream<T, E>) -> Self {
		Self {
			stream: Some(stream),
			resume: None,
			current: None,
			done: false,
		}
	}

	#[doc(hidden)]
	pub fn __resumable(
		waiter: ReconnectWaiter,
		window: u32,
		open: impl Fn(u32) -> Stream<T, E> + Send + 'static,
		decode_err: fn(u32, String, String, Bytes) -> E,
	) -> Self {
		let window = window.max(1);
		let stream = open(window);
		Self {
			stream: Some(stream),
			resume: Some(WatchResume {
				waiter,
				window,
				open: Box::new(open),
				decode_err,
				on_resync: None,
			}),
			current: None,
			done: false,
		}
	}

	/// Register a callback invoked whenever a resumable watch reconnects.
	pub fn on_resync(mut self, cb: impl FnMut() + Send + 'static) -> Self {
		if let Some(r) = &mut self.resume {
			r.on_resync = Some(Box::new(cb));
		}
		self
	}

	/// Most recently received value, if any.
	pub fn current(&self) -> Option<&T> {
		self.current.as_ref()
	}

	/// Cancel the watch stream and stop resuming.
	pub fn cancel(&mut self) {
		self.done = true;
		if let Some(mut s) = self.stream.take() {
			s.cancel();
		}
	}

	/// Wait until at least one value has been received (or return immediately if already populated).
	pub async fn ready(&mut self) -> Result<Option<&T>, E> {
		if self.current.is_some() {
			return Ok(self.current.as_ref());
		}
		match self.changed().await {
			Some(Ok(())) => Ok(self.current.as_ref()),
			Some(Err(e)) => Err(e),
			None => Ok(None),
		}
	}

	/// Wait for the next value update, updating [`WatchStream::current`] in place.
	pub async fn changed(&mut self) -> Option<Result<(), E>> {
		if self.done {
			return None;
		}
		loop {
			let Some(stream) = self.stream.as_mut() else {
				self.done = true;
				return None;
			};
			match stream.next_or_checkpoint().await {
				StreamPoll::Item(val) => {
					self.current = Some(val);
					return Some(Ok(()));
				}
				StreamPoll::Checkpoint(_) => continue,
				StreamPoll::End => {
					self.done = true;
					self.stream = None;
					return None;
				}
				StreamPoll::Disconnected => {
					if let Some(res) = &mut self.resume {
						self.stream = None;
						if let Err(wire_err) = res.waiter.wait_ready().await {
							self.done = true;
							return Some(Err(wire_error_into_typed(wire_err, res.decode_err)));
						}
						if let Some(cb) = &mut res.on_resync {
							cb();
						}
						self.stream = Some((res.open)(res.window));
					} else {
						self.done = true;
						self.stream = None;
						return Some(Err(RpcError::Disconnected.into()));
					}
				}
				StreamPoll::Lagged => {
					if let Some(res) = &mut self.resume {
						self.stream = None;
						if let Some(cb) = &mut res.on_resync {
							cb();
						}
						self.stream = Some((res.open)(res.window));
					} else {
						self.done = true;
						self.stream = None;
						return Some(Err(RpcError::Lagged.into()));
					}
				}
				StreamPoll::Err(e) => {
					self.done = true;
					self.stream = None;
					return Some(Err(e));
				}
			}
		}
	}

	/// Yield each value by clone (also updating [`WatchStream::current`]).
	pub async fn next(&mut self) -> Option<Result<T, E>>
	where
		T: Clone,
	{
		match self.changed().await {
			Some(Ok(())) => self.current.clone().map(Ok),
			Some(Err(e)) => Some(Err(e)),
			None => None,
		}
	}

	/// Drive a callback (or MobX / watch-channel updater) with every received value until completion.
	pub async fn drive(&mut self, mut on_value: impl FnMut(&T)) -> Result<(), E> {
		while let Some(res) = self.changed().await {
			res?;
			if let Some(val) = &self.current {
				on_value(val);
			}
		}
		Ok(())
	}
}

/// Helper adapter to turn a `ResumableStream` into a boxed `futures::Stream`.
impl<T, C, E> ResumableStream<T, C, E>
where
	T: Send + 'static,
	C: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	pub fn into_stream(self) -> Pin<Box<dyn FuturesStream<Item = Result<T, E>> + Send>> {
		Box::pin(futures::stream::unfold(self, |mut s| async move {
			s.next().await.map(|item| (item, s))
		}))
	}
}

// Keep unused imports clean if needed.
#[allow(dead_code)]
fn _assert_box_future(_: BoxFuture<'static, ()>, _: &mut Context<'_>) -> Poll<()> {
	Poll::Ready(())
}
