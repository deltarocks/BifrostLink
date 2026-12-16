use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::Stream;
use futures::future::BoxFuture;
use futures::stream::StreamExt;
use tokio::sync::Notify;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::task::AbortHandle;

use crate::cap::PromiseAnchor;
use crate::error::{RpcError, StreamClosed, TrySendError};
use crate::packet::RequestId;
use crate::peer::DynPeer;
use crate::resource;
use crate::{Config, decode_body, pds};

/// Default per-stream item credit window.
pub const DEFAULT_STREAM_WINDOW: u32 = 32;

struct CreditState {
	credits: u32,
	closed: bool,
}

pub(crate) struct StreamCredits {
	state: Mutex<CreditState>,
	notify: Notify,
}

impl StreamCredits {
	pub(crate) fn new(initial: u32) -> Self {
		Self {
			state: Mutex::new(CreditState {
				credits: initial,
				closed: false,
			}),
			notify: Notify::new(),
		}
	}

	pub(crate) fn grant(&self, credits: u32) {
		if credits == 0 {
			return;
		}
		{
			let mut st = self.state.lock().expect("not poisoned");
			if st.closed {
				return;
			}
			st.credits = st.credits.saturating_add(credits);
		}
		self.notify.notify_waiters();
	}

	pub(crate) fn close(&self) {
		{
			let mut st = self.state.lock().expect("not poisoned");
			if st.closed {
				return;
			}
			st.closed = true;
		}
		self.notify.notify_waiters();
	}

	pub(crate) fn is_closed(&self) -> bool {
		self.state.lock().expect("not poisoned").closed
	}

	pub(crate) fn try_acquire(&self) -> Result<(), TryAcquireError> {
		let mut st = self.state.lock().expect("not poisoned");
		if st.closed {
			return Err(TryAcquireError::Closed);
		}
		if st.credits == 0 {
			return Err(TryAcquireError::Full);
		}
		st.credits -= 1;
		Ok(())
	}

	pub(crate) async fn acquire(&self) -> Result<(), StreamClosed> {
		loop {
			let notified = self.notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			{
				let mut st = self.state.lock().expect("not poisoned");
				if st.closed {
					return Err(StreamClosed);
				}
				if st.credits > 0 {
					st.credits -= 1;
					return Ok(());
				}
			}
			notified.await;
		}
	}

	pub(crate) async fn closed(&self) {
		loop {
			let notified = self.notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			if self.state.lock().expect("not poisoned").closed {
				return;
			}
			notified.await;
		}
	}
}

pub(crate) enum TryAcquireError {
	Full,
	Closed,
}

pub(crate) trait RawSinkErased: Send + Sync {
	fn try_send_item(
		&self,
		serialize: &mut dyn FnMut(&mut pds::Output) -> pds::Result<()>,
	) -> Result<(), TryAcquireError>;
	fn send_item(
		self: Arc<Self>,
		serialize: Box<dyn FnOnce(&mut pds::Output) -> pds::Result<()> + Send>,
	) -> BoxFuture<'static, Result<(), StreamClosed>>;
	fn send_raw_item(
		self: Arc<Self>,
		body: Vec<u8>,
	) -> BoxFuture<'static, Result<(), StreamClosed>>;
	fn is_closed(&self) -> bool;
	fn closed(self: Arc<Self>) -> BoxFuture<'static, ()>;
}

/// Internal raw sink handed to generated `Server` registration closures.
#[doc(hidden)]
pub struct RawSink<C: Config> {
	pub(crate) inner: Arc<dyn RawSinkErased>,
	pub(crate) _marker: std::marker::PhantomData<fn() -> C>,
}

/// Type-erased raw sink handed to generated `interface::Server` streaming handlers.
#[doc(hidden)]
pub struct DynRawSink {
	pub(crate) inner: Arc<dyn RawSinkErased>,
}

struct LocalRawSink {
	tx: UnboundedSender<StreamEvent>,
}

impl RawSinkErased for LocalRawSink {
	fn try_send_item(
		&self,
		serialize: &mut dyn FnMut(&mut pds::Output) -> pds::Result<()>,
	) -> Result<(), TryAcquireError> {
		if self.tx.is_closed() {
			return Err(TryAcquireError::Closed);
		}
		let mut output = pds::Output::new();
		let (res, _parked, _pumps, local_caps, _tokens) =
			resource::with_encode_local(|| serialize(&mut output));
		if res.is_err() {
			return Err(TryAcquireError::Closed);
		}
		self.tx
			.send(StreamEvent::LocalItem(
				Bytes::from(output.into_inner()),
				local_caps,
			))
			.map_err(|_| TryAcquireError::Closed)
	}

	fn send_item(
		self: Arc<Self>,
		serialize: Box<dyn FnOnce(&mut pds::Output) -> pds::Result<()> + Send>,
	) -> BoxFuture<'static, Result<(), StreamClosed>> {
		Box::pin(async move {
			if self.tx.is_closed() {
				return Err(StreamClosed);
			}
			let mut output = pds::Output::new();
			let (res, _parked, _pumps, local_caps, _tokens) =
				resource::with_encode_local(|| serialize(&mut output));
			if res.is_err() {
				return Err(StreamClosed);
			}
			self.tx
				.send(StreamEvent::LocalItem(
					Bytes::from(output.into_inner()),
					local_caps,
				))
				.map_err(|_| StreamClosed)
		})
	}

	fn send_raw_item(
		self: Arc<Self>,
		body: Vec<u8>,
	) -> BoxFuture<'static, Result<(), StreamClosed>> {
		Box::pin(async move {
			self.tx
				.send(StreamEvent::Item(Bytes::from(body)))
				.map_err(|_| StreamClosed)
		})
	}

	fn is_closed(&self) -> bool {
		self.tx.is_closed()
	}

	fn closed(self: Arc<Self>) -> BoxFuture<'static, ()> {
		Box::pin(async move {
			self.tx.closed().await;
		})
	}
}

impl DynRawSink {
	pub(crate) fn new(inner: Arc<dyn RawSinkErased>) -> Self {
		Self { inner }
	}

	pub(crate) fn local(tx: UnboundedSender<StreamEvent>) -> Self {
		Self {
			inner: Arc::new(LocalRawSink { tx }),
		}
	}

	pub(crate) fn send_raw_item(
		&self,
		body: Vec<u8>,
	) -> BoxFuture<'static, Result<(), StreamClosed>> {
		self.inner.clone().send_raw_item(body)
	}
}

/// Internal helper used by generated streaming service code to construct a [`ResponseSink`].
#[doc(hidden)]
pub fn into_response_sink<C: Config, T: Send + 'static>(
	raw: RawSink<C>,
	encode: impl Fn(&T, &mut pds::Output) -> pds::Result<()> + Send + Sync + 'static,
) -> ResponseSink<T> {
	ResponseSink {
		raw: raw.inner,
		encode: Arc::new(encode),
	}
}

/// Internal helper used by generated streaming interface code to construct a [`ResponseSink`].
#[doc(hidden)]
pub fn into_dyn_response_sink<T: Send + 'static>(
	raw: DynRawSink,
	encode: impl Fn(&T, &mut pds::Output) -> pds::Result<()> + Send + Sync + 'static,
) -> ResponseSink<T> {
	ResponseSink {
		raw: raw.inner,
		encode: Arc::new(encode),
	}
}

/// Server-side credit-controlled sink for streaming responses (`=> iterator => T`).
pub struct ResponseSink<T> {
	raw: Arc<dyn RawSinkErased>,
	encode: Arc<dyn Fn(&T, &mut pds::Output) -> pds::Result<()> + Send + Sync>,
}

impl<T> Clone for ResponseSink<T> {
	fn clone(&self) -> Self {
		Self {
			raw: self.raw.clone(),
			encode: self.encode.clone(),
		}
	}
}

impl<T> fmt::Debug for ResponseSink<T> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("ResponseSink").finish_non_exhaustive()
	}
}

impl<T: Send + 'static> ResponseSink<T> {
	/// Send an item to the caller, awaiting credit backpressure if the caller's window is full.
	///
	/// Returns `Err(StreamClosed)` if the caller cancelled the stream or disconnected.
	pub async fn send(&self, item: T) -> Result<(), StreamClosed> {
		let encode = self.encode.clone();
		self.raw
			.clone()
			.send_item(Box::new(move |output| encode(&item, output)))
			.await
	}

	/// Try to send an item immediately without waiting for credits.
	pub fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
		let encode = &self.encode;
		match self.raw.try_send_item(&mut |output| encode(&item, output)) {
			Ok(()) => Ok(()),
			Err(TryAcquireError::Full) => Err(TrySendError::Full(item)),
			Err(TryAcquireError::Closed) => Err(TrySendError::Closed(item)),
		}
	}

	/// Returns `true` if the caller has cancelled or disconnected.
	pub fn is_closed(&self) -> bool {
		self.raw.is_closed()
	}

	/// Resolves when the caller cancels the stream or disconnects.
	pub async fn closed(&self) {
		self.raw.clone().closed().await
	}
}

pub(crate) enum StreamEvent {
	Item(Bytes),
	LocalItem(Bytes, Vec<crate::cap::CapHandle>),
	End,
	Thrown {
		id: u32,
		name: String,
		message: String,
		body: Bytes,
	},
	Failed(RpcError),
}

struct StreamCancelGuard {
	peer: Option<Arc<dyn DynPeer>>,
	rid: RequestId,
	pumps: Vec<AbortHandle>,
	_upstream: Option<Arc<PromiseAnchor>>,
	armed: bool,
}

impl StreamCancelGuard {
	fn remote(
		peer: Arc<dyn DynPeer>,
		rid: RequestId,
		pumps: Vec<AbortHandle>,
		upstream: Option<Arc<PromiseAnchor>>,
	) -> Self {
		Self {
			peer: Some(peer),
			rid,
			pumps,
			_upstream: upstream,
			armed: true,
		}
	}

	fn local(task: AbortHandle) -> Self {
		Self {
			peer: None,
			rid: RequestId(0),
			pumps: vec![task],
			_upstream: None,
			armed: true,
		}
	}

	fn defuse(&mut self) {
		self.armed = false;
		if self.peer.is_some() {
			for p in self.pumps.drain(..) {
				p.abort();
			}
		} else {
			self.pumps.clear();
		}
	}

	fn cancel_now(&mut self) {
		if self.armed {
			self.armed = false;
			if let Some(peer) = &self.peer {
				peer.cancel_request(self.rid.clone());
			}
		}
		for p in self.pumps.drain(..) {
			p.abort();
		}
	}
}

impl Drop for StreamCancelGuard {
	fn drop(&mut self) {
		self.cancel_now();
	}
}

type DecodeItemFn<T> = Box<dyn Fn(&mut pds::Input<'_>) -> pds::Result<T> + Send + Sync>;
type DecodeErrFn<E> = Box<dyn FnOnce(u32, String, String, Bytes) -> E + Send>;

struct ActiveStream<T, E> {
	rx: UnboundedReceiver<StreamEvent>,
	decode: DecodeItemFn<T>,
	decode_err: Option<DecodeErrFn<E>>,
	peer: Option<Arc<dyn DynPeer>>,
	rid: RequestId,
	window: u32,
	consumed: u32,
	guard: StreamCancelGuard,
}

enum OutputState<T, E> {
	Active(ActiveStream<T, E>),
	ImmediateError(Option<E>),
	Done,
}

/// Client-side stream of response items returned by a streaming RPC method (`=> iterator => T`).
///
/// Dropping an unfinished `OutputStream` automatically cancels the remote stream and
/// cleans up any attached input streams.
pub struct OutputStream<T, E> {
	state: OutputState<T, E>,
}

impl<T, E> fmt::Debug for OutputStream<T, E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("OutputStream").finish_non_exhaustive()
	}
}

impl<T, E> OutputStream<T, E> {
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn active(
		rx: UnboundedReceiver<StreamEvent>,
		decode: DecodeItemFn<T>,
		decode_err: DecodeErrFn<E>,
		peer: Arc<dyn DynPeer>,
		rid: RequestId,
		window: u32,
		pumps: Vec<AbortHandle>,
		upstream: Option<Arc<PromiseAnchor>>,
	) -> Self {
		let guard = StreamCancelGuard::remote(peer.clone(), rid.clone(), pumps, upstream);
		Self {
			state: OutputState::Active(ActiveStream {
				rx,
				decode,
				decode_err: Some(decode_err),
				peer: Some(peer),
				rid,
				window: window.max(1),
				consumed: 0,
				guard,
			}),
		}
	}

	pub(crate) fn local(
		rx: UnboundedReceiver<StreamEvent>,
		decode: DecodeItemFn<T>,
		decode_err: DecodeErrFn<E>,
		task: AbortHandle,
	) -> Self {
		Self {
			state: OutputState::Active(ActiveStream {
				rx,
				decode,
				decode_err: Some(decode_err),
				peer: None,
				rid: RequestId(0),
				window: DEFAULT_STREAM_WINDOW,
				consumed: 0,
				guard: StreamCancelGuard::local(task),
			}),
		}
	}

	pub(crate) fn failed(err: E) -> Self {
		Self {
			state: OutputState::ImmediateError(Some(err)),
		}
	}

	/// Explicitly cancel the stream, notifying the server immediately.
	pub fn cancel(&mut self) {
		if let OutputState::Active(active) = &mut self.state {
			active.guard.cancel_now();
		}
		self.state = OutputState::Done;
	}
}

impl<T, E: From<RpcError>> OutputStream<T, E> {
	/// Await the next item from the stream.
	pub async fn next(&mut self) -> Option<Result<T, E>> {
		StreamExt::next(self).await
	}
}

impl<T, E> Unpin for OutputStream<T, E> {}

impl<T, E: From<RpcError>> Stream for OutputStream<T, E> {
	type Item = Result<T, E>;

	fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
		match &mut self.state {
			OutputState::Done => Poll::Ready(None),
			OutputState::ImmediateError(slot) => {
				let err = slot.take();
				self.state = OutputState::Done;
				Poll::Ready(err.map(Err))
			}
			OutputState::Active(active) => match active.rx.poll_recv(cx) {
				Poll::Pending => Poll::Pending,
				Poll::Ready(None) => {
					active.guard.defuse();
					self.state = OutputState::Done;
					Poll::Ready(Some(Err(RpcError::Disconnected.into())))
				}
				Poll::Ready(Some(StreamEvent::End)) => {
					active.guard.defuse();
					self.state = OutputState::Done;
					Poll::Ready(None)
				}
				Poll::Ready(Some(StreamEvent::Failed(err))) => {
					active.guard.defuse();
					self.state = OutputState::Done;
					Poll::Ready(Some(Err(err.into())))
				}
				Poll::Ready(Some(StreamEvent::Thrown {
					id,
					name,
					message,
					body,
				})) => {
					active.guard.defuse();
					let decode_err = active.decode_err.take();
					self.state = OutputState::Done;
					let err = match decode_err {
						Some(f) => f(id, name, message, body),
						None => RpcError::UnknownError {
							id,
							name,
							message,
							body,
						}
						.into(),
					};
					Poll::Ready(Some(Err(err)))
				}
				Poll::Ready(Some(StreamEvent::Item(body))) => {
					let decoded = match &active.peer {
						Some(peer) => resource::with_decode(peer.clone(), || {
							decode_body(&body, |input| (active.decode)(input))
						}),
						None => resource::with_decode_local(&[], || {
							decode_body(&body, |input| (active.decode)(input))
						}),
					};
					match decoded {
						Ok(item) => {
							if let Some(peer) = &active.peer {
								active.consumed += 1;
								let threshold = (active.window / 2).max(1);
								if active.consumed >= threshold {
									let n = active.consumed;
									active.consumed = 0;
									peer.grant_stream_credit(active.rid.clone(), n);
								}
							}
							Poll::Ready(Some(Ok(item)))
						}
						Err(e) => {
							active.guard.cancel_now();
							self.state = OutputState::Done;
							Poll::Ready(Some(Err(RpcError::Decode(e).into())))
						}
					}
				}
				Poll::Ready(Some(StreamEvent::LocalItem(body, local_caps))) => {
					let decoded = resource::with_decode_local(&local_caps, || {
						decode_body(&body, |input| (active.decode)(input))
					});
					match decoded {
						Ok(item) => Poll::Ready(Some(Ok(item))),
						Err(e) => {
							active.guard.cancel_now();
							self.state = OutputState::Done;
							Poll::Ready(Some(Err(RpcError::Decode(e).into())))
						}
					}
				}
			},
		}
	}
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;
	use std::sync::atomic::{AtomicUsize, Ordering};
	use std::time::Duration;

	use tokio::sync::oneshot;
	use tokio::time::{sleep, timeout};

	use crate::testing::generated::test::{
		self, Denied, FutureError, IoFailed, NotFound, errors, streamer,
	};
	use crate::testing::{TestConfig, link, linked};
	use crate::{InputStream, ResponseSink, Rpc, RpcError, StreamError};

	const WAIT: Duration = Duration::from_secs(5);

	struct ErrorsServer;
	impl errors::Server<TestConfig> for ErrorsServer {
		async fn ok_or_service_err(
			&self,
			_from: u32,
			mode: u8,
		) -> Result<u64, errors::ok_or_service_err::Error> {
			match mode {
				0 => Ok(42),
				1 => {
					// Protocol error upcasts into service error via `?`
					let proto_err: test::Error = Denied {}.into();
					Err(proto_err)?
				}
				2 => Err(IoFailed {
					message: "disk full".into(),
				}
				.into()),
				_ => panic!("intentional handler panic"),
			}
		}

		async fn lookup(&self, _from: u32, key: u64) -> Result<u64, errors::lookup::Error> {
			match key {
				0 => Err(NotFound { key }.into()),
				1 => {
					// Protocol error upcasts directly into method error via `?`
					let proto_err: test::Error = Denied {}.into();
					Err(proto_err)?
				}
				2 => {
					// Service error upcasts into method error via `?`
					let svc_err: errors::Error = IoFailed {
						message: "boom".into(),
					}
					.into();
					Err(svc_err)?
				}
				k => Ok(k * 10),
			}
		}

		async fn unknown_err(&self, _from: u32) -> Result<u64, errors::unknown_err::Error> {
			Err(FutureError {
				detail: "v2 detail".into(),
			}
			.into())
		}
	}

	struct StreamerServer {
		sent_count: Arc<AtomicUsize>,
		cancelled: Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>>,
	}

	impl Default for StreamerServer {
		fn default() -> Self {
			Self {
				sent_count: Arc::new(AtomicUsize::new(0)),
				cancelled: Arc::new(std::sync::Mutex::new(None)),
			}
		}
	}

	impl streamer::Server<TestConfig> for StreamerServer {
		async fn range(
			&self,
			_from: u32,
			count: u64,
			fail_at: Option<u64>,
			sink: ResponseSink<u64>,
		) -> Result<(), streamer::range::Error> {
			for i in 0..count {
				if fail_at == Some(i) {
					return Err(NotFound { key: i }.into());
				}
				if sink.send(i).await.is_err() {
					if let Some(tx) = self.cancelled.lock().unwrap().take() {
						let _ = tx.send(());
					}
					return Ok(());
				}
				self.sent_count.fetch_add(1, Ordering::SeqCst);
			}
			Ok(())
		}

		async fn sum(
			&self,
			_from: u32,
			mut values: InputStream<u64>,
		) -> Result<u64, streamer::sum::Error> {
			let mut total = 0u64;
			while let Some(item) = values.next().await {
				let v = item.map_err(|e| IoFailed {
					message: e.to_string(),
				})?;
				total = total.wrapping_add(v);
			}
			Ok(total)
		}

		async fn echo_stream(
			&self,
			_from: u32,
			mut values: InputStream<u64>,
			sink: ResponseSink<u64>,
		) -> Result<(), streamer::echo_stream::Error> {
			while let Some(item) = values.next().await {
				let v = item.map_err(|e| IoFailed {
					message: e.to_string(),
				})?;
				if sink.send(v * 2).await.is_err() {
					return Ok(());
				}
			}
			Ok(())
		}

		async fn reject_early(
			&self,
			_from: u32,
			_values: InputStream<u64>,
		) -> Result<u64, streamer::reject_early::Error> {
			Err(NotFound { key: 404 }.into())
		}

		async fn labeled_stream(
			&self,
			_from: u32,
			label: String,
			count: u64,
		) -> Result<test::LabeledStream, streamer::labeled_stream::Error> {
			Ok(test::LabeledStream {
				label,
				values: InputStream::from_iter(0..count),
			})
		}

		async fn stream_of_streams(
			&self,
			_from: u32,
			groups: u64,
			per_group: u64,
			sink: ResponseSink<test::LabeledStream>,
		) -> Result<(), streamer::stream_of_streams::Error> {
			for g in 0..groups {
				let start = g * per_group;
				let item = test::LabeledStream {
					label: format!("group-{g}"),
					values: InputStream::from_iter(start..start + per_group),
				};
				if sink.send(item).await.is_err() {
					return Ok(());
				}
			}
			Ok(())
		}
	}

	#[tokio::test]
	async fn three_level_typed_errors_and_upcasts() {
		let (a, b) = linked();
		errors::Server::register_endpoints(ErrorsServer, &b);
		let client = errors::Client::new(a.remote(2));

		assert_eq!(
			timeout(WAIT, client.ok_or_service_err(0))
				.await
				.unwrap()
				.unwrap(),
			42
		);

		let err = timeout(WAIT, client.ok_or_service_err(1))
			.await
			.unwrap()
			.unwrap_err();
		assert!(matches!(err, errors::Error::Denied(Denied {})), "{err:?}");
		assert_eq!(err.to_string(), "access denied");

		let err = timeout(WAIT, client.ok_or_service_err(2))
			.await
			.unwrap()
			.unwrap_err();
		assert!(
			matches!(&err, errors::Error::IoFailed(IoFailed { message }) if message == "disk full"),
			"{err:?}"
		);
		assert_eq!(err.to_string(), "io failed: disk full");

		// Panic on server yields RpcError::Internal instead of hanging
		let err = timeout(WAIT, client.ok_or_service_err(9))
			.await
			.unwrap()
			.unwrap_err();
		assert!(
			matches!(&err, errors::Error::Rpc(RpcError::Internal(m)) if m.contains("panicked")),
			"{err:?}"
		);

		// Method-level throws(NotFound) plus inherited protocol & service errors
		let err = timeout(WAIT, client.lookup(0)).await.unwrap().unwrap_err();
		assert!(
			matches!(&err, errors::lookup::Error::NotFound(NotFound { key: 0 })),
			"{err:?}"
		);
		assert_eq!(err.to_string(), "not found: 0");

		let err = timeout(WAIT, client.lookup(1)).await.unwrap().unwrap_err();
		assert!(matches!(err, errors::lookup::Error::Denied(_)), "{err:?}");

		let err = timeout(WAIT, client.lookup(2)).await.unwrap().unwrap_err();
		assert!(matches!(err, errors::lookup::Error::IoFailed(_)), "{err:?}");

		assert_eq!(timeout(WAIT, client.lookup(5)).await.unwrap().unwrap(), 50);

		// UnknownError forward-compatibility: call `unknown_err` using a decoder that doesn't know FutureError
		let unknown_res: Result<u64, test::Error> = timeout(
			WAIT,
			a.remote(2).__request(
				errors::SERVICE_ID,
				errors::method::UNKNOWN_ERR,
				|_| Ok(()),
				|_| Ok(0),
				test::Error::__from_thrown,
			),
		)
		.await
		.unwrap();
		match unknown_res.unwrap_err() {
			test::Error::Rpc(RpcError::UnknownError {
				id,
				name,
				message,
				body,
			}) => {
				assert_eq!(id, FutureError::ERROR_ID);
				assert_eq!(name, FutureError::ERROR_NAME);
				assert!(message.contains("v2 detail"), "{message}");
				assert!(!body.is_empty());
			}
			other => panic!("expected UnknownError, got {other:?}"),
		}

		// UnknownMethod on a known service
		let unknown_method: Result<u64, test::Error> = timeout(
			WAIT,
			a.remote(2).__request(
				errors::SERVICE_ID,
				999,
				|_| Ok(()),
				|_| Ok(0),
				test::Error::__from_thrown,
			),
		)
		.await
		.unwrap();
		assert!(matches!(
			unknown_method.unwrap_err(),
			test::Error::Rpc(RpcError::UnknownMethod)
		));

		// NotStreaming when calling unary endpoint as stream
		let mut bad_stream = a.remote(2).__request_stream(
			errors::SERVICE_ID,
			errors::method::LOOKUP,
			|_| Ok(()),
			|_| Ok(0u64),
			test::Error::__from_thrown,
		);
		let first = timeout(WAIT, bad_stream.next()).await.unwrap().unwrap();
		assert!(matches!(
			first.unwrap_err(),
			test::Error::Rpc(RpcError::NotStreaming)
		));
	}

	#[tokio::test]
	async fn output_stream_multi_item_and_credit_backpressure() {
		let (a, b) = linked();
		let server = StreamerServer::default();
		let sent_count = server.sent_count.clone();
		streamer::Server::register_endpoints(server, &b);

		// 1. Larger than default window (32) -> exercises credit replenishment
		let client = streamer::Client::new(a.remote(2));
		let mut stream = client.range(120, None);
		let mut got = Vec::new();
		while let Some(item) = timeout(WAIT, stream.next()).await.unwrap() {
			got.push(item.expect("item"));
		}
		assert_eq!(got, (0..120u64).collect::<Vec<_>>());

		// 2. Small window (4): server pauses once window is exhausted until client reads
		sent_count.store(0, Ordering::SeqCst);
		let small = client.clone().with_stream_window(4);
		let mut stream = small.range(20, None);
		sleep(Duration::from_millis(50)).await;
		assert_eq!(
			sent_count.load(Ordering::SeqCst),
			4,
			"server should pause after exhausting 4 credits"
		);
		let mut got = Vec::new();
		while let Some(item) = timeout(WAIT, stream.next()).await.unwrap() {
			got.push(item.expect("item"));
		}
		assert_eq!(got, (0..20u64).collect::<Vec<_>>());
	}

	#[tokio::test]
	async fn output_stream_throws_mid_stream_and_on_cancel_and_disconnect() {
		let (a, b) = linked();
		let (cancel_tx, cancel_rx) = oneshot::channel();
		let server = StreamerServer {
			sent_count: Arc::new(AtomicUsize::new(0)),
			cancelled: Arc::new(std::sync::Mutex::new(Some(cancel_tx))),
		};
		streamer::Server::register_endpoints(server, &b);
		let client = streamer::Client::new(a.remote(2));

		// Mid-stream typed error after 3 items
		let mut stream = client.range(10, Some(3));
		assert_eq!(
			timeout(WAIT, stream.next())
				.await
				.unwrap()
				.unwrap()
				.unwrap(),
			0
		);
		assert_eq!(
			timeout(WAIT, stream.next())
				.await
				.unwrap()
				.unwrap()
				.unwrap(),
			1
		);
		assert_eq!(
			timeout(WAIT, stream.next())
				.await
				.unwrap()
				.unwrap()
				.unwrap(),
			2
		);
		let err = timeout(WAIT, stream.next())
			.await
			.unwrap()
			.unwrap()
			.unwrap_err();
		assert!(
			matches!(err, streamer::range::Error::NotFound(NotFound { key: 3 })),
			"{err:?}"
		);
		assert!(timeout(WAIT, stream.next()).await.unwrap().is_none());

		// Early drop cancels remote server
		let small = client.clone().with_stream_window(2);
		let mut stream = small.range(10_000, None);
		assert_eq!(
			timeout(WAIT, stream.next())
				.await
				.unwrap()
				.unwrap()
				.unwrap(),
			0
		);
		drop(stream);
		// Server either saw sink.send Err(StreamClosed) or task was aborted; let's verify another call still works
		let _ = timeout(Duration::from_millis(200), cancel_rx).await;

		// Disconnect mid-stream yields RpcError::Disconnected
		let mut stream = small.range(10_000, None);
		assert_eq!(
			timeout(WAIT, stream.next())
				.await
				.unwrap()
				.unwrap()
				.unwrap(),
			0
		);
		a.remove_direct(2);
		let mut saw_disconnected = false;
		while let Some(item) = timeout(WAIT, stream.next()).await.unwrap() {
			if let Err(streamer::range::Error::Rpc(RpcError::Disconnected)) = item {
				saw_disconnected = true;
				break;
			}
		}
		assert!(saw_disconnected, "expected Disconnected error after unlink");
	}

	#[tokio::test]
	async fn input_stream_and_bidirectional_streaming() {
		let (a, b) = linked();
		streamer::Server::register_endpoints(StreamerServer::default(), &b);
		let client = streamer::Client::new(a.remote(2));

		// 1. Finite iterator input stream
		let total = timeout(WAIT, client.sum(InputStream::from_iter(1..=100u64)))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(total, 5050);

		// 2. Empty input stream
		let total = timeout(WAIT, client.sum(InputStream::empty()))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(total, 0);

		// 3. Interactive channel + abort
		let (tx, rx) = InputStream::channel(4);
		let call = tokio::spawn({
			let client = client.clone();
			async move { client.sum(rx).await }
		});
		tx.send(10).await.unwrap();
		tx.send(20).await.unwrap();
		tx.abort("client gave up").await;
		let err = timeout(WAIT, call).await.unwrap().unwrap().unwrap_err();
		assert!(
			matches!(&err, streamer::Error::IoFailed(IoFailed { message }) if message.contains("client gave up")),
			"{err:?}"
		);

		// 4. Early server rejection without reading InputStream
		let (_tx, rx) = InputStream::channel(4);
		let err = timeout(WAIT, client.reject_early(rx))
			.await
			.unwrap()
			.unwrap_err();
		assert!(
			matches!(
				err,
				streamer::reject_early::Error::NotFound(NotFound { key: 404 })
			),
			"{err:?}"
		);

		// 5. Bidirectional streaming (lockstep send -> receive)
		let (tx, rx) = InputStream::channel(4);
		let mut out = client.echo_stream(rx);
		for i in 1..=10u64 {
			tx.send(i).await.unwrap();
			let echoed = timeout(WAIT, out.next()).await.unwrap().unwrap().unwrap();
			assert_eq!(echoed, i * 2);
		}
		drop(tx);
		assert!(timeout(WAIT, out.next()).await.unwrap().is_none());
	}

	#[tokio::test]
	async fn output_stream_crosses_two_hops() {
		let a = Rpc::<TestConfig>::new(1);
		let hub = Rpc::<TestConfig>::new(2);
		let b = Rpc::<TestConfig>::new(3);
		streamer::Server::register_endpoints(StreamerServer::default(), &b);
		link(&a, &hub);
		link(&hub, &b);
		timeout(WAIT, a.wait_for_connection_to(3))
			.await
			.unwrap()
			.ok()
			.unwrap();

		let client = streamer::Client::new(a.remote(3)).with_stream_window(4);
		let mut stream = client.range(50, None);
		let mut got = Vec::new();
		while let Some(item) = timeout(WAIT, stream.next()).await.unwrap() {
			got.push(item.expect("item"));
		}
		assert_eq!(got, (0..50u64).collect::<Vec<_>>());
	}

	#[tokio::test]
	async fn local_input_stream_abort_error_type() {
		let (tx, mut rx) = InputStream::<u64>::channel(2);
		tx.send(7).await.unwrap();
		tx.abort("stopped").await;
		assert_eq!(rx.next().await.unwrap().unwrap(), 7);
		assert!(matches!(
			rx.next().await.unwrap().unwrap_err(),
			StreamError::Aborted(ref s) if s == "stopped"
		));
	}

	#[tokio::test]
	async fn nested_response_iterators_work_in_unary_and_streaming_responses() {
		let (a, b) = linked();
		streamer::Server::register_endpoints(StreamerServer::default(), &b);
		let client = streamer::Client::new(a.remote(2));

		// 1. Nested iterator inside a unary response struct
		let mut labeled = timeout(WAIT, client.labeled_stream("hello".into(), 10))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(labeled.label, "hello");
		let mut got = Vec::new();
		while let Some(v) = timeout(WAIT, labeled.values.next()).await.unwrap() {
			got.push(v.unwrap());
		}
		assert_eq!(got, (0..10u64).collect::<Vec<_>>());

		// 2. Nested iterator inside items of a top-level streaming response
		let mut outer = client.stream_of_streams(3, 4);
		let mut groups = Vec::new();
		while let Some(item) = timeout(WAIT, outer.next()).await.unwrap() {
			let mut item = item.unwrap();
			let mut vals = Vec::new();
			while let Some(v) = timeout(WAIT, item.values.next()).await.unwrap() {
				vals.push(v.unwrap());
			}
			groups.push((item.label, vals));
		}
		assert_eq!(
			groups,
			vec![
				("group-0".to_owned(), vec![0, 1, 2, 3]),
				("group-1".to_owned(), vec![4, 5, 6, 7]),
				("group-2".to_owned(), vec![8, 9, 10, 11]),
			]
		);
	}
}
