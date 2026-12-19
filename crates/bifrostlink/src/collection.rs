use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::hash::Hash;
use std::sync::Arc;

use bytes::Bytes;

use crate::error::{PushResult, RpcError, StreamClosed, wire_error_into_typed};
use crate::resume::ReconnectWaiter;
use crate::stream::{ArcKey, CompactAction, DEFAULT_COMPACT_MAX, Stream, StreamPoll, StreamSink};

/// Default chunk size when sending large collection snapshots via `ResetStart`/`ResetChunk`/`ResetCommit`.
pub const COLLECTION_RESET_CHUNK_SIZE: usize = 256;

/// Wire-level item frame carried over a `collection(Key: K) => V` stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CollectionFrame<K, V> {
	/// Single-frame atomic snapshot (used for small collections).
	Snapshot(Vec<(K, V)>),
	/// Begin a chunked, credit-paced atomic reset.
	ResetStart,
	/// One chunk of entries belonging to an in-progress reset.
	ResetChunk(Vec<(K, V)>),
	/// Commit an in-progress chunked reset atomically.
	ResetCommit,
	/// Insert or update a single key.
	Upsert(K, V),
	/// Remove a single key.
	Remove(K),
}

/// Single key mutation delivered inside [`CollectionUpdate::Patch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CollectionOp<K, V> {
	Upsert { key: K, value: V },
	Remove { key: K },
}

/// High-level update emitted by [`CollectionStream`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CollectionUpdate<K, V> {
	/// Atomic replacement of the entire collection (from either `Snapshot` or buffered `ResetStart..ResetCommit`).
	Reset(Vec<(K, V)>),
	/// Incremental key upserts/removals.
	Patch(Vec<CollectionOp<K, V>>),
}

/// Backend-agnostic storage target for [`CollectionStream::drive`].
pub trait CollectionBackend<K, V> {
	fn reset(&mut self, entries: Vec<(K, V)>);
	fn patch(&mut self, ops: Vec<CollectionOp<K, V>>);
}

impl<K: Eq + Hash, V> CollectionBackend<K, V> for HashMap<K, V> {
	fn reset(&mut self, entries: Vec<(K, V)>) {
		self.clear();
		self.extend(entries);
	}

	fn patch(&mut self, ops: Vec<CollectionOp<K, V>>) {
		for op in ops {
			match op {
				CollectionOp::Upsert { key, value } => {
					self.insert(key, value);
				}
				CollectionOp::Remove { key } => {
					self.remove(&key);
				}
			}
		}
	}
}

impl<K: Ord, V> CollectionBackend<K, V> for BTreeMap<K, V> {
	fn reset(&mut self, entries: Vec<(K, V)>) {
		self.clear();
		self.extend(entries);
	}

	fn patch(&mut self, ops: Vec<CollectionOp<K, V>>) {
		for op in ops {
			match op {
				CollectionOp::Upsert { key, value } => {
					self.insert(key, value);
				}
				CollectionOp::Remove { key } => {
					self.remove(&key);
				}
			}
		}
	}
}

impl<K, V, E> Stream<CollectionFrame<K, V>, E>
where
	K: Eq + Hash + Clone + Send + Sync + 'static,
	V: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	#[doc(hidden)]
	pub fn __with_collection_compact(self, max_keys: usize) -> Self {
		let extractor = Arc::new(|frame: &CollectionFrame<K, V>| match frame {
			CollectionFrame::Upsert(k, _) | CollectionFrame::Remove(k) => {
				CompactAction::Keyed(ArcKey::new(k.clone()))
			}
			CollectionFrame::Snapshot(_) | CollectionFrame::ResetStart => CompactAction::ResetClear,
			CollectionFrame::ResetChunk(_) | CollectionFrame::ResetCommit => CompactAction::Ordered,
		});
		self.set_key_extractor(extractor, max_keys)
	}
}

/// Producer-side helper sink for `=> collection(Key: K) => V` endpoints.
pub struct CollectionSink<K: Send + 'static, V: Send + 'static, E: From<RpcError> + Send + 'static = RpcError>
{
	sink: StreamSink<CollectionFrame<K, V>, E>,
}

impl<K: Send + 'static, V: Send + 'static, E: From<RpcError> + Send + 'static> Clone for CollectionSink<K, V, E> {
	fn clone(&self) -> Self {
		Self {
			sink: self.sink.clone(),
		}
	}
}

impl<K: Send + 'static, V: Send + 'static, E: From<RpcError> + Send + 'static> fmt::Debug for CollectionSink<K, V, E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("CollectionSink").finish_non_exhaustive()
	}
}

impl<K, V, E> CollectionSink<K, V, E>
where
	K: Eq + Hash + Clone + Send + Sync + 'static,
	V: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	/// Create a `(Stream<CollectionFrame<K, V>, E>, CollectionSink<K, V, E>)` pair
	/// pre-configured with `CollectionFrame`-aware key compaction.
	pub fn channel() -> (Stream<CollectionFrame<K, V>, E>, Self) {
		let (stream, sink) = Stream::<CollectionFrame<K, V>, E>::channel();
		let stream = stream.__with_collection_compact(DEFAULT_COMPACT_MAX);
		(stream, Self { sink })
	}

	/// Send a full atomic snapshot, automatically chunking large collections
	/// (`> COLLECTION_RESET_CHUNK_SIZE`) via `ResetStart` / `ResetChunk` / `ResetCommit`.
	pub async fn send_snapshot(&self, mut entries: Vec<(K, V)>) -> Result<(), StreamClosed> {
		if entries.len() <= COLLECTION_RESET_CHUNK_SIZE {
			return self.sink.send(CollectionFrame::Snapshot(entries)).await;
		}
		self.sink.send(CollectionFrame::ResetStart).await?;
		while !entries.is_empty() {
			let split = entries.len().min(COLLECTION_RESET_CHUNK_SIZE);
			let rest = entries.split_off(split);
			let chunk = std::mem::replace(&mut entries, rest);
			self.sink.send(CollectionFrame::ResetChunk(chunk)).await?;
		}
		self.sink.send(CollectionFrame::ResetCommit).await
	}

	/// Non-blocking keyed upsert (compacted in-place under `Overflow::Compact`).
	pub fn upsert(&self, key: K, value: V) -> PushResult {
		self.sink.push(CollectionFrame::Upsert(key, value))
	}

	/// Non-blocking keyed remove (compacted in-place; cancels out a pending upsert for `key`).
	pub fn remove(&self, key: K) -> PushResult {
		self.sink.push(CollectionFrame::Remove(key))
	}

	/// Signal stream readiness without sending entries.
	pub fn ready(&self) {
		self.sink.ready();
	}

	/// End the collection stream cleanly.
	pub fn end(self) {
		self.sink.end();
	}

	/// Terminate the collection stream with a declared or RPC error.
	pub fn fail(self, error: E) {
		self.sink.fail(error);
	}

	pub fn is_closed(&self) -> bool {
		self.sink.is_closed()
	}

	pub async fn closed(&self) {
		self.sink.closed().await
	}
}

// ---------------------------------------------------------------------------
// `CollectionStream<K, V, E>` (client-side consumer)
// ---------------------------------------------------------------------------

type OpenCollectionFn<K, V, E> = Box<dyn Fn(u32) -> Stream<CollectionFrame<K, V>, E> + Send>;

struct CollectionResume<K: Send + 'static, V: Send + 'static, E: From<RpcError> + Send + 'static> {
	waiter: ReconnectWaiter,
	window: u32,
	open: OpenCollectionFn<K, V, E>,
	decode_err: fn(u32, String, String, Bytes) -> E,
	on_resync: Option<Box<dyn FnMut() + Send>>,
}

/// Client-side stream for `=> collection(Key: K) => V` and `=> collection(Key: K, resume) => V`.
///
/// Transparently buffers chunked resets (`ResetStart`..`ResetCommit`) into a single
/// atomic [`CollectionUpdate::Reset`], and (when `resume` is enabled) automatically
/// re-subscribes on `Disconnected` or `Lagged`.
pub struct CollectionStream<K: Send + 'static, V: Send + 'static, E: From<RpcError> + Send + 'static = RpcError>
{
	stream: Option<Stream<CollectionFrame<K, V>, E>>,
	resume: Option<CollectionResume<K, V, E>>,
	reset_buf: Option<Vec<(K, V)>>,
	peeked: Option<CollectionUpdate<K, V>>,
	done: bool,
}

impl<K: Send + 'static, V: Send + 'static, E: From<RpcError> + Send + 'static> fmt::Debug for CollectionStream<K, V, E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("CollectionStream").finish_non_exhaustive()
	}
}

impl<K, V, E> CollectionStream<K, V, E>
where
	K: Send + 'static,
	V: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	#[doc(hidden)]
	pub fn __from_stream(stream: Stream<CollectionFrame<K, V>, E>) -> Self {
		Self {
			stream: Some(stream),
			resume: None,
			reset_buf: None,
			peeked: None,
			done: false,
		}
	}

	#[doc(hidden)]
	pub fn __resumable(
		waiter: ReconnectWaiter,
		window: u32,
		open: impl Fn(u32) -> Stream<CollectionFrame<K, V>, E> + Send + 'static,
		decode_err: fn(u32, String, String, Bytes) -> E,
	) -> Self {
		let window = window.max(1);
		let stream = open(window);
		Self {
			stream: Some(stream),
			resume: Some(CollectionResume {
				waiter,
				window,
				open: Box::new(open),
				decode_err,
				on_resync: None,
			}),
			reset_buf: None,
			peeked: None,
			done: false,
		}
	}

	/// Register an out-of-band callback invoked whenever a resumable collection reconnects or recovers from lag.
	pub fn on_resync(mut self, cb: impl FnMut() + Send + 'static) -> Self {
		if let Some(r) = &mut self.resume {
			r.on_resync = Some(Box::new(cb));
		}
		self
	}

	/// Cancel the stream and stop resuming.
	pub fn cancel(&mut self) {
		self.done = true;
		self.reset_buf = None;
		self.peeked = None;
		if let Some(mut s) = self.stream.take() {
			s.cancel();
		}
	}

	/// Wait until the initial snapshot (`Reset`) arrives, returning a slice of its entries.
	///
	/// The initial `Reset` update is preserved for a subsequent [`Self::drive`] or [`Self::next`] call.
	pub async fn ready(&mut self) -> Result<Option<&[(K, V)]>, E> {
		if self.peeked.is_none() {
			loop {
				match self.next().await {
					Some(Ok(CollectionUpdate::Reset(entries))) => {
						self.peeked = Some(CollectionUpdate::Reset(entries));
						break;
					}
					Some(Ok(CollectionUpdate::Patch(_))) => continue,
					Some(Err(e)) => return Err(e),
					None => return Ok(None),
				}
			}
		}
		Ok(match &self.peeked {
			Some(CollectionUpdate::Reset(entries)) => Some(entries.as_slice()),
			_ => None,
		})
	}

	/// Receive the next atomic [`CollectionUpdate::Reset`] or [`CollectionUpdate::Patch`].
	pub async fn next(&mut self) -> Option<Result<CollectionUpdate<K, V>, E>> {
		if let Some(update) = self.peeked.take() {
			return Some(Ok(update));
		}
		if self.done {
			return None;
		}
		loop {
			let Some(stream) = self.stream.as_mut() else {
				self.done = true;
				return None;
			};
			match stream.next_or_checkpoint().await {
				StreamPoll::Item(frame) => match frame {
					CollectionFrame::Snapshot(entries) => {
						self.reset_buf = None;
						return Some(Ok(CollectionUpdate::Reset(entries)));
					}
					CollectionFrame::ResetStart => {
						self.reset_buf = Some(Vec::new());
					}
					CollectionFrame::ResetChunk(mut chunk) => {
						if let Some(buf) = &mut self.reset_buf {
							buf.append(&mut chunk);
						} else {
							self.reset_buf = Some(chunk);
						}
					}
					CollectionFrame::ResetCommit => {
						let entries = self.reset_buf.take().unwrap_or_default();
						return Some(Ok(CollectionUpdate::Reset(entries)));
					}
					CollectionFrame::Upsert(key, value) => {
						return Some(Ok(CollectionUpdate::Patch(vec![CollectionOp::Upsert {
							key,
							value,
						}])));
					}
					CollectionFrame::Remove(key) => {
						return Some(Ok(CollectionUpdate::Patch(vec![CollectionOp::Remove {
							key,
						}])));
					}
				},
				StreamPoll::Checkpoint(_) => continue,
				StreamPoll::End => {
					self.done = true;
					self.stream = None;
					self.reset_buf = None;
					return None;
				}
				StreamPoll::Disconnected => {
					self.reset_buf = None;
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
					self.reset_buf = None;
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
					self.reset_buf = None;
					return Some(Err(e));
				}
			}
		}
	}

	/// Continuously apply updates into any [`CollectionBackend`] until the stream ends or errors.
	pub async fn drive<B: CollectionBackend<K, V>>(&mut self, backend: &mut B) -> Result<(), E> {
		while let Some(update) = self.next().await {
			match update? {
				CollectionUpdate::Reset(entries) => backend.reset(entries),
				CollectionUpdate::Patch(ops) => backend.patch(ops),
			}
		}
		Ok(())
	}
}

// ---------------------------------------------------------------------------
// Wire codec for `CollectionFrame<K, V>`
// ---------------------------------------------------------------------------

pub mod wire {
	use bytes::Bytes;

	use super::CollectionFrame;
	use crate::context::{DecodeBacking, DecodeInput, EncodeOutput};
	use crate::generated::{
		CollectionEntry as WireEntry, CollectionFrame as WireFrame,
		collection_frame as wire_frame,
	};
	use crate::pds::LinkResult as Result;

	pub fn serialize_frame<K, V>(
		frame: &CollectionFrame<K, V>,
		output: &mut EncodeOutput,
		ser_k: impl Fn(&K, &mut EncodeOutput) -> Result<()>,
		ser_v: impl Fn(&V, &mut EncodeOutput) -> Result<()>,
	) -> Result<()> {
		let wire = match frame {
			CollectionFrame::Snapshot(entries) => {
				let mut out_entries = Vec::with_capacity(entries.len());
				for (k, v) in entries {
					let key = output.sink_mut().sub_encode(|o| ser_k(k, o))?;
					let value = output.sink_mut().sub_encode(|o| ser_v(v, o))?;
					out_entries.push(WireEntry { key, value });
				}
				WireFrame::Snapshot(out_entries)
			}
			CollectionFrame::ResetStart => WireFrame::ResetStart,
			CollectionFrame::ResetChunk(entries) => {
				let mut out_entries = Vec::with_capacity(entries.len());
				for (k, v) in entries {
					let key = output.sink_mut().sub_encode(|o| ser_k(k, o))?;
					let value = output.sink_mut().sub_encode(|o| ser_v(v, o))?;
					out_entries.push(WireEntry { key, value });
				}
				WireFrame::ResetChunk(out_entries)
			}
			CollectionFrame::ResetCommit => WireFrame::ResetCommit,
			CollectionFrame::Upsert(k, v) => {
				let key = output.sink_mut().sub_encode(|o| ser_k(k, o))?;
				let value = output.sink_mut().sub_encode(|o| ser_v(v, o))?;
				WireFrame::Upsert(WireEntry { key, value })
			}
			CollectionFrame::Remove(k) => {
				let key = output.sink_mut().sub_encode(|o| ser_k(k, o))?;
				WireFrame::Remove(key)
			}
		};
		wire_frame::serialize_bytes(&wire, output).map_err(Into::into)
	}

	pub fn deserialize_frame<K, V>(
		input: &mut DecodeInput,
		de_k: impl Fn(&mut DecodeInput) -> Result<K>,
		de_v: impl Fn(&mut DecodeInput) -> Result<V>,
	) -> Result<CollectionFrame<K, V>> {
		let wire = wire_frame::deserialize_bytes(input)?;
		let ctx = input.backing().decode_context().clone();
		match wire {
			WireFrame::Snapshot(entries) => {
				let mut out = Vec::with_capacity(entries.len());
				for WireEntry { key, value } in entries {
					let k = ctx.clone().decode(&Bytes::from(key), &de_k)?;
					let v = ctx.clone().decode(&Bytes::from(value), &de_v)?;
					out.push((k, v));
				}
				Ok(CollectionFrame::Snapshot(out))
			}
			WireFrame::ResetStart => Ok(CollectionFrame::ResetStart),
			WireFrame::ResetChunk(entries) => {
				let mut out = Vec::with_capacity(entries.len());
				for WireEntry { key, value } in entries {
					let k = ctx.clone().decode(&Bytes::from(key), &de_k)?;
					let v = ctx.clone().decode(&Bytes::from(value), &de_v)?;
					out.push((k, v));
				}
				Ok(CollectionFrame::ResetChunk(out))
			}
			WireFrame::ResetCommit => Ok(CollectionFrame::ResetCommit),
			WireFrame::Upsert(WireEntry { key, value }) => {
				let k = ctx.clone().decode(&Bytes::from(key), &de_k)?;
				let v = ctx.clone().decode(&Bytes::from(value), &de_v)?;
				Ok(CollectionFrame::Upsert(k, v))
			}
			WireFrame::Remove(key) => {
				let k = ctx.decode(&Bytes::from(key), &de_k)?;
				Ok(CollectionFrame::Remove(k))
			}
		}
	}
}
