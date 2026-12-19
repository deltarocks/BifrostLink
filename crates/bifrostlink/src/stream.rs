use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use futures::Stream as FuturesStream;
use futures::future::BoxFuture;
use futures::stream::StreamExt;
use tokio::sync::{Notify, oneshot};
use tokio::task::AbortHandle;

use crate::cap::{CapHandle, CapMethodFlags, DynCall, DynCapServer, Promised};
use crate::context::{DecodeBacking, DecodeInput, EncodeOutput};
use crate::error::{
	HandlerError, PushResult, RpcError, StreamClosed, TrySendError, wire_error_to_handler_error,
};
use crate::generated::bifrostlink::stream as wire_stream;
use crate::generated::bifrostlink::stream_rpc::pull as wire_pull;
use crate::generated::{StreamBatch, StreamStep, WireError, stream_batch};
use crate::pds;

/// Default per-stream item credit window.
pub const DEFAULT_STREAM_WINDOW: u32 = 32;

/// Default maximum distinct keys retained by Overflow::Compact.
pub const DEFAULT_COMPACT_MAX: usize = 256;

/// Default maximum bytes coalesced by Overflow::Coalesce.
pub const DEFAULT_COALESCE_BYTES: usize = 65_536;

/// Maximum serialized payload bytes batched into a single Stream::pull response.
const STREAM_BATCH_MAX_BYTES: usize = 64 * 1024;


/// Server-side overflow policy when consumer credits reach 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overflow {
	/// Producer awaits consumer credit (default).
	Block,
	/// Bounded FIFO of `max` items; item `max + 1` drops buffer and ends stream with `RpcError::Lagged`.
	Lag(usize),
	/// Single-slot latest-wins buffer; overwrites pending item and never lags.
	Conflate,
	/// Insertion-ordered keyed LVQ capped at `max` distinct keys; same key updates in place, `> max` keys lags.
	Compact(usize),
	/// Concatenates adjacent byte/string chunks up to `max_bytes`, keeping latest cursor.
	Coalesce(usize),
}

/// Implemented by stream item types that support `Overflow::Coalesce` byte/text merging.
pub trait CoalesceItem: Sized {
	fn byte_len(&self) -> usize;
	fn coalesce_into(&mut self, next: Self);
}

impl CoalesceItem for Bytes {
	fn byte_len(&self) -> usize {
		self.len()
	}
	fn coalesce_into(&mut self, next: Self) {
		if next.is_empty() {
			return;
		}
		if self.is_empty() {
			*self = next;
			return;
		}
		let mut buf = BytesMut::with_capacity(self.len() + next.len());
		buf.extend_from_slice(self);
		buf.extend_from_slice(&next);
		*self = buf.freeze();
	}
}

impl CoalesceItem for Vec<u8> {
	fn byte_len(&self) -> usize {
		self.len()
	}
	fn coalesce_into(&mut self, next: Self) {
		self.extend_from_slice(&next);
	}
}

impl CoalesceItem for String {
	fn byte_len(&self) -> usize {
		self.len()
	}
	fn coalesce_into(&mut self, next: Self) {
		self.push_str(&next);
	}
}

impl<C, T: CoalesceItem> CoalesceItem for (C, T) {
	fn byte_len(&self) -> usize {
		self.1.byte_len()
	}
	fn coalesce_into(&mut self, next: Self) {
		// Keep the latest cursor while concatenating the payload bytes.
		self.0 = next.0;
		self.1.coalesce_into(next.1);
	}
}

// ---------------------------------------------------------------------------
// Type-erased Hash + Eq key for `Overflow::Compact`
// ---------------------------------------------------------------------------

pub(crate) trait DynKey: Send + Sync {
	fn eq_dyn(&self, other: &dyn DynKey) -> bool;
	fn hash_dyn(&self, state: &mut dyn Hasher);
	fn as_any(&self) -> &dyn Any;
}

impl<K: Eq + Hash + Send + Sync + 'static> DynKey for K {
	fn eq_dyn(&self, other: &dyn DynKey) -> bool {
		other
			.as_any()
			.downcast_ref::<K>()
			.is_some_and(|o| self == o)
	}
	fn hash_dyn(&self, mut state: &mut dyn Hasher) {
		self.hash(&mut state);
	}
	fn as_any(&self) -> &dyn Any {
		self
	}
}

#[derive(Clone)]
pub(crate) struct ArcKey(Arc<dyn DynKey>);

impl ArcKey {
	pub(crate) fn new<K: Eq + Hash + Send + Sync + 'static>(k: K) -> Self {
		Self(Arc::new(k))
	}
}

impl PartialEq for ArcKey {
	fn eq(&self, other: &Self) -> bool {
		self.0.eq_dyn(other.0.as_ref())
	}
}
impl Eq for ArcKey {}
impl Hash for ArcKey {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.0.hash_dyn(state);
	}
}

/// Classification of an item for `CollectionFrame`-aware compaction.
pub(crate) enum CompactAction {
	/// Keyed update (`Upsert` or `Remove`); replaces existing pending entry with same key.
	Keyed(ArcKey),
	/// Full snapshot/reset start: clears all older pending keyed updates and enqueues in order.
	ResetClear,
	/// Ordered control frame (`ResetChunk`, `ResetCommit`): enqueues in order without clearing.
	Ordered,
}

type KeyExtractor<T> = Arc<dyn Fn(&T) -> CompactAction + Send + Sync>;
type CursorEncoder = Arc<dyn Fn(&dyn Any, &mut pds::Output) -> pds::LinkResult<()> + Send + Sync>;

// ---------------------------------------------------------------------------
// Unified Policy Queue (`StreamBuffer<T, E>`)
// ---------------------------------------------------------------------------

enum CheckpointData {
	Empty,
	Typed(Box<dyn Any + Send>),
	Raw(Bytes),
}

enum BufferEntry<T> {
	Item(T),
	Checkpoint(CheckpointData),
}

enum TerminalOutcome<E> {
	End,
	Lagged,
	Err(E),
	Wire(WireError),
}

struct BufferState<T, E> {
	policy: Overflow,
	explicit_policy: bool,
	/// For `Block` / `Lag` / ordered reset prefix in `Compact`.
	fifo: VecDeque<BufferEntry<T>>,
	/// For `Conflate` / `Coalesce`.
	slot: Option<T>,
	/// For `Compact`: insertion order + key->item map.
	compact_order: VecDeque<ArcKey>,
	compact_map: HashMap<ArcKey, T>,
	/// Pending checkpoint when queue is empty or conflated/coalesced.
	pending_checkpoint: Option<CheckpointData>,
	/// Coalesce hooks (only populated for `Overflow::Coalesce`).
	coalesce_len: Option<fn(&T) -> usize>,
	coalesce_merge: Option<fn(&mut T, T)>,
	/// Key extractor for `CollectionFrame` compaction.
	key_extractor: Option<KeyExtractor<T>>,
	/// Cursor encoder for `sink.checkpoint(cursor)` on cursor-resumable streams.
	cursor_encoder: Option<CursorEncoder>,
	/// Terminal outcome once producer ends/fails or buffer lags.
	terminal: Option<TerminalOutcome<E>>,
	/// Closed by consumer (drop/cancel/release) or terminal error.
	consumer_closed: bool,
	/// Number of live `StreamSink` handles.
	sink_count: usize,
}

impl<T, E: From<RpcError>> BufferState<T, E> {
	fn new(policy: Overflow, explicit_policy: bool) -> Self {
		Self {
			policy,
			explicit_policy,
			fifo: VecDeque::new(),
			slot: None,
			compact_order: VecDeque::new(),
			compact_map: HashMap::new(),
			pending_checkpoint: None,
			coalesce_len: None,
			coalesce_merge: None,
			key_extractor: None,
			cursor_encoder: None,
			terminal: None,
			consumer_closed: false,
			sink_count: 1,
		}
	}

	fn is_closed_for_producer(&self) -> bool {
		self.consumer_closed || self.terminal.is_some()
	}

	fn trigger_lagged(&mut self) {
		self.fifo.clear();
		self.slot = None;
		self.compact_order.clear();
		self.compact_map.clear();
		self.pending_checkpoint = None;
		if self.terminal.is_none() {
			self.terminal = Some(TerminalOutcome::Lagged);
		}
	}

	fn can_accept_blocking(&self, item: &T) -> bool {
		match self.policy {
			Overflow::Block => self.fifo.is_empty(),
			Overflow::Lag(max) => {
				let item_count = self
					.fifo
					.iter()
					.filter(|e| matches!(e, BufferEntry::Item(_)))
					.count();
				item_count < max.max(1)
			}
			Overflow::Coalesce(max_bytes) => match (&self.slot, self.coalesce_len) {
				(None, _) => true,
				(Some(existing), Some(len_fn)) => len_fn(existing) + len_fn(item) <= max_bytes,
				(Some(_), None) => false,
			},
			Overflow::Conflate | Overflow::Compact(_) => true,
		}
	}

	fn push_unkeyed(&mut self, item: T) -> PushResult {
		if self.is_closed_for_producer() {
			return PushResult::Closed;
		}
		if let Some(ext) = self.key_extractor.clone()
			&& matches!(self.policy, Overflow::Compact(_))
		{
			return match ext(&item) {
				CompactAction::Keyed(key) => self.push_keyed_inner(key, item),
				CompactAction::ResetClear => {
					self.compact_order.clear();
					self.compact_map.clear();
					self.fifo.push_back(BufferEntry::Item(item));
					PushResult::Ok
				}
				CompactAction::Ordered => {
					self.fifo.push_back(BufferEntry::Item(item));
					PushResult::Ok
				}
			};
		}
		match self.policy {
			Overflow::Block => {
				if !self.fifo.is_empty() {
					return PushResult::Full;
				}
				self.fifo.push_back(BufferEntry::Item(item));
				PushResult::Ok
			}
			Overflow::Lag(max) => {
				let item_count = self
					.fifo
					.iter()
					.filter(|e| matches!(e, BufferEntry::Item(_)))
					.count();
				if item_count >= max.max(1) {
					self.trigger_lagged();
					return PushResult::Closed;
				}
				self.fifo.push_back(BufferEntry::Item(item));
				PushResult::Ok
			}
			Overflow::Conflate => {
				self.slot = Some(item);
				PushResult::Ok
			}
			Overflow::Compact(max) => {
				// Unkeyed push on a Compact stream behaves like bounded FIFO (e.g. snapshots).
				let count = self
					.fifo
					.iter()
					.filter(|e| matches!(e, BufferEntry::Item(_)))
					.count() + self.compact_map.len();
				if count >= max.max(1) {
					self.trigger_lagged();
					return PushResult::Closed;
				}
				self.fifo.push_back(BufferEntry::Item(item));
				PushResult::Ok
			}
			Overflow::Coalesce(max_bytes) => match (&mut self.slot, self.coalesce_len, self.coalesce_merge) {
				(None, _, _) => {
					self.slot = Some(item);
					PushResult::Ok
				}
				(Some(existing), Some(len_fn), Some(merge_fn)) => {
					if len_fn(existing) + len_fn(&item) > max_bytes.max(1) {
						self.trigger_lagged();
						return PushResult::Closed;
					}
					merge_fn(existing, item);
					PushResult::Ok
				}
				(Some(_), _, _) => {
					// Fallback if no coalescer registered: treat like lag(1)
					self.trigger_lagged();
					PushResult::Closed
				}
			},
		}
	}

	fn push_keyed_inner(&mut self, key: ArcKey, item: T) -> PushResult {
		if self.is_closed_for_producer() {
			return PushResult::Closed;
		}
		match self.policy {
			Overflow::Compact(max) => {
				if let Some(slot) = self.compact_map.get_mut(&key) {
					*slot = item;
					return PushResult::Ok;
				}
				if self.compact_map.len() >= max.max(1) {
					self.trigger_lagged();
					return PushResult::Closed;
				}
				self.compact_order.push_back(key.clone());
				self.compact_map.insert(key, item);
				PushResult::Ok
			}
			_ => self.push_unkeyed(item),
		}
	}

	fn push_checkpoint(&mut self, data: CheckpointData) {
		if self.is_closed_for_producer() {
			return;
		}
		match self.policy {
			Overflow::Block | Overflow::Lag(_) => {
				self.fifo.push_back(BufferEntry::Checkpoint(data));
			}
			Overflow::Conflate | Overflow::Coalesce(_) | Overflow::Compact(_) => {
				self.pending_checkpoint = Some(data);
			}
		}
	}

	fn apply_default_overflow(&mut self, policy: Overflow) {
		if self.explicit_policy || self.consumer_closed {
			return;
		}
		if self.policy == policy {
			return;
		}
		// Drain any items that were buffered before export under the new policy.
		// Temporarily preserve producer terminal state (e.g. `sink.push(x); sink.end();`)
		// so already-buffered items are migrated rather than dropped as closed.
		let prev_terminal = self.terminal.take();
		let mut prev_items = Vec::new();
		while let Some(entry) = self.fifo.pop_front() {
			match entry {
				BufferEntry::Item(v) => prev_items.push(v),
				BufferEntry::Checkpoint(c) => self.pending_checkpoint = Some(c),
			}
		}
		if let Some(v) = self.slot.take() {
			prev_items.push(v);
		}
		while let Some(k) = self.compact_order.pop_front() {
			if let Some(v) = self.compact_map.remove(&k) {
				prev_items.push(v);
			}
		}
		self.policy = policy;
		for item in prev_items {
			let _ = self.push_unkeyed(item);
		}
		if self.terminal.is_none() {
			self.terminal = prev_terminal;
		}
	}

	fn pop_next(&mut self) -> Option<BufferEntry<T>> {
		if let Some(entry) = self.fifo.pop_front() {
			return Some(entry);
		}
		if let Some(item) = self.slot.take() {
			return Some(BufferEntry::Item(item));
		}
		while let Some(k) = self.compact_order.pop_front() {
			if let Some(item) = self.compact_map.remove(&k) {
				return Some(BufferEntry::Item(item));
			}
		}
		if let Some(cp) = self.pending_checkpoint.take() {
			return Some(BufferEntry::Checkpoint(cp));
		}
		None
	}

}

pub(crate) struct StreamBuffer<T, E> {
	state: Mutex<BufferState<T, E>>,
	item_notify: Arc<Notify>,
	space_notify: Notify,
	closed_notify: Notify,
	drain_abort: Mutex<Option<AbortHandle>>,
}

impl<T, E: From<RpcError>> StreamBuffer<T, E> {
	fn new(policy: Overflow, explicit_policy: bool) -> Arc<Self> {
		Arc::new(Self {
			state: Mutex::new(BufferState::new(policy, explicit_policy)),
			item_notify: Arc::new(Notify::new()),
			space_notify: Notify::new(),
			closed_notify: Notify::new(),
			drain_abort: Mutex::new(None),
		})
	}

	fn set_drain_abort(&self, handle: AbortHandle) {
		*self.drain_abort.lock().expect("drain_abort lock") = Some(handle);
	}

	fn close_consumer(&self) {
		if let Some(a) = self.drain_abort.lock().expect("drain_abort lock").take() {
			a.abort();
		}
		let mut st = self.state.lock().expect("stream buffer lock");
		if !st.consumer_closed {
			st.consumer_closed = true;
			st.fifo.clear();
			st.slot = None;
			st.compact_order.clear();
			st.compact_map.clear();
			st.pending_checkpoint = None;
			drop(st);
			self.closed_notify.notify_waiters();
			self.space_notify.notify_waiters();
			self.item_notify.notify_waiters();
		}
	}

	fn revoke_consumer(&self, reason: WireError) {
		if let Some(a) = self.drain_abort.lock().expect("drain_abort lock").take() {
			a.abort();
		}
		let mut st = self.state.lock().expect("stream buffer lock");
		st.consumer_closed = true;
		st.fifo.clear();
		st.slot = None;
		st.compact_order.clear();
		st.compact_map.clear();
		st.pending_checkpoint = None;
		if st.terminal.is_none() {
			st.terminal = Some(TerminalOutcome::Wire(reason));
		}
		drop(st);
		self.closed_notify.notify_waiters();
		self.space_notify.notify_waiters();
		self.item_notify.notify_waiters();
	}

	fn is_closed_for_producer(&self) -> bool {
		self.state
			.lock()
			.expect("stream buffer lock")
			.is_closed_for_producer()
	}

	async fn wait_closed(&self) {
		loop {
			let notified = self.closed_notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			if self.is_closed_for_producer() {
				return;
			}
			notified.await;
		}
	}

	fn push(&self, item: T) -> PushResult {
		let mut st = self.state.lock().expect("stream buffer lock");
		let res = st.push_unkeyed(item);
		let lagged = st.terminal.is_some();
		drop(st);
		if res == PushResult::Ok || lagged {
			self.item_notify.notify_one();
		}
		if lagged {
			self.closed_notify.notify_waiters();
			self.space_notify.notify_waiters();
		}
		res
	}

	fn push_keyed(&self, key: ArcKey, item: T) -> PushResult {
		let mut st = self.state.lock().expect("stream buffer lock");
		let res = st.push_keyed_inner(key, item);
		let lagged = st.terminal.is_some();
		drop(st);
		if res == PushResult::Ok || lagged {
			self.item_notify.notify_one();
		}
		if lagged {
			self.closed_notify.notify_waiters();
			self.space_notify.notify_waiters();
		}
		res
	}

	async fn send(&self, item: T) -> Result<(), StreamClosed> {
		let mut pending = Some(item);
		loop {
			let notified = self.space_notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			{
				let mut st = self.state.lock().expect("stream buffer lock");
				if st.is_closed_for_producer() {
					return Err(StreamClosed);
				}
				let item_ref = pending.as_ref().expect("pending item");
				if st.can_accept_blocking(item_ref) {
					let res = st.push_unkeyed(pending.take().expect("pending item"));
					let lagged = st.terminal.is_some();
					drop(st);
					self.item_notify.notify_one();
					if lagged {
						self.closed_notify.notify_waiters();
						self.space_notify.notify_waiters();
					}
					return match res {
						PushResult::Ok => Ok(()),
						PushResult::Closed | PushResult::Full => Err(StreamClosed),
					};
				}
			}
			notified.await;
		}
	}

	fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
		let mut st = self.state.lock().expect("stream buffer lock");
		if st.is_closed_for_producer() {
			return Err(TrySendError::Closed(item));
		}
		if !st.can_accept_blocking(&item) {
			return Err(TrySendError::Full(item));
		}
		let _ = st.push_unkeyed(item);
		let lagged = st.terminal.is_some();
		drop(st);
		self.item_notify.notify_one();
		if lagged {
			self.closed_notify.notify_waiters();
		}
		Ok(())
	}

	fn checkpoint(&self, data: CheckpointData) {
		let mut st = self.state.lock().expect("stream buffer lock");
		st.push_checkpoint(data);
		drop(st);
		self.item_notify.notify_one();
	}

	fn finish(&self, outcome: Result<(), E>) {
		let mut st = self.state.lock().expect("stream buffer lock");
		if st.terminal.is_none() {
			st.terminal = Some(match outcome {
				Ok(()) => TerminalOutcome::End,
				Err(e) => TerminalOutcome::Err(e),
			});
		}
		drop(st);
		self.item_notify.notify_waiters();
		self.closed_notify.notify_waiters();
		self.space_notify.notify_waiters();
	}

	fn dec_sink(&self) {
		let mut st = self.state.lock().expect("stream buffer lock");
		st.sink_count = st.sink_count.saturating_sub(1);
		if st.sink_count == 0 && st.terminal.is_none() {
			st.terminal = Some(TerminalOutcome::End);
			drop(st);
			self.item_notify.notify_waiters();
			self.closed_notify.notify_waiters();
			self.space_notify.notify_waiters();
		}
	}

	fn inc_sink(&self) {
		let mut st = self.state.lock().expect("stream buffer lock");
		st.sink_count += 1;
	}

	/// Wait until an entry (item or checkpoint) or terminal outcome is available.
	/// Returns `Ok(BufferEntry)` or `Err(Option<E>)` where `None` means clean end.
	async fn next_entry(&self) -> Result<BufferEntry<T>, TerminalOutcome<E>> {
		loop {
			let notified = self.item_notify.notified();
			tokio::pin!(notified);
			notified.as_mut().enable();
			{
				let mut st = self.state.lock().expect("stream buffer lock");
				if let Some(entry) = st.pop_next() {
					drop(st);
					self.space_notify.notify_one();
					return Ok(entry);
				}
				if let Some(term) = st.terminal.take() {
					return Err(term);
				}
				if st.consumer_closed {
					return Err(TerminalOutcome::End);
				}
			}
			notified.await;
		}
	}

}

// ---------------------------------------------------------------------------
// StreamSink<T, E> and KeyedStreamSink<K, T, E>
// ---------------------------------------------------------------------------

/// Producer-side sink for pushing items into a [`Stream`].
///
/// Dropping all clones of a `StreamSink` cleanly ends the stream (`StreamEnd`).
pub struct StreamSink<T, E = RpcError>
where
	E: From<RpcError>,
{
	pub(crate) buf: Arc<StreamBuffer<T, E>>,
}

impl<T, E: From<RpcError>> Clone for StreamSink<T, E> {
	fn clone(&self) -> Self {
		self.buf.inc_sink();
		Self {
			buf: self.buf.clone(),
		}
	}
}

impl<T, E: From<RpcError>> Drop for StreamSink<T, E> {
	fn drop(&mut self) {
		self.buf.dec_sink();
	}
}

impl<T, E: From<RpcError>> fmt::Debug for StreamSink<T, E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("StreamSink").finish_non_exhaustive()
	}
}

impl<T: Send + 'static, E: From<RpcError> + Send + 'static> StreamSink<T, E> {
	/// Credit-paced async send. Awaits backpressure for `Block` (and `Coalesce` when full).
	/// Returns `Err(StreamClosed)` if the consumer cancelled/dropped or the stream ended.
	pub async fn send(&self, item: T) -> Result<(), StreamClosed> {
		self.buf.send(item).await
	}

	/// Non-blocking push applying the stream's configured [`Overflow`] policy
	/// (`Lag`, `Conflate`, `Coalesce`, `Compact`, or `Full` for `Block`).
	pub fn push(&self, item: T) -> PushResult {
		self.buf.push(item)
	}

	/// Non-blocking send for `Block` streams returning the unsent item on `Full`/`Closed`.
	pub fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
		self.buf.try_send(item)
	}

	/// Emit an empty `StreamCheckpoint` frame (signals `stream.ready()` immediately even when empty).
	pub fn ready(&self) {
		self.buf.checkpoint(CheckpointData::Empty);
	}

	/// Emit a `StreamCheckpoint` frame with pre-encoded raw cursor bytes.
	pub fn checkpoint_raw(&self, bytes: impl Into<Bytes>) {
		self.buf.checkpoint(CheckpointData::Raw(bytes.into()));
	}

	/// Cleanly end the stream (`StreamEnd`).
	pub fn end(self) {
		self.buf.finish(Ok(()));
	}

	/// Terminate the stream with a typed or RPC error (`StreamThrown` / `StreamFailed`).
	pub fn fail(self, error: E) {
		self.buf.finish(Err(error));
	}

	/// Returns `true` if the consumer cancelled/dropped or the stream already ended.
	pub fn is_closed(&self) -> bool {
		self.buf.is_closed_for_producer()
	}

	/// Resolves immediately when the consumer cancels/drops, releases the owning capability,
	/// or the stream ends.
	pub async fn closed(&self) {
		self.buf.wait_closed().await
	}
}

impl<C: Send + 'static, T: Send + 'static, E: From<RpcError> + Send + 'static>
	StreamSink<(C, T), E>
{
	/// Emit a cursor bookmark (`StreamCheckpoint`) without yielding a fake item.
	/// Resolves `stream.ready()` and advances the client's `ResumableStream` cursor.
	pub fn checkpoint(&self, cursor: C) {
		self.buf.checkpoint(CheckpointData::Typed(Box::new(cursor)));
	}
}

/// Producer-side keyed sink for `Overflow::Compact(N)` streams.
pub struct KeyedStreamSink<K, T, E = RpcError>
where
	E: From<RpcError>,
{
	sink: StreamSink<T, E>,
	_key: PhantomData<fn(K)>,
}

impl<K, T, E: From<RpcError>> Clone for KeyedStreamSink<K, T, E> {
	fn clone(&self) -> Self {
		Self {
			sink: self.sink.clone(),
			_key: PhantomData,
		}
	}
}

impl<K, T, E: From<RpcError>> fmt::Debug for KeyedStreamSink<K, T, E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("KeyedStreamSink").finish_non_exhaustive()
	}
}

impl<K, T, E> KeyedStreamSink<K, T, E>
where
	K: Eq + Hash + Send + Sync + 'static,
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	/// Non-blocking keyed push into the `Overflow::Compact(N)` LVQ.
	/// Updates `key` in place if already queued; lags with `RpcError::Lagged` if `> N` distinct keys.
	pub fn push_keyed(&self, key: K, item: T) -> PushResult {
		self.sink.buf.push_keyed(ArcKey::new(key), item)
	}

	pub async fn send(&self, item: T) -> Result<(), StreamClosed> {
		self.sink.send(item).await
	}

	pub fn push(&self, item: T) -> PushResult {
		self.sink.push(item)
	}

	pub fn ready(&self) {
		self.sink.ready();
	}

	pub fn end(self) {
		self.sink.end();
	}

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
// ---------------------------------------------------------------------------
// Deterministic FIFO lock for sequential Stream::pull execution
// ---------------------------------------------------------------------------

struct FifoLockState {
	locked: bool,
	waiters: VecDeque<oneshot::Sender<()>>,
}

struct FifoLock {
	state: Mutex<FifoLockState>,
}

impl FifoLock {
	fn new() -> Arc<Self> {
		Arc::new(Self {
			state: Mutex::new(FifoLockState {
				locked: false,
				waiters: VecDeque::new(),
			}),
		})
	}

	fn acquire_sync(self: &Arc<Self>) -> impl Future<Output = FifoPermit> + Send + 'static {
		let mut st = self.state.lock().expect("fifo lock");
		let rx = if !st.locked {
			st.locked = true;
			None
		} else {
			let (tx, rx) = oneshot::channel();
			st.waiters.push_back(tx);
			Some(rx)
		};
		drop(st);
		let lock = self.clone();
		async move {
			if let Some(rx) = rx {
				let _ = rx.await;
			}
			FifoPermit { lock }
		}
	}

	fn release(&self) {
		let mut st = self.state.lock().expect("fifo lock");
		while let Some(tx) = st.waiters.pop_front() {
			if tx.send(()).is_ok() {
				return;
			}
		}
		st.locked = false;
	}
}

struct FifoPermit {
	lock: Arc<FifoLock>,
}

impl Drop for FifoPermit {
	fn drop(&mut self) {
		self.lock.release();
	}
}

enum BatchPoll<T> {
	Entry(BufferEntry<T>),
	End,
	None,
}

impl<T, E: From<RpcError>> StreamBuffer<T, E> {
	fn try_next_for_batch(&self) -> BatchPoll<T> {
		let mut st = self.state.lock().expect("stream buffer lock");
		if let Some(entry) = st.pop_next() {
			drop(st);
			self.space_notify.notify_one();
			return BatchPoll::Entry(entry);
		}
		if matches!(st.terminal, Some(TerminalOutcome::End)) {
			st.terminal = None;
			return BatchPoll::End;
		}
		if st.consumer_closed {
			return BatchPoll::End;
		}
		BatchPoll::None
	}
}

fn encode_checkpoint<T, E: From<RpcError>>(
	buf: &StreamBuffer<T, E>,
	cp: CheckpointData,
) -> Result<Vec<u8>, HandlerError> {
	match cp {
		CheckpointData::Empty => Ok(Vec::new()),
		CheckpointData::Raw(bytes) => Ok(bytes.to_vec()),
		CheckpointData::Typed(val) => {
			let enc = buf
				.state
				.lock()
				.expect("stream buffer lock")
				.cursor_encoder
				.clone();
			match enc {
				Some(f) => {
					let mut out = pds::Output::new();
					f(val.as_ref(), &mut out).map_err(|e| HandlerError::Rpc(RpcError::Encode(e)))?;
					Ok(out.into_inner())
				}
				None => Err(HandlerError::Rpc(RpcError::Protocol(
					"typed checkpoint sent on a stream without a cursor encoder".to_owned(),
				))),
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Built-in StreamCapServer (implements generated bifrostlink::Stream)
// ---------------------------------------------------------------------------

struct StreamCapServer<T, E>
where
	E: From<RpcError>,
{
	buf: Arc<StreamBuffer<T, E>>,
	pull_lock: Arc<FifoLock>,
	sticky_terminal: Arc<Mutex<Option<Result<(), WireError>>>>,
	encode_item: Arc<dyn Fn(&T, &mut EncodeOutput) -> pds::LinkResult<()> + Send + Sync>,
	encode_err: fn(E) -> HandlerError,
}

impl<T, E> StreamCapServer<T, E>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	fn new(
		buf: Arc<StreamBuffer<T, E>>,
		encode_item: Arc<dyn Fn(&T, &mut EncodeOutput) -> pds::LinkResult<()> + Send + Sync>,
		encode_err: fn(E) -> HandlerError,
	) -> Self {
		Self {
			buf,
			pull_lock: FifoLock::new(),
			sticky_terminal: Arc::new(Mutex::new(None)),
			encode_item,
			encode_err,
		}
	}
}

impl<T, E: From<RpcError>> Drop for StreamCapServer<T, E> {
	fn drop(&mut self) {
		self.buf.close_consumer();
	}
}

impl<T, E> DynCapServer for StreamCapServer<T, E>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	fn interface_id(&self) -> u32 {
		wire_stream::INTERFACE_ID
	}

	fn interface_name(&self) -> &'static str {
		wire_stream::INTERFACE_NAME
	}

	fn on_release(&self) {
		self.buf.close_consumer();
	}

	fn on_revoke(&self, reason: &WireError) {
		*self.sticky_terminal.lock().expect("sticky_terminal lock") = Some(Err(reason.clone()));
		self.buf.revoke_consumer(reason.clone());
	}

	fn method_flags(&self, method: u32) -> Option<CapMethodFlags> {
		if method == wire_stream::method::PULL {
			Some(CapMethodFlags::Request {
				cancel: true,
				bulk: true,
			})
		} else {
			None
		}
	}

	fn dispatch_request(
		&self,
		method: u32,
		call: DynCall,
	) -> BoxFuture<'static, Result<crate::rpc::Encoded, HandlerError>> {
		if method != wire_stream::method::PULL {
			return Box::pin(async { Err(HandlerError::Rpc(RpcError::UnknownMethod)) });
		}
		let req = match call.decode(wire_pull::request::deserialize_bytes) {
			Ok(r) => r,
			Err(e) => return Box::pin(async move { Err(e) }),
		};
		let max = req.max;
		if max == 0 {
			return Box::pin(async {
				Err(HandlerError::Rpc(RpcError::Protocol(
					"Stream::pull max must be > 0".to_owned(),
				)))
			});
		}
		let permit_fut = self.pull_lock.acquire_sync();
		let buf = self.buf.clone();
		let sticky = self.sticky_terminal.clone();
		let encode_item = self.encode_item.clone();
		let encode_err = self.encode_err;

		Box::pin(async move {
			let _permit = permit_fut.await;

			if let Some(prev) = sticky.lock().expect("sticky_terminal lock").as_ref() {
				return match prev {
					Ok(()) => {
						let batch = StreamBatch {
							steps: vec![StreamStep::End],
						};
						call.encode(|out| stream_batch::serialize_bytes(&batch, out).map_err(Into::into))
					}
					Err(w) => Err(wire_error_to_handler_error(w.clone())),
				};
			}

			let first = match buf.next_entry().await {
				Ok(entry) => entry,
				Err(TerminalOutcome::End) => {
					*sticky.lock().expect("sticky_terminal lock") = Some(Ok(()));
					let batch = StreamBatch {
						steps: vec![StreamStep::End],
					};
					return call.encode(|out| stream_batch::serialize_bytes(&batch, out).map_err(Into::into));
				}
				Err(TerminalOutcome::Lagged) => {
					let err = HandlerError::Rpc(RpcError::Lagged);
					*sticky.lock().expect("sticky_terminal lock") =
						Some(Err(err.to_wire_error()));
					return Err(err);
				}
				Err(TerminalOutcome::Err(e)) => {
					let err = (encode_err)(e);
					*sticky.lock().expect("sticky_terminal lock") =
						Some(Err(err.to_wire_error()));
					return Err(err);
				}
				Err(TerminalOutcome::Wire(w)) => {
					*sticky.lock().expect("sticky_terminal lock") = Some(Err(w.clone()));
					return Err(wire_error_to_handler_error(w));
				}
			};

			let mut encode_err_slot: Option<HandlerError> = None;
			let encoded = call.encode(|out| {
				let mut steps = Vec::new();
				let mut item_count: u32 = 0;
				let mut total_bytes: usize = 0;

				let push_entry = |entry: BufferEntry<T>,
				                  out: &mut EncodeOutput,
				                  steps: &mut Vec<StreamStep>,
				                  item_count: &mut u32,
				                  total_bytes: &mut usize,
				                  err_slot: &mut Option<HandlerError>|
				 -> pds::LinkResult<()> {
					match entry {
						BufferEntry::Item(item) => {
							let bytes = out.sink_mut().sub_encode(|o| encode_item(&item, o))?;
							*total_bytes += bytes.len();
							*item_count += 1;
							steps.push(StreamStep::Item(bytes));
						}
						BufferEntry::Checkpoint(cp) => match encode_checkpoint(&buf, cp) {
							Ok(bytes) => {
								*total_bytes += bytes.len();
								steps.push(StreamStep::Checkpoint(bytes));
							}
							Err(e) => {
								*err_slot = Some(e);
								return Err(pds::LinkError::from(crate::pds::CheckpointFailed {}));
							}
						},
					}
					Ok(())
				};

				push_entry(
					first,
					out,
					&mut steps,
					&mut item_count,
					&mut total_bytes,
					&mut encode_err_slot,
				)?;

				while item_count < max && total_bytes < STREAM_BATCH_MAX_BYTES {
					match buf.try_next_for_batch() {
						BatchPoll::Entry(entry) => {
							push_entry(
								entry,
								out,
								&mut steps,
								&mut item_count,
								&mut total_bytes,
								&mut encode_err_slot,
							)?;
						}
						BatchPoll::End => {
							*sticky.lock().expect("sticky_terminal lock") = Some(Ok(()));
							steps.push(StreamStep::End);
							break;
						}
						BatchPoll::None => break,
					}
				}

				let batch = StreamBatch { steps };
				stream_batch::serialize_bytes(&batch, out).map_err(Into::into)
			});

			if let Some(e) = encode_err_slot {
				return Err(e);
			}
			encoded
		})
	}

	fn dispatch_notification(&self, _method: u32, _call: DynCall) -> BoxFuture<'static, ()> {
		Box::pin(async {})
	}
}

// ---------------------------------------------------------------------------
// Unified Stream<T, E>
// ---------------------------------------------------------------------------

pub(crate) enum StreamPoll<T, E> {
	Item(T),
	Checkpoint(Bytes),
	End,
	Disconnected,
	Lagged,
	Err(E),
}

enum DecodedStep<T> {
	Item(T),
	Checkpoint(Bytes),
	End,
}

enum StreamPullErr<E> {
	Disconnected,
	Lagged,
	Typed(E),
}

impl<E: From<RpcError>> From<RpcError> for StreamPullErr<E> {
	fn from(e: RpcError) -> Self {
		match e {
			RpcError::Disconnected => Self::Disconnected,
			RpcError::Lagged => Self::Lagged,
			other => Self::Typed(other.into()),
		}
	}
}

struct ActiveCapStream<T: Send + 'static, E: From<RpcError> + Send + 'static> {
	handle: CapHandle,
	window: u32,
	decode_item: Arc<dyn Fn(&mut DecodeInput) -> pds::LinkResult<T> + Send + Sync>,
	decode_err: Arc<dyn Fn(u32, String, String, Bytes) -> E + Send + Sync>,
	buffered: VecDeque<DecodedStep<T>>,
	in_flight: VecDeque<(u32, Promised<Vec<DecodedStep<T>>, StreamPullErr<E>>)>,
	in_flight_max: u32,
	ended: bool,
}

impl<T, E> ActiveCapStream<T, E>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	fn new(
		handle: CapHandle,
		window: u32,
		decode_item: Arc<dyn Fn(&mut DecodeInput) -> pds::LinkResult<T> + Send + Sync>,
		decode_err: Arc<dyn Fn(u32, String, String, Bytes) -> E + Send + Sync>,
		eager_start: bool,
	) -> Self {
		let mut me = Self {
			handle,
			window: window.max(1),
			decode_item,
			decode_err,
			buffered: VecDeque::new(),
			in_flight: VecDeque::new(),
			in_flight_max: 0,
			ended: false,
		};
		if eager_start {
			if me.window == 1 {
				me.issue_pull(1);
			} else {
				me.maybe_refill();
			}
		}
		me
	}

	fn issue_pull(&mut self, max: u32) {
		if self.ended {
			return;
		}
		let max = max.max(1);
		let req = wire_pull::Request { max };
		let decode_item = self.decode_item.clone();
		let decode_err = self.decode_err.clone();
		let fut = self.handle.__request_bulk_dyn(
			wire_stream::method::PULL,
			move |out| wire_pull::request::serialize_bytes(&req, out).map_err(Into::into),
			move |input| {
				let batch = stream_batch::deserialize_bytes(input)?;
				let ctx = input.backing().decode_context().clone();
				let mut steps = Vec::with_capacity(batch.steps.len());
				for step in batch.steps {
					match step {
						StreamStep::Item(bytes) => {
							let item = ctx
								.clone()
								.decode(&Bytes::from(bytes), |sub| decode_item(sub))?;
							steps.push(DecodedStep::Item(item));
						}
						StreamStep::Checkpoint(bytes) => {
							steps.push(DecodedStep::Checkpoint(Bytes::from(bytes)));
						}
						StreamStep::End => {
							steps.push(DecodedStep::End);
						}
					}
				}
				Ok(steps)
			},
			move |id, name, message, body| StreamPullErr::Typed(decode_err(id, name, message, body)),
		);
		self.in_flight_max = self.in_flight_max.saturating_add(max);
		self.in_flight.push_back((max, fut));
	}

	fn maybe_refill(&mut self) {
		if self.ended {
			return;
		}
		if self.window == 1 {
			if self.buffered.is_empty() && self.in_flight.is_empty() {
				self.issue_pull(1);
			}
			return;
		}
		let batch_max = (self.window / 2).max(1);
		while self.in_flight.len() < 2
			&& (self.buffered.len() as u32).saturating_add(self.in_flight_max) <= self.window / 2
		{
			self.issue_pull(batch_max);
		}
		if self.buffered.is_empty() && self.in_flight.is_empty() {
			self.issue_pull(batch_max);
		}
	}

	fn poll_step(&mut self, cx: &mut Context<'_>) -> Poll<StreamPoll<T, E>> {
		loop {
			if let Some(step) = self.buffered.pop_front() {
				return match step {
					DecodedStep::Item(v) => {
						if self.window > 1 {
							self.maybe_refill();
						}
						Poll::Ready(StreamPoll::Item(v))
					}
					DecodedStep::Checkpoint(cursor) => {
						if self.window > 1 {
							self.maybe_refill();
						}
						Poll::Ready(StreamPoll::Checkpoint(cursor))
					}
					DecodedStep::End => {
						self.ended = true;
						self.in_flight.clear();
						self.in_flight_max = 0;
						Poll::Ready(StreamPoll::End)
					}
				};
			}

			if self.ended {
				return Poll::Ready(StreamPoll::End);
			}

			self.maybe_refill();

			let Some((_, front)) = self.in_flight.front_mut() else {
				return Poll::Ready(StreamPoll::End);
			};
			match Pin::new(front).poll(cx) {
				Poll::Pending => return Poll::Pending,
				Poll::Ready(Ok(steps)) => {
					let (max, _) = self.in_flight.pop_front().expect("front exists");
					self.in_flight_max = self.in_flight_max.saturating_sub(max);
					if steps.is_empty() {
						continue;
					}
					self.buffered.extend(steps);
				}
				Poll::Ready(Err(err)) => {
					self.ended = true;
					self.in_flight.clear();
					self.in_flight_max = 0;
					return match err {
						StreamPullErr::Disconnected => Poll::Ready(StreamPoll::Disconnected),
						StreamPullErr::Lagged => Poll::Ready(StreamPoll::Lagged),
						StreamPullErr::Typed(e) => Poll::Ready(StreamPoll::Err(e)),
					};
				}
			}
		}
	}

	fn cancel(&mut self) {
		self.ended = true;
		self.buffered.clear();
		self.in_flight.clear();
		self.in_flight_max = 0;
	}
}

enum StreamInner<T: Send + 'static, E: From<RpcError> + Send + 'static> {
	Active(Box<ActiveCapStream<T, E>>),
	LazyCap {
		handle: CapHandle,
		window: u32,
		decode_item: Arc<dyn Fn(&mut DecodeInput) -> pds::LinkResult<T> + Send + Sync>,
		decode_err: Arc<dyn Fn(u32, String, String, Bytes) -> E + Send + Sync>,
	},
	Local {
		buf: Arc<StreamBuffer<T, E>>,
		exported: AtomicBool,
		notified: Option<Pin<Box<tokio::sync::futures::OwnedNotified>>>,
		handle: OnceLock<CapHandle>,
	},
	Failed(Option<E>),
	Done,
}

/// Unified first-class BifrostLink stream capability (iterator => T).
pub struct Stream<T: Send + 'static, E: From<RpcError> + Send + 'static = RpcError>
{
	inner: StreamInner<T, E>,
	peeked: Option<T>,
	is_ready: bool,
	last_checkpoint: Option<Bytes>,
}

impl<T: Send + 'static, E: From<RpcError> + Send + 'static> fmt::Debug for Stream<T, E> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("Stream").finish_non_exhaustive()
	}
}

impl<T: Send + 'static, E: From<RpcError> + Send + 'static> Drop for Stream<T, E> {
	fn drop(&mut self) {
		self.cancel_inner();
	}
}

impl<T: Send + 'static, E: From<RpcError> + Send + 'static> Stream<T, E> {
	fn cancel_inner(&mut self) {
		match &mut self.inner {
			StreamInner::Active(active) => {
				active.cancel();
			}
			StreamInner::Local { buf, exported, .. } => {
				if !exported.load(Ordering::Acquire) {
					buf.close_consumer();
				}
			}
			StreamInner::LazyCap { .. } | StreamInner::Failed(_) | StreamInner::Done => {}
		}
		self.inner = StreamInner::Done;
	}

	/// Explicitly cancel the stream and release its underlying capability.
	pub fn cancel(&mut self) {
		self.cancel_inner();
	}
}

impl<T, E> Stream<T, E>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	pub fn channel() -> (Self, StreamSink<T, E>) {
		let buf = StreamBuffer::new(Overflow::Block, false);
		let sink = StreamSink { buf: buf.clone() };
		let stream = Self {
			inner: StreamInner::Local {
				buf,
				exported: AtomicBool::new(false),
				notified: None,
				handle: OnceLock::new(),
			},
			peeked: None,
			is_ready: false,
			last_checkpoint: None,
		};
		(stream, sink)
	}

	pub fn channel_with_overflow(policy: Overflow) -> (Self, StreamSink<T, E>) {
		let buf = StreamBuffer::new(policy, true);
		let sink = StreamSink { buf: buf.clone() };
		let stream = Self {
			inner: StreamInner::Local {
				buf,
				exported: AtomicBool::new(false),
				notified: None,
				handle: OnceLock::new(),
			},
			peeked: None,
			is_ready: false,
			last_checkpoint: None,
		};
		(stream, sink)
	}

	pub fn keyed_channel<K: Eq + Hash + Send + Sync + 'static>(
		max_keys: usize,
	) -> (Self, KeyedStreamSink<K, T, E>) {
		let buf = StreamBuffer::new(Overflow::Compact(max_keys), true);
		let sink = KeyedStreamSink {
			sink: StreamSink { buf: buf.clone() },
			_key: PhantomData,
		};
		let stream = Self {
			inner: StreamInner::Local {
				buf,
				exported: AtomicBool::new(false),
				notified: None,
				handle: OnceLock::new(),
			},
			peeked: None,
			is_ready: false,
			last_checkpoint: None,
		};
		(stream, sink)
	}

	pub fn from_stream<S>(source: S) -> Self
	where
		S: FuturesStream<Item = Result<T, E>> + Send + 'static,
	{
		let (stream, sink) = Self::channel();
		let buf = match &stream.inner {
			StreamInner::Local { buf, .. } => buf.clone(),
			_ => unreachable!(),
		};
		if let Ok(rt) = tokio::runtime::Handle::try_current() {
			let task = rt.spawn(async move {
				let mut source = Box::pin(source);
				while let Some(item) = source.next().await {
					match item {
						Ok(v) => {
							if sink.send(v).await.is_err() {
								return;
							}
						}
						Err(e) => {
							sink.fail(e);
							return;
						}
					}
				}
				sink.end();
			});
			buf.set_drain_abort(task.abort_handle());
		}
		stream
	}

	pub fn from_values<S>(source: S) -> Self
	where
		S: FuturesStream<Item = T> + Send + 'static,
	{
		Self::from_stream(source.map(Ok))
	}

	pub fn from_iter<I>(iter: I) -> Self
	where
		I: IntoIterator<Item = T>,
		I::IntoIter: Send + 'static,
	{
		Self::from_values(futures::stream::iter(iter))
	}

	pub fn empty() -> Self {
		let (stream, sink) = Self::channel();
		sink.end();
		stream
	}

	pub fn failed(error: E) -> Self {
		Self {
			inner: StreamInner::Failed(Some(error)),
			peeked: None,
			is_ready: false,
			last_checkpoint: None,
		}
	}

	pub fn from_watch(mut rx: tokio::sync::watch::Receiver<T>) -> Self
	where
		T: Clone + Send + Sync + 'static,
	{
		let (stream, sink) = Self::channel_with_overflow(Overflow::Conflate);
		let initial = rx.borrow_and_update().clone();
		let _ = sink.push(initial);
		let buf = match &stream.inner {
			StreamInner::Local { buf, .. } => buf.clone(),
			_ => unreachable!(),
		};
		if let Ok(rt) = tokio::runtime::Handle::try_current() {
			let task = rt.spawn(async move {
				loop {
					tokio::select! {
						biased;
						_ = sink.closed() => return,
						changed = rx.changed() => {
							if changed.is_err() {
								sink.end();
								return;
							}
							let val = rx.borrow_and_update().clone();
							if sink.push(val) == PushResult::Closed {
								return;
							}
						}
					}
				}
			});
			buf.set_drain_abort(task.abort_handle());
		}
		stream
	}

	pub(crate) fn from_active_cap(
		handle: CapHandle,
		window: u32,
		decode_item: Arc<dyn Fn(&mut DecodeInput) -> pds::LinkResult<T> + Send + Sync>,
		decode_err: Arc<dyn Fn(u32, String, String, Bytes) -> E + Send + Sync>,
	) -> Self {
		Self {
			inner: StreamInner::Active(Box::new(ActiveCapStream::new(
				handle,
				window,
				decode_item,
				decode_err,
				true,
			))),
			peeked: None,
			is_ready: false,
			last_checkpoint: None,
		}
	}

	pub(crate) fn from_lazy_cap(
		handle: CapHandle,
		window: u32,
		decode_item: Arc<dyn Fn(&mut DecodeInput) -> pds::LinkResult<T> + Send + Sync>,
		decode_err: Arc<dyn Fn(u32, String, String, Bytes) -> E + Send + Sync>,
	) -> Self {
		Self {
			inner: StreamInner::LazyCap {
				handle,
				window: window.max(1),
				decode_item,
				decode_err,
			},
			peeked: None,
			is_ready: false,
			last_checkpoint: None,
		}
	}

	#[doc(hidden)]
	pub fn __from_handle(
		handle: CapHandle,
		decode: impl Fn(&mut DecodeInput) -> pds::LinkResult<T> + Send + Sync + 'static,
	) -> Self
	where
		E: From<RpcError>,
	{
		Self::from_lazy_cap(
			handle,
			DEFAULT_STREAM_WINDOW,
			Arc::new(decode),
			Arc::new(|id, name, message, body| {
				RpcError::UnknownError {
					id,
					name,
					message,
					body,
				}
				.into()
			}),
		)
	}

	#[doc(hidden)]
	pub fn __from_promised_handle(
		handle: CapHandle,
		decode: impl Fn(&mut DecodeInput) -> pds::LinkResult<T> + Send + Sync + 'static,
	) -> Self
	where
		E: From<RpcError>,
	{
		Self::__from_handle(handle, decode)
	}

	#[doc(hidden)]
	pub fn __with_default_overflow(self, policy: Overflow) -> Self {
		if let StreamInner::Local { buf, .. } = &self.inner {
			let mut st = buf.state.lock().expect("stream buffer lock");
			st.apply_default_overflow(policy);
		}
		self
	}

	#[doc(hidden)]
	pub fn __with_coalesce(self, max_bytes: usize) -> Self
	where
		T: CoalesceItem,
	{
		if let StreamInner::Local { buf, .. } = &self.inner {
			let mut st = buf.state.lock().expect("stream buffer lock");
			st.coalesce_len = Some(T::byte_len);
			st.coalesce_merge = Some(T::coalesce_into);
			st.apply_default_overflow(Overflow::Coalesce(max_bytes));
		}
		self
	}

	#[doc(hidden)]
	pub fn __with_cursor_encoder<C: Send + Sync + 'static>(
		self,
		encode: fn(&C, &mut pds::Output) -> pds::LinkResult<()>,
	) -> Self {
		if let StreamInner::Local { buf, .. } = &self.inner {
			let mut st = buf.state.lock().expect("stream buffer lock");
			st.cursor_encoder = Some(Arc::new(move |val: &(dyn Any + 'static), out: &mut pds::Output| {
				let cursor = val.downcast_ref::<C>().ok_or(pds::LinkError::from(crate::pds::CursorTypeMismatch {}))?;
				encode(cursor, out)
			}));
		}
		self
	}

	pub(crate) fn set_key_extractor(
		self,
		extractor: Arc<dyn Fn(&T) -> CompactAction + Send + Sync>,
		max_keys: usize,
	) -> Self {
		if let StreamInner::Local { buf, .. } = &self.inner {
			let mut st = buf.state.lock().expect("stream buffer lock");
			if !st.explicit_policy {
				st.policy = Overflow::Compact(max_keys);
			}
			st.key_extractor = Some(extractor);
		}
		self
	}

	#[doc(hidden)]
	pub fn __into_server_handle(
		mut self,
		encode_item: impl Fn(&T, &mut EncodeOutput) -> pds::LinkResult<()> + Send + Sync + 'static,
		encode_err: fn(E) -> HandlerError,
	) -> CapHandle {
		match std::mem::replace(&mut self.inner, StreamInner::Done) {
			StreamInner::Local {
				buf,
				exported,
				handle,
				..
			} => {
				exported.store(true, Ordering::Release);
				handle
					.get_or_init(|| {
						let server: Arc<dyn DynCapServer> =
							Arc::new(StreamCapServer::new(buf, Arc::new(encode_item), encode_err));
						CapHandle::__local(server, Arc::new(()) as Arc<dyn Any + Send + Sync>)
					})
					.clone()
			}
			StreamInner::LazyCap { handle, .. } => handle,
			StreamInner::Active(active) => active.handle,
			StreamInner::Failed(err) => {
				let (s, sink) = Stream::<T, E>::channel();
				if let Some(e) = err {
					sink.fail(e);
				} else {
					sink.end();
				}
				s.__into_server_handle(encode_item, encode_err)
			}
			StreamInner::Done => {
				let (s, sink) = Stream::<T, E>::channel();
				sink.end();
				s.__into_server_handle(encode_item, encode_err)
			}
		}
	}

	#[doc(hidden)]
	pub fn __handle(&self) -> &CapHandle {
		match &self.inner {
			StreamInner::LazyCap { handle, .. } => handle,
			StreamInner::Active(active) => &active.handle,
			StreamInner::Local { handle, .. } => handle
				.get()
				.expect("Stream::__handle() called before serialization"),
			_ => panic!("Stream::__handle() called on a non-capability stream"),
		}
	}

	fn activate_if_lazy(&mut self) {
		if matches!(self.inner, StreamInner::LazyCap { .. }) {
			let StreamInner::LazyCap {
				handle,
				window,
				decode_item,
				decode_err,
			} = std::mem::replace(&mut self.inner, StreamInner::Done)
			else {
				unreachable!();
			};
			self.inner = StreamInner::Active(Box::new(ActiveCapStream::new(
				handle,
				window,
				decode_item,
				decode_err,
				false,
			)));
		}
	}

	pub(crate) async fn next_or_checkpoint(&mut self) -> StreamPoll<T, E> {
		self.next_poll().await
	}

	pub(crate) async fn next_poll(&mut self) -> StreamPoll<T, E> {
		if let Some(item) = self.peeked.take() {
			return StreamPoll::Item(item);
		}
		self.activate_if_lazy();
		match &mut self.inner {
			StreamInner::Active(active) => {
				let poll = std::future::poll_fn(|cx| active.poll_step(cx)).await;
				match poll {
					StreamPoll::Item(v) => {
						self.is_ready = true;
						StreamPoll::Item(v)
					}
					StreamPoll::Checkpoint(b) => {
						self.is_ready = true;
						self.last_checkpoint = Some(b.clone());
						StreamPoll::Checkpoint(b)
					}
					StreamPoll::End => {
						self.is_ready = true;
						self.inner = StreamInner::Done;
						StreamPoll::End
					}
					StreamPoll::Disconnected => {
						self.is_ready = true;
						self.inner = StreamInner::Done;
						StreamPoll::Disconnected
					}
					StreamPoll::Lagged => {
						self.is_ready = true;
						self.inner = StreamInner::Done;
						StreamPoll::Lagged
					}
					StreamPoll::Err(e) => {
						self.is_ready = true;
						self.inner = StreamInner::Done;
						StreamPoll::Err(e)
					}
				}
			}
			StreamInner::Local { buf, .. } => match buf.next_entry().await {
				Ok(BufferEntry::Item(v)) => {
					self.is_ready = true;
					StreamPoll::Item(v)
				}
				Ok(BufferEntry::Checkpoint(cp)) => {
					self.is_ready = true;
					match encode_checkpoint(buf, cp) {
						Ok(bytes) => {
							let b = Bytes::from(bytes);
							self.last_checkpoint = Some(b.clone());
							StreamPoll::Checkpoint(b)
						}
						Err(_) => StreamPoll::Checkpoint(Bytes::new()),
					}
				}
				Err(TerminalOutcome::End) => {
					self.is_ready = true;
					self.inner = StreamInner::Done;
					StreamPoll::End
				}
				Err(TerminalOutcome::Lagged) => {
					self.is_ready = true;
					self.inner = StreamInner::Done;
					StreamPoll::Lagged
				}
				Err(TerminalOutcome::Err(e)) => {
					self.is_ready = true;
					self.inner = StreamInner::Done;
					StreamPoll::Err(e)
				}
				Err(TerminalOutcome::Wire(w)) => {
					self.is_ready = true;
					self.inner = StreamInner::Done;
					StreamPoll::Err(crate::error::wire_error_to_rpc_error(&w).into())
				}
			},
			StreamInner::Failed(slot) => {
				let err = slot.take();
				self.is_ready = true;
				self.inner = StreamInner::Done;
				match err {
					Some(e) => StreamPoll::Err(e),
					None => StreamPoll::End,
				}
			}
			StreamInner::Done => StreamPoll::End,
			StreamInner::LazyCap { .. } => unreachable!(),
		}
	}

	pub async fn ready(&mut self) -> Result<(), E> {
		if self.is_ready {
			return Ok(());
		}
		match self.next_poll().await {
			StreamPoll::Item(v) => {
				self.peeked = Some(v);
				Ok(())
			}
			StreamPoll::Checkpoint(_) | StreamPoll::End => Ok(()),
			StreamPoll::Disconnected => Err(RpcError::Disconnected.into()),
			StreamPoll::Lagged => Err(RpcError::Lagged.into()),
			StreamPoll::Err(e) => Err(e),
		}
	}

	pub async fn next(&mut self) -> Option<Result<T, E>> {
		loop {
			match self.next_poll().await {
				StreamPoll::Item(v) => return Some(Ok(v)),
				StreamPoll::Checkpoint(_) => continue,
				StreamPoll::End => return None,
				StreamPoll::Disconnected => return Some(Err(RpcError::Disconnected.into())),
				StreamPoll::Lagged => return Some(Err(RpcError::Lagged.into())),
				StreamPoll::Err(e) => return Some(Err(e)),
			}
		}
	}
}

impl<T: Send + 'static, E: From<RpcError> + Send + 'static> Unpin for Stream<T, E> {}

impl<T, E> FuturesStream for Stream<T, E>
where
	T: Send + 'static,
	E: From<RpcError> + Send + 'static,
{
	type Item = Result<T, E>;

	fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
		let me = self.get_mut();
		if let Some(item) = me.peeked.take() {
			return Poll::Ready(Some(Ok(item)));
		}
		me.activate_if_lazy();
		loop {
			match &mut me.inner {
				StreamInner::Active(active) => match active.poll_step(cx) {
					Poll::Pending => return Poll::Pending,
					Poll::Ready(StreamPoll::Item(v)) => {
						me.is_ready = true;
						return Poll::Ready(Some(Ok(v)));
					}
					Poll::Ready(StreamPoll::Checkpoint(b)) => {
						me.is_ready = true;
						me.last_checkpoint = Some(b);
						continue;
					}
					Poll::Ready(StreamPoll::End) => {
						me.is_ready = true;
						me.inner = StreamInner::Done;
						return Poll::Ready(None);
					}
					Poll::Ready(StreamPoll::Disconnected) => {
						me.is_ready = true;
						me.inner = StreamInner::Done;
						return Poll::Ready(Some(Err(RpcError::Disconnected.into())));
					}
					Poll::Ready(StreamPoll::Lagged) => {
						me.is_ready = true;
						me.inner = StreamInner::Done;
						return Poll::Ready(Some(Err(RpcError::Lagged.into())));
					}
					Poll::Ready(StreamPoll::Err(e)) => {
						me.is_ready = true;
						me.inner = StreamInner::Done;
						return Poll::Ready(Some(Err(e)));
					}
				},
				StreamInner::Local { buf, notified, .. } => loop {
					{
						let mut st = buf.state.lock().expect("stream buffer lock");
						if let Some(entry) = st.pop_next() {
							drop(st);
							*notified = None;
							buf.space_notify.notify_one();
							match entry {
								BufferEntry::Item(item) => {
									me.is_ready = true;
									return Poll::Ready(Some(Ok(item)));
								}
								BufferEntry::Checkpoint(cp) => {
									me.is_ready = true;
									if let Ok(b) = encode_checkpoint(buf, cp) {
										me.last_checkpoint = Some(Bytes::from(b));
									}
									continue;
								}
							}
						}
						if let Some(term) = st.terminal.take() {
							drop(st);
							*notified = None;
							me.is_ready = true;
							me.inner = StreamInner::Done;
							return match term {
								TerminalOutcome::End => Poll::Ready(None),
								TerminalOutcome::Lagged => {
									Poll::Ready(Some(Err(RpcError::Lagged.into())))
								}
								TerminalOutcome::Err(e) => Poll::Ready(Some(Err(e))),
								TerminalOutcome::Wire(w) => Poll::Ready(Some(Err(crate::error::wire_error_to_rpc_error(&w).into()))),
							};
						}
						if st.consumer_closed {
							drop(st);
							*notified = None;
							me.inner = StreamInner::Done;
							return Poll::Ready(None);
						}
					}
					let fut = notified
						.get_or_insert_with(|| Box::pin(buf.item_notify.clone().notified_owned()));
					match fut.as_mut().poll(cx) {
						Poll::Ready(()) => {
							*notified = None;
						}
						Poll::Pending => return Poll::Pending,
					}
				},
				StreamInner::Failed(slot) => {
					let err = slot.take();
					me.is_ready = true;
					me.inner = StreamInner::Done;
					return Poll::Ready(err.map(Err));
				}
				StreamInner::Done => return Poll::Ready(None),
				StreamInner::LazyCap { .. } => unreachable!(),
			}
		}
	}
}

pub mod wire {
	use std::any::Any;
	use std::sync::Arc;
	use std::sync::atomic::Ordering;

	use super::{DEFAULT_STREAM_WINDOW, Stream, StreamCapServer, StreamInner};
	use crate::cap::{self, CapHandle, DynCapServer};
	use crate::context::{DecodeBacking, DecodeInput, EncodeOutput, EncodeSink};
	use crate::error::{HandlerError, RpcError};
	use crate::pds::{Backing, LinkError as Error, Input, Output, LinkResult as Result};

	pub fn serialize<T, S>(
		stream: &Stream<T, RpcError>,
		output: &mut Output<S>,
		encode_item: impl Fn(&T, &mut EncodeOutput) -> Result<()> + Send + Sync + 'static,
	) -> Result<()>
	where
		T: Send + 'static,
		S: EncodeSink,
	{
		let handle = match &stream.inner {
			StreamInner::Local {
				buf,
				exported,
				handle,
				..
			} => {
				exported.store(true, Ordering::Release);
				handle
					.get_or_init(|| {
						let server: Arc<dyn DynCapServer> = Arc::new(StreamCapServer::new(
							buf.clone(),
							Arc::new(encode_item),
							HandlerError::Rpc,
						));
						CapHandle::__local(server, Arc::new(()) as Arc<dyn Any + Send + Sync>)
					})
					.clone()
			}
			StreamInner::LazyCap { handle, .. } => handle.clone(),
			StreamInner::Done | StreamInner::Failed(_) | StreamInner::Active(_) => {
				return Err(Error::from(crate::pds::StreamNotSerializable {}));
			}
		};
		cap::wire::serialize(&handle, output)
	}

	pub fn deserialize<T, B>(
		input: &mut Input<'static, B>,
		decode_item: impl Fn(&mut DecodeInput) -> Result<T> + Send + Sync + 'static,
	) -> Result<Stream<T, RpcError>>
	where
		T: Send + 'static,
		B: Backing<'static> + DecodeBacking,
	{
		let handle = cap::wire::deserialize(input)?;
		Ok(Stream::from_lazy_cap(
			handle,
			DEFAULT_STREAM_WINDOW,
			Arc::new(decode_item),
			Arc::new(|id, name, message, body| RpcError::UnknownError {
				id,
				name,
				message,
				body,
			}),
		))
	}

	pub fn size_of<T: Send + 'static>(_stream: &Stream<T, RpcError>) -> usize {
		5
	}
}
