use std::collections::{HashMap, HashSet};
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf};
use tokio::sync::{Notify, mpsc};
use tokio::task::AbortHandle;
use tracing::{debug, warn};

use super::frame;
use super::session::{CarrierId, Frame, Read, Session, SessionConfig, Write};
use super::{PipeCarrier, PipeStream};
use crate::generated::{PipeCarrierHello, pipe_carrier_hello, view};
use crate::internal;
use crate::outbox::{Addressing, Lane, flow_of};
use crate::resource::ResourceId;
use crate::rpc::RpcInner;
use crate::{Config, decode_body, pds};

pub(crate) const INBAND: CarrierId = 0;
pub(crate) const INBAND_RANK: u8 = 128;
const LINGER: Duration = Duration::from_secs(2);
const OPEN_RETRY: Duration = Duration::from_secs(5);
const MAX_FRAME_BYTES: usize = 4 << 20;
const STREAM_QUEUE: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Role {
	Offerer,
	Connector,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct SessionKey<A> {
	pub(crate) peer: A,
	pub(crate) id: ResourceId,
	pub(crate) role: Role,
}

pub(crate) struct Link<C: Config> {
	pub(crate) rpc: Weak<RwLock<RpcInner<C>>>,
	pub(crate) key: SessionKey<C::Address>,
	pub(crate) hint: String,
}

struct StreamCarrier {
	name: &'static str,
	tx: mpsc::Sender<Frame>,
	tasks: Vec<AbortHandle>,
}

impl Drop for StreamCarrier {
	fn drop(&mut self) {
		for task in &self.tasks {
			task.abort();
		}
	}
}

pub(crate) struct State {
	pub(crate) session: Session,
	read_waker: Option<Waker>,
	write_waker: Option<Waker>,
	streams: HashMap<CarrierId, StreamCarrier>,
	next_carrier: CarrierId,
	opening: HashSet<&'static str>,
	open_failed: HashMap<&'static str, Instant>,
}

impl State {
	fn dispatch(&mut self) {
		let events = self.session.take_events();
		if events.readable || events.closed {
			if let Some(waker) = self.read_waker.take() {
				waker.wake();
			}
		}
		if events.writable || events.closed {
			if let Some(waker) = self.write_waker.take() {
				waker.wake();
			}
		}
	}
}

pub(crate) struct Shared {
	state: Mutex<State>,
	wake: Notify,
}

impl Shared {
	pub(crate) fn new(cfg: SessionConfig, now: Instant) -> Arc<Self> {
		Arc::new(Self {
			state: Mutex::new(State {
				session: Session::new(cfg, now),
				read_waker: None,
				write_waker: None,
				streams: HashMap::new(),
				next_carrier: INBAND,
				opening: HashSet::new(),
				open_failed: HashMap::new(),
			}),
			wake: Notify::new(),
		})
	}

	pub(crate) fn update<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
		let result = {
			let mut state = self.state.lock().expect("not poisoned");
			let result = f(&mut state);
			state.dispatch();
			result
		};
		self.wake.notify_one();
		result
	}

	#[cfg(test)]
	pub(crate) fn retransmitted(&self) -> u64 {
		self.state
			.lock()
			.expect("not poisoned")
			.session
			.retransmitted()
	}

	pub(crate) fn stream(self: &Arc<Self>) -> PipeStream {
		PipeStream::new(SessionStream(self.clone()))
	}

	pub(crate) fn set_usable(&self, name: &'static str, usable: bool) {
		let now = Instant::now();
		self.update(|state| {
			let ids: Vec<CarrierId> = state
				.streams
				.iter()
				.filter(|(_, s)| s.name == name)
				.map(|(id, _)| *id)
				.collect();
			for id in ids {
				state.session.carrier_usable(id, usable, now);
			}
		});
	}

	fn carrier_lost(&self, id: CarrierId) {
		let now = Instant::now();
		self.update(|state| {
			if state.streams.remove(&id).is_some() {
				state.session.carrier_down(id, now);
			}
		});
	}

	pub(crate) fn attach(
		self: &Arc<Self>,
		name: &'static str,
		rank: u8,
		usable: bool,
		stream: PipeStream,
		mut read_buf: BytesMut,
	) {
		let (mut reader, mut writer) = tokio::io::split(stream);
		let (tx, mut rx) = mpsc::channel::<Frame>(STREAM_QUEUE);
		let now = Instant::now();
		let id = self.update(|state| {
			state.next_carrier += 1;
			let id = state.next_carrier;
			state.opening.remove(name);
			state.streams.insert(
				id,
				StreamCarrier {
					name,
					tx,
					tasks: Vec::new(),
				},
			);
			state.session.carrier_up(id, rank, false);
			if !usable {
				state.session.carrier_usable(id, false, now);
			}
			id
		});
		let writer_task = tokio::spawn({
			let shared = Arc::downgrade(self);
			async move {
				while let Some(frame) = rx.recv().await {
					if let Err(e) = write_frame(&mut writer, &frame::encode(&frame)).await {
						debug!("pipe carrier {name} write ended: {e}");
						break;
					}
				}
				let _ = writer.shutdown().await;
				if let Some(shared) = shared.upgrade() {
					shared.carrier_lost(id);
				}
			}
		});
		let reader_task = tokio::spawn({
			let shared = Arc::downgrade(self);
			async move {
				loop {
					let bytes = match read_frame(&mut reader, &mut read_buf).await {
						Ok(Some(bytes)) => bytes,
						Ok(None) => break,
						Err(e) => {
							debug!("pipe carrier {name} read ended: {e}");
							break;
						}
					};
					let frame = match frame::decode(&bytes) {
						Ok(frame) => frame,
						Err(e) => {
							warn!("malformed frame on pipe carrier {name}: {e}");
							break;
						}
					};
					let Some(shared) = shared.upgrade() else {
						return;
					};
					shared.update(|state| state.session.handle(frame, Instant::now()));
				}
				if let Some(shared) = shared.upgrade() {
					shared.carrier_lost(id);
				}
			}
		});
		let tasks = vec![writer_task.abort_handle(), reader_task.abort_handle()];
		let mut state = self.state.lock().expect("not poisoned");
		match state.streams.get_mut(&id) {
			Some(carrier) => carrier.tasks = tasks,
			None => tasks.iter().for_each(AbortHandle::abort),
		}
	}
}

struct SessionStream(Arc<Shared>);

impl AsyncRead for SessionStream {
	fn poll_read(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		let mut state = self.0.state.lock().expect("not poisoned");
		match state
			.session
			.read(buf.initialize_unfilled(), Instant::now())
		{
			Read::Data(n) => {
				buf.advance(n);
				drop(state);
				self.0.wake.notify_one();
				Poll::Ready(Ok(()))
			}
			Read::Eof => Poll::Ready(Ok(())),
			Read::Blocked => {
				state.read_waker = Some(cx.waker().clone());
				Poll::Pending
			}
			Read::Failed(error) => {
				Poll::Ready(Err(io::Error::new(io::ErrorKind::ConnectionReset, error)))
			}
		}
	}
}

impl AsyncWrite for SessionStream {
	fn poll_write(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<io::Result<usize>> {
		let mut state = self.0.state.lock().expect("not poisoned");
		match state.session.write(buf) {
			Write::Wrote(n) => {
				drop(state);
				self.0.wake.notify_one();
				Poll::Ready(Ok(n))
			}
			Write::Blocked => {
				state.write_waker = Some(cx.waker().clone());
				Poll::Pending
			}
			Write::Stopped => Poll::Ready(Err(io::Error::new(
				io::ErrorKind::BrokenPipe,
				"the peer stopped reading",
			))),
			Write::Failed(error) => {
				Poll::Ready(Err(io::Error::new(io::ErrorKind::ConnectionReset, error)))
			}
		}
	}
	fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Poll::Ready(Ok(()))
	}
	fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		self.0.update(|state| state.session.finish());
		Poll::Ready(Ok(()))
	}
}

impl Drop for SessionStream {
	fn drop(&mut self) {
		self.0.update(|state| state.session.close());
	}
}

pub(crate) fn spawn<C: Config>(shared: Arc<Shared>, link: Link<C>) {
	tokio::spawn(drive(shared, link));
}

async fn drive<C: Config>(shared: Arc<Shared>, link: Link<C>) {
	let flow = flow_of(&link.key);
	let mut closed_at: Option<Instant> = None;
	loop {
		let notified = shared.wake.notified();
		tokio::pin!(notified);
		notified.as_mut().enable();
		let now = Instant::now();
		let Some(rpc) = link.rpc.upgrade() else {
			break;
		};
		let (outbox, opens) = {
			let inner = rpc.read().expect("read");
			let opens = if link.key.role == Role::Offerer {
				inner.pipe_carriers_to_open(&link.key.peer)
			} else {
				Vec::new()
			};
			(inner.outbox_for(&link.key.peer), opens)
		};
		drop(rpc);
		let mut to_open = Vec::new();
		let (deadline, failed, closed) = {
			let mut guard = shared.state.lock().expect("not poisoned");
			let state = &mut *guard;
			for (name, rank, carrier) in opens {
				let attached = state.streams.values().any(|s| s.name == name);
				let backing_off = state
					.open_failed
					.get(name)
					.is_some_and(|failed| now < *failed + OPEN_RETRY);
				if !attached && !backing_off && state.opening.insert(name) {
					to_open.push((name, rank, carrier));
				}
			}
			if state.session.poll_timeout().is_some_and(|t| t <= now) {
				state.session.handle_timeout(now);
			}
			loop {
				let streams = &state.streams;
				let outbox = &outbox;
				let writable = |c: CarrierId| {
					if c == INBAND {
						outbox.as_ref().is_some_and(|o| o.bulk_writable(flow))
					} else {
						streams
							.get(&c)
							.is_some_and(|s| !s.tx.is_closed() && s.tx.capacity() > 0)
					}
				};
				let Some((carrier, frame)) = state.session.poll_transmit(now, &writable) else {
					break;
				};
				if carrier == INBAND {
					let outbox = outbox.as_ref().expect("inband is writable");
					let lane = match frame {
						Frame::Data { .. } | Frame::Probe { .. } | Frame::Blocked { .. } => {
							Lane::Bulk(flow)
						}
						_ => Lane::Control,
					};
					let message = internal::pipe_frame(
						&link.key.peer,
						link.key.id,
						link.key.role == Role::Offerer,
						&frame,
					)
					.message;
					let _ = outbox.route(message, Addressing::Local(&link.key.peer), lane);
				} else if let Some(stream) = state.streams.get(&carrier) {
					let _ = stream.tx.try_send(frame);
				}
			}
			state.dispatch();
			(
				state.session.poll_timeout(),
				state.session.failure().is_some(),
				state.session.is_closed(),
			)
		};
		for (name, rank, carrier) in to_open {
			spawn_open(&shared, &link, name, rank, carrier);
		}
		if failed {
			break;
		}
		if closed {
			let at = *closed_at.get_or_insert(now);
			if now >= at + LINGER {
				break;
			}
		}
		let deadline = [deadline, closed_at.map(|at| at + LINGER)]
			.into_iter()
			.flatten()
			.min();
		let budget = outbox.filter(|o| !o.bulk_writable(flow));
		tokio::select! {
			biased;
			_ = notified => {}
			_ = async {
				match deadline {
					Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
					None => std::future::pending().await,
				}
			} => {}
			_ = async {
				match &budget {
					Some(outbox) => outbox.budget_freed(flow).await,
					None => std::future::pending().await,
				}
			} => {}
		}
	}
	if let Some(rpc) = link.rpc.upgrade() {
		rpc.write().expect("write").remove_session(&link.key);
	}
	shared.update(|state| state.streams.clear());
}

fn spawn_open<C: Config>(
	shared: &Arc<Shared>,
	link: &Link<C>,
	name: &'static str,
	rank: u8,
	carrier: Arc<dyn PipeCarrier<C>>,
) {
	let shared = shared.clone();
	let rpc = link.rpc.clone();
	let peer = link.key.peer.clone();
	let id = link.key.id;
	let hint = link.hint.clone();
	tokio::spawn(async move {
		let opened = async {
			let mut stream = carrier.open(&peer, &hint).await?;
			write_hello(&mut stream, id).await?;
			Ok::<_, io::Error>(stream)
		}
		.await;
		match opened {
			Ok(stream) => {
				let usable = rpc
					.upgrade()
					.is_some_and(|rpc| rpc.read().expect("read").pipe_carrier_usable(name, &peer));
				shared.attach(name, rank, usable, stream, BytesMut::new());
			}
			Err(e) => {
				debug!("pipe carrier {name} to {peer:?} could not open: {e}");
				shared.update(|state| {
					state.opening.remove(name);
					state.open_failed.insert(name, Instant::now());
				});
			}
		}
	});
}

async fn write_hello(stream: &mut PipeStream, id: ResourceId) -> io::Result<()> {
	let mut output = pds::Output::new();
	pipe_carrier_hello::serialize(
		&PipeCarrierHello {
			id: id.0,
			from_offerer: true,
		},
		&mut output,
	)
	.map_err(io::Error::other)?;
	write_frame(stream, &output.into_inner()).await
}

pub(crate) async fn read_hello(
	stream: &mut PipeStream,
	buf: &mut BytesMut,
) -> io::Result<PipeCarrierHello> {
	let bytes = read_frame(stream, buf).await?.ok_or_else(|| {
		io::Error::new(
			io::ErrorKind::UnexpectedEof,
			"carrier closed before its hello",
		)
	})?;
	decode_body(&bytes, pipe_carrier_hello::deserialize).map_err(io::Error::other)
}

async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, bytes: &[u8]) -> io::Result<()> {
	let mut output = pds::Output::new();
	view::carrier_frame::serialize(&bytes, &mut output).map_err(io::Error::other)?;
	writer.write_all(&output.into_inner()).await?;
	writer.flush().await
}

async fn read_frame<R: AsyncRead + Unpin>(
	reader: &mut R,
	buf: &mut BytesMut,
) -> io::Result<Option<Bytes>> {
	loop {
		if !buf.is_empty() {
			let mut input = pds::Input::new(buf);
			match view::carrier_frame::deserialize(&mut input) {
				Ok(payload) => {
					let payload_len = payload.len();
					if payload_len > MAX_FRAME_BYTES {
						return Err(io::Error::new(
							io::ErrorKind::InvalidData,
							"frame too large",
						));
					}
					let consumed = input.offset();
					let payload_start = consumed - payload_len;
					let frame = buf.split_to(consumed).freeze();
					return Ok(Some(frame.slice(payload_start..consumed)));
				}
				Err(pds::Error::NotEnoughData) => {
					let needed = input.needed();
					if needed.saturating_sub(input.offset()) > MAX_FRAME_BYTES {
						return Err(io::Error::new(
							io::ErrorKind::InvalidData,
							"frame too large",
						));
					}
					let extra = needed.saturating_sub(buf.len()).clamp(4096, 64 * 1024);
					buf.reserve(extra);
				}
				Err(e) => {
					return Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string()));
				}
			}
		} else {
			buf.reserve(4096);
		}
		if reader.read_buf(buf).await? == 0 {
			if buf.is_empty() {
				return Ok(None);
			}
			return Err(io::ErrorKind::UnexpectedEof.into());
		}
	}
}

#[cfg(test)]
mod tests {
	use std::io::Cursor;

	use super::*;

	#[tokio::test]
	async fn carrier_frame_round_trip_coalesced_and_oversized() {
		let mut wire = Vec::new();
		write_frame(&mut wire, b"hello").await.unwrap();
		write_frame(&mut wire, b"world!").await.unwrap();

		// Both frames coalesced in a single buffer: read_frame preserves tail bytes.
		let mut cursor = Cursor::new(wire);
		let mut buf = BytesMut::new();
		assert_eq!(
			read_frame(&mut cursor, &mut buf).await.unwrap(),
			Some(Bytes::from_static(b"hello"))
		);
		assert!(!buf.is_empty());
		assert_eq!(
			read_frame(&mut cursor, &mut buf).await.unwrap(),
			Some(Bytes::from_static(b"world!"))
		);
		assert_eq!(read_frame(&mut cursor, &mut buf).await.unwrap(), None);

		// Oversized length prefix is rejected immediately without allocating payload.
		let mut oversized = pds::Output::new();
		pds::protobuf::write_varint(&mut oversized, (MAX_FRAME_BYTES + 1) as u64);
		let mut cursor = Cursor::new(oversized.into_inner());
		let mut buf = BytesMut::new();
		let err = read_frame(&mut cursor, &mut buf).await.unwrap_err();
		assert_eq!(err.kind(), io::ErrorKind::InvalidData);
	}
}
