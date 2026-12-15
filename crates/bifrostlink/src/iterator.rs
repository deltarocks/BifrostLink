use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::Stream;
use futures::stream::{self, StreamExt};
use pds_bytes_runtime::protobuf::write_varint;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::error::{StreamClosed, StreamError, TrySendError};
use crate::pipe::{self, Pipe};
use crate::{decode_body, pds, resource};

const TAG_ITEM: u8 = 0x00;
const TAG_END: u8 = 0x01;
const TAG_ABORT: u8 = 0x02;

const MAX_ITEM_BYTES: usize = 64 * 1024 * 1024;
const MAX_ABORT_BYTES: usize = 64 * 1024;
const PIPE_HINT: &str = "bifrostlink:iterator";

type DecodeFn<T> = Arc<dyn Fn(&mut pds::Input<'_>) -> pds::Result<T> + Send + Sync>;

enum ChannelItem<T> {
	Item(T),
	Abort(String),
}

enum InputStreamState<T> {
	LocalStream(Pin<Box<dyn Stream<Item = T> + Send>>),
	LocalChannel(mpsc::Receiver<ChannelItem<T>>),
	RemoteUnconnected {
		pipe: Pipe,
		decode: DecodeFn<T>,
	},
	RemoteStream(Pin<Box<dyn Stream<Item = Result<T, StreamError>> + Send>>),
	Done,
}

/// An incoming or outgoing stream of typed items carried over a BifrostLink pipe.
///
/// Construct on the client side via [`InputStream::from_stream`], [`InputStream::from_iter`],
/// [`InputStream::empty`], or [`InputStream::channel`]. Consume on the server side via
/// [`InputStream::next`] or [`futures::Stream`].
pub struct InputStream<T> {
	inner: Mutex<Option<InputStreamState<T>>>,
}

impl<T> fmt::Debug for InputStream<T> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("InputStream").finish_non_exhaustive()
	}
}

impl<T: Send + 'static> InputStream<T> {
	/// Wrap any `Send + 'static` [`futures::Stream`] of items.
	pub fn from_stream<S>(s: S) -> Self
	where
		S: Stream<Item = T> + Send + 'static,
	{
		Self {
			inner: Mutex::new(Some(InputStreamState::LocalStream(Box::pin(s)))),
		}
	}

	/// Wrap any `Send + 'static` iterator of items.
	pub fn from_iter<I>(iter: I) -> Self
	where
		I: IntoIterator<Item = T>,
		I::IntoIter: Send + 'static,
	{
		Self::from_stream(stream::iter(iter))
	}

	/// Create an empty input stream that immediately ends cleanly.
	pub fn empty() -> Self {
		Self::from_stream(stream::empty())
	}

	/// Create a bounded interactive channel pair `(StreamSender<T>, InputStream<T>)`.
	pub fn channel(capacity: usize) -> (StreamSender<T>, Self) {
		let (tx, rx) = mpsc::channel(capacity.max(1));
		(
			StreamSender { tx },
			Self {
				inner: Mutex::new(Some(InputStreamState::LocalChannel(rx))),
			},
		)
	}

	/// Pull the next item from the stream.
	///
	/// On a received stream, the underlying pipe is lazily connected on the first call.
	pub async fn next(&mut self) -> Option<Result<T, StreamError>> {
		StreamExt::next(self).await
	}
}

impl<T: Send + 'static> Stream for InputStream<T> {
	type Item = Result<T, StreamError>;

	fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
		let mut guard = self.inner.lock().expect("not poisoned");
		let Some(state) = guard.as_mut() else {
			return Poll::Ready(None);
		};
		if matches!(state, InputStreamState::RemoteUnconnected { .. }) {
			let Some(InputStreamState::RemoteUnconnected { pipe, decode }) = guard.take() else {
				unreachable!();
			};
			*guard = Some(InputStreamState::RemoteStream(Box::pin(remote_stream(
				pipe, decode,
			))));
		}
		match guard.as_mut().expect("present") {
			InputStreamState::LocalStream(s) => match s.as_mut().poll_next(cx) {
				Poll::Ready(Some(v)) => Poll::Ready(Some(Ok(v))),
				Poll::Ready(None) => {
					*guard = Some(InputStreamState::Done);
					Poll::Ready(None)
				}
				Poll::Pending => Poll::Pending,
			},
			InputStreamState::LocalChannel(rx) => match rx.poll_recv(cx) {
				Poll::Ready(Some(ChannelItem::Item(v))) => Poll::Ready(Some(Ok(v))),
				Poll::Ready(Some(ChannelItem::Abort(reason))) => {
					*guard = Some(InputStreamState::Done);
					Poll::Ready(Some(Err(StreamError::Aborted(reason))))
				}
				Poll::Ready(None) => {
					*guard = Some(InputStreamState::Done);
					Poll::Ready(None)
				}
				Poll::Pending => Poll::Pending,
			},
			InputStreamState::RemoteStream(s) => match s.as_mut().poll_next(cx) {
				Poll::Ready(None) => {
					*guard = Some(InputStreamState::Done);
					Poll::Ready(None)
				}
				other => other,
			},
			InputStreamState::Done => Poll::Ready(None),
			InputStreamState::RemoteUnconnected { .. } => unreachable!(),
		}
	}
}

/// Sender half of [`InputStream::channel`].
///
/// Dropping all clones closes the stream cleanly (writing an explicit end-of-stream marker).
pub struct StreamSender<T> {
	tx: mpsc::Sender<ChannelItem<T>>,
}

impl<T> Clone for StreamSender<T> {
	fn clone(&self) -> Self {
		Self {
			tx: self.tx.clone(),
		}
	}
}

impl<T> fmt::Debug for StreamSender<T> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("StreamSender").finish_non_exhaustive()
	}
}

impl<T> StreamSender<T> {
	/// Send an item, awaiting capacity if the channel is full.
	pub async fn send(&self, item: T) -> Result<(), StreamClosed> {
		self.tx
			.send(ChannelItem::Item(item))
			.await
			.map_err(|_| StreamClosed)
	}

	/// Try to send an item without awaiting.
	pub fn try_send(&self, item: T) -> Result<(), TrySendError<T>> {
		self.tx.try_send(ChannelItem::Item(item)).map_err(|e| match e {
			mpsc::error::TrySendError::Full(ChannelItem::Item(v)) => TrySendError::Full(v),
			mpsc::error::TrySendError::Closed(ChannelItem::Item(v)) => TrySendError::Closed(v),
			_ => unreachable!(),
		})
	}

	/// Abort the stream with a human-readable reason, notifying the receiver.
	pub async fn abort(self, reason: impl Into<String>) {
		let _ = self.tx.send(ChannelItem::Abort(reason.into())).await;
	}

	/// Returns `true` if the receiving stream has been dropped or closed.
	pub fn is_closed(&self) -> bool {
		self.tx.is_closed()
	}
}

async fn write_frame<W: AsyncWrite + Unpin>(
	writer: &mut W,
	tag: u8,
	payload: &[u8],
) -> std::io::Result<()> {
	let mut header = pds::Output::new();
	header.write(&[tag]);
	write_varint(&mut header, payload.len() as u64);
	writer.write_all(&header.into_inner()).await?;
	if !payload.is_empty() {
		writer.write_all(payload).await?;
	}
	writer.flush().await
}

async fn write_end<W: AsyncWrite + Unpin>(writer: &mut W) -> std::io::Result<()> {
	writer.write_all(&[TAG_END]).await?;
	writer.flush().await?;
	writer.shutdown().await
}

async fn write_abort<W: AsyncWrite + Unpin>(writer: &mut W, reason: &str) -> std::io::Result<()> {
	let bytes = reason.as_bytes();
	let clipped = if bytes.len() > MAX_ABORT_BYTES {
		&bytes[..MAX_ABORT_BYTES]
	} else {
		bytes
	};
	write_frame(writer, TAG_ABORT, clipped).await?;
	writer.shutdown().await
}

async fn pump_stream<T, E>(local: Pipe, mut stream: Pin<Box<dyn Stream<Item = T> + Send>>, encode: E)
where
	T: Send + 'static,
	E: Fn(&T, &mut pds::Output) -> pds::Result<()> + Send + Sync + 'static,
{
	let mut io = match local.connect().await {
		Ok(io) => io,
		Err(e) => {
			debug!("input stream pipe did not connect: {e}");
			return;
		}
	};
	while let Some(item) = stream.next().await {
		let mut output = pds::Output::new();
		if let Err(e) = encode(&item, &mut output) {
			let _ = write_abort(&mut io, &format!("encode error: {e}")).await;
			return;
		}
		if let Err(e) = write_frame(&mut io, TAG_ITEM, &output.into_inner()).await {
			debug!("input stream write stopped: {e}");
			return;
		}
	}
	let _ = write_end(&mut io).await;
}

async fn pump_channel<T, E>(local: Pipe, mut rx: mpsc::Receiver<ChannelItem<T>>, encode: E)
where
	T: Send + 'static,
	E: Fn(&T, &mut pds::Output) -> pds::Result<()> + Send + Sync + 'static,
{
	let mut io = match local.connect().await {
		Ok(io) => io,
		Err(e) => {
			debug!("input stream channel pipe did not connect: {e}");
			return;
		}
	};
	while let Some(msg) = rx.recv().await {
		match msg {
			ChannelItem::Item(item) => {
				let mut output = pds::Output::new();
				if let Err(e) = encode(&item, &mut output) {
					let _ = write_abort(&mut io, &format!("encode error: {e}")).await;
					return;
				}
				if let Err(e) = write_frame(&mut io, TAG_ITEM, &output.into_inner()).await {
					debug!("input stream channel write stopped: {e}");
					return;
				}
			}
			ChannelItem::Abort(reason) => {
				let _ = write_abort(&mut io, &reason).await;
				return;
			}
		}
	}
	let _ = write_end(&mut io).await;
}

async fn read_varint_async<R: AsyncRead + Unpin>(reader: &mut R) -> Result<u64, StreamError> {
	let mut out = 0u64;
	for i in 0..10 {
		let mut b = [0u8; 1];
		match reader.read_exact(&mut b).await {
			Ok(_) => {}
			Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
				return Err(StreamError::Truncated);
			}
			Err(e) => return Err(StreamError::Io(e)),
		}
		out |= u64::from(b[0] & 0x7f) << (7 * i);
		if b[0] & 0x80 == 0 {
			return Ok(out);
		}
	}
	Err(StreamError::Protocol("varint overflow in stream frame".into()))
}

enum RecvState<T> {
	Init(Pipe, DecodeFn<T>),
	Reading(BufReader<pipe::PipeStream>, DecodeFn<T>),
	Done,
}

fn remote_stream<T: Send + 'static>(
	pipe: Pipe,
	decode: DecodeFn<T>,
) -> impl Stream<Item = Result<T, StreamError>> + Send {
	stream::unfold(RecvState::Init(pipe, decode), |state| async move {
		let (mut reader, decode) = match state {
			RecvState::Init(pipe, decode) => match pipe.connect().await {
				Ok(io) => (BufReader::new(io), decode),
				Err(e) => return Some((Err(StreamError::Io(e)), RecvState::Done)),
			},
			RecvState::Reading(reader, decode) => (reader, decode),
			RecvState::Done => return None,
		};

		let mut tag = [0u8; 1];
		match reader.read_exact(&mut tag).await {
			Ok(_) => {}
			Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
				return Some((Err(StreamError::Truncated), RecvState::Done));
			}
			Err(e) => return Some((Err(StreamError::Io(e)), RecvState::Done)),
		}

		match tag[0] {
			TAG_END => None,
			TAG_ABORT => {
				let len = match read_varint_async(&mut reader).await {
					Ok(v) => v,
					Err(e) => return Some((Err(e), RecvState::Done)),
				};
				let Ok(len) = usize::try_from(len) else {
					return Some((
						Err(StreamError::Protocol("abort reason too large".into())),
						RecvState::Done,
					));
				};
				if len > MAX_ABORT_BYTES {
					return Some((
						Err(StreamError::Protocol("abort reason exceeds limit".into())),
						RecvState::Done,
					));
				}
				let mut buf = vec![0u8; len];
				if let Err(e) = reader.read_exact(&mut buf).await {
					let err = if e.kind() == std::io::ErrorKind::UnexpectedEof {
						StreamError::Truncated
					} else {
						StreamError::Io(e)
					};
					return Some((Err(err), RecvState::Done));
				}
				let reason = String::from_utf8_lossy(&buf).into_owned();
				Some((Err(StreamError::Aborted(reason)), RecvState::Done))
			}
			TAG_ITEM => {
				let len = match read_varint_async(&mut reader).await {
					Ok(v) => v,
					Err(e) => return Some((Err(e), RecvState::Done)),
				};
				let Ok(len) = usize::try_from(len) else {
					return Some((
						Err(StreamError::Protocol("item length overflow".into())),
						RecvState::Done,
					));
				};
				if len > MAX_ITEM_BYTES {
					return Some((
						Err(StreamError::Protocol(format!(
							"stream item length {len} exceeds maximum {MAX_ITEM_BYTES}"
						))),
						RecvState::Done,
					));
				}
				let mut buf = vec![0u8; len];
				if let Err(e) = reader.read_exact(&mut buf).await {
					let err = if e.kind() == std::io::ErrorKind::UnexpectedEof {
						StreamError::Truncated
					} else {
						StreamError::Io(e)
					};
					return Some((Err(err), RecvState::Done));
				}
				match decode_body(&buf, |input| decode(input)) {
					Ok(item) => Some((Ok(item), RecvState::Reading(reader, decode))),
					Err(e) => Some((Err(StreamError::Decode(e)), RecvState::Done)),
				}
			}
			other => Some((
				Err(StreamError::Protocol(format!(
					"unknown stream frame tag {other:#04x}"
				))),
				RecvState::Done,
			)),
		}
	})
}

pub mod wire {
	use super::*;

	pub fn serialize<T: Send + 'static>(
		stream: &InputStream<T>,
		output: &mut pds::Output,
		encode: impl Fn(&T, &mut pds::Output) -> pds::Result<()> + Send + Sync + 'static,
	) -> pds::Result<()> {
		let state = stream
			.inner
			.lock()
			.ok()
			.and_then(|mut g| g.take())
			.ok_or_else(|| {
				warn!("InputStream already serialized or consumed");
				pds::Error::InvalidValue
			})?;
		match state {
			InputStreamState::LocalStream(s) => {
				let Some((local, remote)) = resource::make_pipe_pair(PIPE_HINT) else {
					warn!("InputStream can only be serialized inside a bifrostlink request");
					return Err(pds::Error::InvalidValue);
				};
				pipe::wire::serialize(&remote, output)?;
				if !resource::push_pump(Box::pin(pump_stream(local, s, encode))) {
					warn!("InputStream serialized outside encode context");
					return Err(pds::Error::InvalidValue);
				}
				Ok(())
			}
			InputStreamState::LocalChannel(rx) => {
				let Some((local, remote)) = resource::make_pipe_pair(PIPE_HINT) else {
					warn!("InputStream can only be serialized inside a bifrostlink request");
					return Err(pds::Error::InvalidValue);
				};
				pipe::wire::serialize(&remote, output)?;
				if !resource::push_pump(Box::pin(pump_channel(local, rx, encode))) {
					warn!("InputStream serialized outside encode context");
					return Err(pds::Error::InvalidValue);
				}
				Ok(())
			}
			InputStreamState::RemoteUnconnected { pipe, .. } => pipe::wire::serialize(&pipe, output),
			InputStreamState::RemoteStream(_) | InputStreamState::Done => {
				warn!("InputStream cannot be serialized after polling has started");
				Err(pds::Error::InvalidValue)
			}
		}
	}

	pub fn deserialize<T: Send + 'static>(
		input: &mut pds::Input<'_>,
		decode: impl Fn(&mut pds::Input<'_>) -> pds::Result<T> + Send + Sync + 'static,
	) -> pds::Result<InputStream<T>> {
		let pipe = pipe::wire::deserialize(input)?;
		Ok(InputStream {
			inner: Mutex::new(Some(InputStreamState::RemoteUnconnected {
				pipe,
				decode: Arc::new(decode),
			})),
		})
	}

	pub fn size_of<T>(_stream: &InputStream<T>) -> usize {
		// Nominal upper-bound/placeholder size; pipes are dynamically ticketed on serialize.
		0
	}
}
