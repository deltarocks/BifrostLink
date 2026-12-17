use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::{Buf, BytesMut};
use futures::Stream;
use futures::stream::{self, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::context::{DecodeBacking, EncodeSink};
use crate::error::{StreamClosed, StreamError, TrySendError};
use crate::generated::view;
use crate::pds;
use crate::pipe::{self, Pipe};

const MAX_ITEM_BYTES: usize = 64 * 1024 * 1024;
const MAX_ABORT_BYTES: usize = 64 * 1024;
const INITIAL_READ_CAP: usize = 8 * 1024;
const MAX_RETAINED_CAP: usize = 256 * 1024;
const PIPE_HINT: &str = "bifrostlink:iterator";

type DecodeFn<T> = Arc<dyn Fn(&mut pds::BytesInput) -> pds::Result<T> + Send + Sync>;

enum ChannelItem<T> {
	Item(T),
	Abort(String),
}

enum InputStreamState<T> {
	LocalStream(Pin<Box<dyn Stream<Item = T> + Send>>),
	LocalChannel(mpsc::Receiver<ChannelItem<T>>),
	RemoteUnconnected { pipe: Pipe, decode: DecodeFn<T> },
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
		self.tx
			.try_send(ChannelItem::Item(item))
			.map_err(|e| match e {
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

fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
	if s.len() <= max_bytes {
		return s;
	}
	let mut end = max_bytes;
	while !s.is_char_boundary(end) {
		end -= 1;
	}
	&s[..end]
}

async fn write_frame<W: AsyncWrite + Unpin>(
	writer: &mut W,
	frame: &view::IteratorFrame<'_>,
) -> std::io::Result<()> {
	let mut out = pds::Output::new();
	view::iterator_frame::serialize(frame, &mut out).map_err(std::io::Error::other)?;
	writer.write_all(&out.into_inner()).await?;
	writer.flush().await
}

async fn write_end<W: AsyncWrite + Unpin>(writer: &mut W) -> std::io::Result<()> {
	write_frame(writer, &view::IteratorFrame::End).await?;
	writer.shutdown().await
}

async fn write_abort<W: AsyncWrite + Unpin>(writer: &mut W, reason: &str) -> std::io::Result<()> {
	let clipped = truncate_utf8(reason, MAX_ABORT_BYTES);
	write_frame(writer, &view::IteratorFrame::Abort(clipped)).await?;
	writer.shutdown().await
}

async fn pump_stream<T, E>(
	local: Pipe,
	mut stream: Pin<Box<dyn Stream<Item = T> + Send>>,
	encode: E,
) where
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
		let payload = output.into_inner();
		if let Err(e) = write_frame(&mut io, &view::IteratorFrame::Item(&payload)).await {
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
				let payload = output.into_inner();
				if let Err(e) = write_frame(&mut io, &view::IteratorFrame::Item(&payload)).await {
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

enum RecvState<T> {
	Init(Pipe, DecodeFn<T>),
	Reading(pipe::PipeStream, BytesMut, DecodeFn<T>),
	Done,
}

fn remote_stream<T: Send + 'static>(
	pipe: Pipe,
	decode: DecodeFn<T>,
) -> impl Stream<Item = Result<T, StreamError>> + Send {
	stream::unfold(RecvState::Init(pipe, decode), |state| async move {
		let (mut io, mut buf, decode) = match state {
			RecvState::Init(pipe, decode) => match pipe.connect().await {
				Ok(io) => (io, BytesMut::with_capacity(INITIAL_READ_CAP), decode),
				Err(e) => return Some((Err(StreamError::Io(e)), RecvState::Done)),
			},
			RecvState::Reading(io, buf, decode) => (io, buf, decode),
			RecvState::Done => return None,
		};

		loop {
			let mut input = pds::Input::new(&buf);
			match view::iterator_frame::deserialize(&mut input) {
				Ok(frame) => {
					let consumed = input.offset();
					let outcome = match frame {
						view::IteratorFrame::End => None,
						view::IteratorFrame::Abort(reason) => {
							if reason.len() > MAX_ABORT_BYTES {
								Some(Err(StreamError::Protocol(
									"abort reason exceeds limit".into(),
								)))
							} else {
								Some(Err(StreamError::Aborted(reason.to_owned())))
							}
						}
						view::IteratorFrame::Item(payload) => {
							if payload.len() > MAX_ITEM_BYTES {
								Some(Err(StreamError::Protocol(format!(
									"stream item length {} exceeds maximum {MAX_ITEM_BYTES}",
									payload.len()
								))))
							} else {
								match crate::decode_shared(
									&bytes::Bytes::copy_from_slice(payload),
									|input| decode(input),
								) {
									Ok(item) => Some(Ok(item)),
									Err(e) => Some(Err(StreamError::Decode(e))),
								}
							}
						}
					};
					buf.advance(consumed);
					if buf.is_empty() && buf.capacity() > MAX_RETAINED_CAP {
						buf = BytesMut::with_capacity(INITIAL_READ_CAP);
					}
					return match outcome {
						None => None,
						Some(Ok(item)) => Some((Ok(item), RecvState::Reading(io, buf, decode))),
						Some(Err(e)) => Some((Err(e), RecvState::Done)),
					};
				}
				Err(pds::Error::NotEnoughData) => {
					let needed = input.needed();
					let payload_needed = needed.saturating_sub(input.offset());
					if payload_needed > MAX_ITEM_BYTES {
						return Some((
							Err(StreamError::Protocol(format!(
								"stream item length {payload_needed} exceeds maximum {MAX_ITEM_BYTES}"
							))),
							RecvState::Done,
						));
					}
					let extra = needed.saturating_sub(buf.len()).clamp(4096, 64 * 1024);
					buf.reserve(extra);
					match io.read_buf(&mut buf).await {
						Ok(0) => return Some((Err(StreamError::Truncated), RecvState::Done)),
						Ok(_) => {}
						Err(e) => return Some((Err(StreamError::Io(e)), RecvState::Done)),
					}
				}
				Err(e) => {
					return Some((
						Err(StreamError::Protocol(format!("invalid stream frame: {e}"))),
						RecvState::Done,
					));
				}
			}
		}
	})
}

pub mod wire {
	use super::*;

	pub fn serialize<T: Send + 'static, S: EncodeSink>(
		stream: &InputStream<T>,
		output: &mut pds::Output<S>,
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
				let Some((local, remote)) =
					output.sink_mut().encode_context().make_pipe_pair(PIPE_HINT)
				else {
					warn!("InputStream can only be serialized inside a bifrostlink message");
					return Err(pds::Error::InvalidValue);
				};
				pipe::wire::serialize(&remote, output)?;
				output
					.sink_mut()
					.encode_context()
					.push_pump(Box::pin(pump_stream(local, s, encode)));
				Ok(())
			}
			InputStreamState::LocalChannel(rx) => {
				let Some((local, remote)) =
					output.sink_mut().encode_context().make_pipe_pair(PIPE_HINT)
				else {
					warn!("InputStream can only be serialized inside a bifrostlink message");
					return Err(pds::Error::InvalidValue);
				};
				pipe::wire::serialize(&remote, output)?;
				output
					.sink_mut()
					.encode_context()
					.push_pump(Box::pin(pump_channel(local, rx, encode)));
				Ok(())
			}
			InputStreamState::RemoteUnconnected { pipe, .. } => {
				pipe::wire::serialize(&pipe, output)
			}
			InputStreamState::RemoteStream(_) | InputStreamState::Done => {
				warn!("InputStream cannot be serialized after polling has started");
				Err(pds::Error::InvalidValue)
			}
		}
	}

	pub fn deserialize<T: Send + 'static, B: pds::Backing<'static> + DecodeBacking>(
		input: &mut pds::Input<'static, B>,
		decode: impl Fn(&mut pds::BytesInput) -> pds::Result<T> + Send + Sync + 'static,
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
		// Pipes are dynamically ticketed on serialize.
		0
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn iterator_frame_round_trip_and_oversized_shortfall() {
		let mut out = pds::Output::new();
		view::iterator_frame::serialize(&view::IteratorFrame::Item(b"hello"), &mut out).unwrap();
		view::iterator_frame::serialize(&view::IteratorFrame::Abort("boom"), &mut out).unwrap();
		view::iterator_frame::serialize(&view::IteratorFrame::End, &mut out).unwrap();
		let wire = out.into_inner();

		let mut input = pds::Input::new(&wire);
		assert_eq!(
			view::iterator_frame::deserialize(&mut input).unwrap(),
			view::IteratorFrame::Item(b"hello")
		);
		assert_eq!(
			view::iterator_frame::deserialize(&mut input).unwrap(),
			view::IteratorFrame::Abort("boom")
		);
		assert_eq!(
			view::iterator_frame::deserialize(&mut input).unwrap(),
			view::IteratorFrame::End
		);
		assert_eq!(input.remaining(), 0);

		// Oversized length prefix (MAX_ITEM_BYTES + 1) reports exact needed shortfall immediately.
		let mut oversized = pds::Output::new();
		oversized.write(&[0x00]); // item tag
		pds::protobuf::write_varint(&mut oversized, (MAX_ITEM_BYTES + 1) as u64);
		let bytes = oversized.into_inner();
		let mut input = pds::Input::new(&bytes);
		assert!(matches!(
			view::iterator_frame::deserialize(&mut input),
			Err(pds::Error::NotEnoughData)
		));
		assert_eq!(
			input.needed().saturating_sub(input.offset()),
			MAX_ITEM_BYTES + 1
		);
	}

	#[test]
	fn truncate_utf8_respects_char_boundaries() {
		let s = "ab🦀cd";
		assert_eq!(truncate_utf8(s, 3), "ab");
		assert_eq!(truncate_utf8(s, 5), "ab");
		assert_eq!(truncate_utf8(s, 6), "ab🦀");
	}
}
