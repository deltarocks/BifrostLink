use std::fmt;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc::UnboundedReceiver;

use crate::Config;
use crate::generated::{PipeCandidate, PipeHandle};
use crate::peer::DynPeer;
use crate::resource::ResourceId;

pub(crate) mod driver;
pub(crate) mod frame;
pub(crate) mod rendezvous;
pub(crate) mod session;

pub(crate) const SESSION: &str = "session";

trait Io: AsyncRead + AsyncWrite + Send {}
impl<T: AsyncRead + AsyncWrite + Send> Io for T {}

enum StreamInner {
	Session(driver::SessionStream),
	Custom(Pin<Box<dyn Io>>),
}

pub struct PipeStream(StreamInner);

impl PipeStream {
	pub fn new(io: impl AsyncRead + AsyncWrite + Send + 'static) -> Self {
		Self(StreamInner::Custom(Box::pin(io)))
	}

	pub(crate) fn from_session(session: driver::SessionStream) -> Self {
		Self(StreamInner::Session(session))
	}

	/// Abort this pipe with a reason, sending `PipeFrame::Reset` to the peer so reads/writes fail
	/// with an error rather than a clean EOF.
	pub fn abort(self, reason: impl Into<String>) {
		if let StreamInner::Session(session) = &self.0 {
			session.abort(reason.into());
		}
	}

	pub(crate) fn finish_write(&self) {
		if let StreamInner::Session(session) = &self.0 {
			session.finish_write();
		}
	}

	pub(crate) fn abandon_read(&self) {
		if let StreamInner::Session(session) = &self.0 {
			session.abandon_read();
		}
	}
}

impl fmt::Debug for PipeStream {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("PipeStream").finish_non_exhaustive()
	}
}

impl AsyncRead for PipeStream {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		match &mut self.0 {
			StreamInner::Session(s) => Pin::new(s).poll_read(cx, buf),
			StreamInner::Custom(s) => s.as_mut().poll_read(cx, buf),
		}
	}
}

impl AsyncWrite for PipeStream {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<io::Result<usize>> {
		match &mut self.0 {
			StreamInner::Session(s) => Pin::new(s).poll_write(cx, buf),
			StreamInner::Custom(s) => s.as_mut().poll_write(cx, buf),
		}
	}
	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		match &mut self.0 {
			StreamInner::Session(s) => Pin::new(s).poll_flush(cx),
			StreamInner::Custom(s) => s.as_mut().poll_flush(cx),
		}
	}
	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		match &mut self.0 {
			StreamInner::Session(s) => Pin::new(s).poll_shutdown(cx),
			StreamInner::Custom(s) => s.as_mut().poll_shutdown(cx),
		}
	}
	fn poll_write_vectored(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		bufs: &[io::IoSlice<'_>],
	) -> Poll<io::Result<usize>> {
		match &mut self.0 {
			StreamInner::Session(s) => Pin::new(s).poll_write_vectored(cx, bufs),
			StreamInner::Custom(s) => s.as_mut().poll_write_vectored(cx, bufs),
		}
	}
	fn is_write_vectored(&self) -> bool {
		match &self.0 {
			StreamInner::Session(s) => s.is_write_vectored(),
			StreamInner::Custom(s) => s.is_write_vectored(),
		}
	}
}

/// Connected read-only end of a unidirectional `pipe(read)`.
pub struct PipeReadStream(PipeStream);

impl PipeReadStream {
	pub(crate) fn from_stream(stream: PipeStream) -> Self {
		// Half-close the unused outbound direction immediately.
		stream.finish_write();
		Self(stream)
	}

	/// Abort this pipe with a reason, resetting the peer writer with an error.
	pub fn abort(self, reason: impl Into<String>) {
		self.0.abort(reason);
	}
}

impl fmt::Debug for PipeReadStream {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("PipeReadStream").finish_non_exhaustive()
	}
}

impl AsyncRead for PipeReadStream {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		Pin::new(&mut self.0).poll_read(cx, buf)
	}
}

/// Connected write-only end of a unidirectional `pipe(write)`.
pub struct PipeWriteStream(PipeStream);

impl PipeWriteStream {
	pub(crate) fn from_stream(stream: PipeStream) -> Self {
		// Stop the unused inbound direction immediately.
		stream.abandon_read();
		Self(stream)
	}

	/// Abort this transfer with an error reason so the reader sees `ConnectionReset` rather than
	/// a clean EOF.
	pub fn abort(self, reason: impl Into<String>) {
		self.0.abort(reason);
	}
}

impl fmt::Debug for PipeWriteStream {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("PipeWriteStream").finish_non_exhaustive()
	}
}

impl AsyncWrite for PipeWriteStream {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<io::Result<usize>> {
		Pin::new(&mut self.0).poll_write(cx, buf)
	}
	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.0).poll_flush(cx)
	}
	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		Pin::new(&mut self.0).poll_shutdown(cx)
	}
	fn poll_write_vectored(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		bufs: &[io::IoSlice<'_>],
	) -> Poll<io::Result<usize>> {
		Pin::new(&mut self.0).poll_write_vectored(cx, bufs)
	}
	fn is_write_vectored(&self) -> bool {
		self.0.is_write_vectored()
	}
}

pub struct PipeOffer {
	pub ticket: Vec<u8>,
	pub accept: BoxFuture<'static, io::Result<PipeStream>>,
}

pub trait PipeProvider<C: Config>: Send + Sync + 'static {
	fn offer<'a>(
		&'a self,
		_to: &'a C::Address,
		_hint: &'a str,
	) -> BoxFuture<'a, io::Result<Option<PipeOffer>>> {
		Box::pin(async { Ok(None) })
	}
	fn connect<'a>(
		&'a self,
		_from: &'a C::Address,
		_ticket: &'a [u8],
		_hint: &'a str,
	) -> BoxFuture<'a, io::Result<PipeStream>> {
		Box::pin(async {
			Err(io::Error::new(
				io::ErrorKind::Unsupported,
				"this provider only offers pipes",
			))
		})
	}
}

pub trait PipeCarrier<C: Config>: Send + Sync + 'static {
	fn open<'a>(
		&'a self,
		peer: &'a C::Address,
		hint: &'a str,
	) -> BoxFuture<'a, io::Result<PipeStream>>;
}

pub(crate) enum Outcome {
	Connected(String),
	Failed(String),
	Unreachable,
}

pub(crate) type Forget = Arc<dyn Fn() + Send + Sync>;

enum State {
	Offered {
		handle: PipeHandle,
		to: Vec<u8>,
		forget: Mutex<Option<Forget>>,
	},
	Received {
		handle: PipeHandle,
		host: Arc<dyn DynPeer>,
		armed: bool,
	},
	End {
		handle: PipeHandle,
		host: Arc<dyn DynPeer>,
		armed: AtomicBool,
	},
}

pub struct Pipe {
	state: State,
	detached: bool,
}

impl Pipe {
	/// Opt this server-created pipe out of automatic capability-scoped teardown.
	///
	/// When a pipe is returned from a capability method without calling `detach()`,
	/// releasing or revoking that capability resets the pipe session (`PipeFrame::Reset`).
	/// Calling `detach()` on the server before returning the pipe makes it independent of
	/// the capability's lifecycle (useful for factory or rendezvous handoffs).
	pub fn detach(&mut self) {
		self.detached = true;
	}

	/// Builder variant of [`Pipe::detach`].
	pub fn detached(mut self) -> Self {
		self.detached = true;
		self
	}

	pub(crate) fn offered(
		id: ResourceId,
		to: Vec<u8>,
		hint: &str,
		candidates: Vec<(String, Vec<u8>)>,
		forget: Forget,
	) -> Self {
		Self {
			state: State::Offered {
				handle: PipeHandle {
					id,
					hint: hint.to_owned(),
					candidates: candidates
						.into_iter()
						.map(|(provider, ticket)| PipeCandidate { provider, ticket })
						.collect(),
				},
				to,
				forget: Mutex::new(Some(forget)),
			},
			detached: false,
		}
	}

	pub(crate) fn end(ticket: Vec<u8>, hint: &str, host: Arc<dyn DynPeer>) -> Self {
		Self {
			state: State::End {
				handle: PipeHandle {
					id: ResourceId(0),
					hint: hint.to_owned(),
					candidates: vec![PipeCandidate {
						provider: rendezvous::RENDEZVOUS.to_owned(),
						ticket,
					}],
				},
				host,
				armed: AtomicBool::new(true),
			},
			detached: false,
		}
	}

	pub(crate) fn received(handle: PipeHandle, host: Arc<dyn DynPeer>) -> Self {
		Self {
			state: State::Received {
				handle,
				host,
				armed: true,
			},
			detached: false,
		}
	}

	pub async fn connect(mut self) -> io::Result<PipeStream> {
		if let State::End {
			handle,
			host,
			armed,
		} = &mut self.state
		{
			*armed.get_mut() = false;
			return host
				.pipe_join(&handle.candidates[0].ticket, &handle.hint)
				.await;
		}
		let State::Received {
			handle: PipeHandle {
				id,
				hint,
				candidates,
			},
			host,
			armed,
		} = &mut self.state
		else {
			return Err(io::Error::new(
				io::ErrorKind::InvalidInput,
				"only a pipe end or a pipe received from a peer can be connected",
			));
		};
		let mut errors = Vec::new();
		for PipeCandidate { provider, ticket } in candidates.iter() {
			let Some(connecting) = host.pipe_connect(*id, provider, ticket, hint) else {
				errors.push(format!("{provider}: not available here"));
				continue;
			};
			match connecting.await {
				Ok(stream) => {
					*armed = false;
					host.pipe_report(*id, Ok(provider));
					return Ok(stream);
				}
				Err(e) => errors.push(format!("{provider}: {e}")),
			}
		}
		let error = if errors.is_empty() {
			"no pipe candidates".to_owned()
		} else {
			errors.join("; ")
		};
		*armed = false;
		host.pipe_report(*id, Err(&error));
		Err(io::Error::other(error))
	}

	fn handle(&self) -> &PipeHandle {
		match &self.state {
			State::Offered { handle, .. }
			| State::Received { handle, .. }
			| State::End { handle, .. } => handle,
		}
	}

	pub(crate) fn take_offer(&self) -> Option<PipeHandle> {
		let State::Offered { forget, .. } = &self.state else {
			return None;
		};
		forget.lock().ok().and_then(|mut f| f.take())?;
		Some(self.handle().clone())
	}
}

impl fmt::Debug for Pipe {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		let handle = self.handle();
		f.debug_struct("Pipe")
			.field("id", &handle.id.0)
			.field("hint", &handle.hint)
			.field(
				"providers",
				&handle
					.candidates
					.iter()
					.map(|c| &c.provider)
					.collect::<Vec<_>>(),
			)
			.finish()
	}
}

impl Drop for Pipe {
	fn drop(&mut self) {
		match &mut self.state {
			State::Offered { forget, .. } => {
				if let Some(forget) = forget.get_mut().ok().and_then(Option::take) {
					forget()
				}
			}
			State::Received {
				handle,
				host,
				armed: true,
			} => host.pipe_report(handle.id, Err("dropped without connecting")),
			State::Received { .. } => {}
			State::End {
				handle,
				host,
				armed,
			} => {
				if *armed.get_mut() {
					host.pipe_leave(&handle.candidates[0].ticket)
				}
			}
		}
	}
}

enum Event {
	Candidate(Option<(String, io::Result<PipeStream>)>),
	Outcome(Option<Outcome>),
}

pub struct PipeAccept {
	candidates: Vec<(String, BoxFuture<'static, io::Result<PipeStream>>)>,
	outcome: UnboundedReceiver<Outcome>,
	forget: Forget,
}

impl PipeAccept {
	pub(crate) fn new(
		candidates: Vec<(String, BoxFuture<'static, io::Result<PipeStream>>)>,
		outcome: UnboundedReceiver<Outcome>,
		forget: Forget,
	) -> Self {
		Self {
			candidates,
			outcome,
			forget,
		}
	}

	pub async fn accept(mut self) -> io::Result<PipeStream> {
		let mut winner: Option<String> = None;
		let mut outcome_open = true;
		let mut last_error: Option<io::Error> = None;
		loop {
			let candidates = &mut self.candidates;
			let next = poll_fn(|cx| {
				for i in 0..candidates.len() {
					if let Poll::Ready(result) = candidates[i].1.as_mut().poll(cx) {
						let (provider, _) = candidates.swap_remove(i);
						return Poll::Ready(Some((provider, result)));
					}
				}
				if candidates.is_empty() {
					Poll::Ready(None)
				} else {
					Poll::Pending
				}
			});
			let event = tokio::select! {
				biased;
				next = next => Event::Candidate(next),
				outcome = self.outcome.recv(), if outcome_open => Event::Outcome(outcome),
			};
			match event {
				Event::Candidate(Some((provider, Ok(stream)))) => {
					if winner.as_ref().is_none_or(|w| *w == provider) {
						return Ok(stream);
					}
				}
				Event::Candidate(Some((provider, Err(e)))) => {
					let e = io::Error::new(e.kind(), format!("{provider}: {e}"));
					if winner.as_ref().is_some_and(|w| *w == provider) {
						return Err(e);
					}
					last_error = Some(e);
				}
				Event::Candidate(None) => {
					return Err(last_error.unwrap_or_else(|| {
						io::Error::other("no pipe candidate is left to accept")
					}));
				}
				Event::Outcome(Some(Outcome::Connected(provider))) => {
					self.candidates.retain(|(p, _)| *p == provider);
					if self.candidates.is_empty() {
						return Err(io::Error::other(format!(
							"peer connected over {provider}, which was not offered"
						)));
					}
					winner = Some(provider);
				}
				Event::Outcome(Some(Outcome::Failed(error))) => {
					return Err(io::Error::new(io::ErrorKind::ConnectionRefused, error));
				}
				Event::Outcome(Some(Outcome::Unreachable)) => {
					return Err(io::Error::new(
						io::ErrorKind::NotConnected,
						"peer became unreachable before connecting the pipe",
					));
				}
				Event::Outcome(None) => {
					outcome_open = false;
					if winner.is_none() {
						return Err(io::Error::new(
							io::ErrorKind::BrokenPipe,
							"pipe dropped before the peer connected",
						));
					}
				}
			}
		}
	}
}

impl fmt::Debug for PipeAccept {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("PipeAccept")
			.field(
				"providers",
				&self.candidates.iter().map(|(p, _)| p).collect::<Vec<_>>(),
			)
			.finish()
	}
}

impl Drop for PipeAccept {
	fn drop(&mut self) {
		(self.forget)()
	}
}

pub mod wire {
	use tracing::warn;

	use std::sync::atomic::Ordering;

	use super::rendezvous::RENDEZVOUS;
	use super::{Pipe, State};
	use crate::context::{DecodeBacking, EncodeSink};
	use crate::generated;
	use crate::pds::{LinkError as Error, Output, LinkResult as Result};

	pub fn serialize<S: EncodeSink>(pipe: &Pipe, output: &mut Output<S>) -> Result<()> {
		let ctx = output.sink_mut().encode_context();
		let destination = ctx.destination().map(<[u8]>::to_vec);
		let owner_cap = ctx.owner_cap();
		let encode_peer = ctx.encode_peer().cloned();
		if let State::End {
			handle,
			host,
			armed,
		} = &pipe.state
		{
			let Some(destination) = destination else {
				warn!("Pipe can only be serialized inside a bifrostlink message");
				return Err(Error::from(crate::pds::PipeNotSerializable {}));
			};
			if !armed.swap(false, Ordering::Relaxed) {
				warn!("pipe end already sent or connected");
				return Err(Error::from(crate::pds::PipeNotSerializable {}));
			}
			host.pipe_sent(&handle.candidates[0].ticket, &destination);
			return generated::pipe_handle::serialize(handle, output).map_err(Into::into);
		}
		let State::Offered {
			handle,
			to,
			forget,
		} = &pipe.state
		else {
			warn!("a received pipe can't be sent on");
			return Err(Error::from(crate::pds::PipeNotSerializable {}));
		};
		match destination.as_deref().map(|dest| dest == to.as_slice()) {
			None => {
				warn!("Pipe can only be serialized inside a bifrostlink message");
				return Err(Error::from(crate::pds::PipeNotSerializable {}));
			}
			Some(false) => {
				warn!("a pipe can only be sent to the peer it was offered to");
				return Err(Error::from(crate::pds::PipeNotSerializable {}));
			}
			Some(true) => {}
		}
		if forget.lock().ok().and_then(|mut f| f.take()).is_none() {
			warn!("pipe already sent");
			return Err(Error::from(crate::pds::PipeNotSerializable {}));
		}
		if !pipe.detached
			&& let (Some(peer), Some(cap_id)) = (encode_peer, owner_cap)
		{
			peer.pipe_register_owner_cap(handle.id, cap_id);
		}
		generated::pipe_handle::serialize(pipe.handle(), output).map_err(Into::into)
	}

	pub fn size_of(pipe: &Pipe) -> usize {
		generated::pipe_handle::size_of(pipe.handle())
	}

	pub fn deserialize<B: crate::pds::Backing<'static> + DecodeBacking>(
		input: &mut crate::pds::Input<'static, B>,
	) -> Result<Pipe> {
		let handle = generated::pipe_handle::deserialize(input)?;
		let Some(host) = input.backing().decode_context().decode_peer().cloned() else {
			warn!("Pipe can only be deserialized inside a bifrostlink message");
			return Err(Error::from(crate::pds::InvalidPipe {}));
		};
		if let [candidate] = handle.candidates.as_slice()
			&& candidate.provider == RENDEZVOUS
		{
			return Ok(Pipe::end(candidate.ticket.clone(), &handle.hint, host));
		}
		Ok(Pipe::received(handle, host))
	}
}

/// Unidirectional read-only pipe end (`pipe(read)` in PDS schemas).
#[derive(Debug)]
pub struct PipeReader(Pipe);

impl PipeReader {
	pub(crate) fn from_pipe(pipe: Pipe) -> Self {
		Self(pipe)
	}

	/// Opt this server-created pipe out of automatic capability-scoped teardown.
	pub fn detach(&mut self) {
		self.0.detach();
	}

	/// Builder variant of [`PipeReader::detach`].
	pub fn detached(mut self) -> Self {
		self.0.detach();
		self
	}

	/// Connect and return the read-only stream (`AsyncRead`).
	pub async fn connect(self) -> io::Result<PipeReadStream> {
		Ok(PipeReadStream::from_stream(self.0.connect().await?))
	}
}

/// Unidirectional write-only pipe end (`pipe(write)` in PDS schemas).
#[derive(Debug)]
pub struct PipeWriter(Pipe);

impl PipeWriter {
	pub(crate) fn from_pipe(pipe: Pipe) -> Self {
		Self(pipe)
	}

	/// Opt this server-created pipe out of automatic capability-scoped teardown.
	pub fn detach(&mut self) {
		self.0.detach();
	}

	/// Builder variant of [`PipeWriter::detach`].
	pub fn detached(mut self) -> Self {
		self.0.detach();
		self
	}

	/// Connect and return the write-only stream (`AsyncWrite` + `abort`).
	pub async fn connect(self) -> io::Result<PipeWriteStream> {
		Ok(PipeWriteStream::from_stream(self.0.connect().await?))
	}
}

/// Offerer accept handle paired with a [`PipeWriter`] sent to the remote peer.
pub struct PipeReadAccept(PipeAccept);

impl PipeReadAccept {
	pub(crate) fn from_accept(accept: PipeAccept) -> Self {
		Self(accept)
	}

	pub async fn accept(self) -> io::Result<PipeReadStream> {
		Ok(PipeReadStream::from_stream(self.0.accept().await?))
	}
}

/// Offerer accept handle paired with a [`PipeReader`] sent to the remote peer.
pub struct PipeWriteAccept(PipeAccept);

impl PipeWriteAccept {
	pub(crate) fn from_accept(accept: PipeAccept) -> Self {
		Self(accept)
	}

	pub async fn accept(self) -> io::Result<PipeWriteStream> {
		Ok(PipeWriteStream::from_stream(self.0.accept().await?))
	}
}

pub mod wire_reader {
	use super::{PipeReader, wire};
	use crate::context::{DecodeBacking, EncodeSink};
	use crate::pds::{Input, Output, LinkResult as Result};

	pub fn serialize<S: EncodeSink>(pipe: &PipeReader, output: &mut Output<S>) -> Result<()> {
		wire::serialize(&pipe.0, output)
	}

	pub fn size_of(pipe: &PipeReader) -> usize {
		wire::size_of(&pipe.0)
	}

	pub fn deserialize<B: crate::pds::Backing<'static> + DecodeBacking>(
		input: &mut Input<'static, B>,
	) -> Result<PipeReader> {
		Ok(PipeReader::from_pipe(wire::deserialize(input)?))
	}
}

pub mod wire_writer {
	use super::{PipeWriter, wire};
	use crate::context::{DecodeBacking, EncodeSink};
	use crate::pds::{Input, Output, LinkResult as Result};

	pub fn serialize<S: EncodeSink>(pipe: &PipeWriter, output: &mut Output<S>) -> Result<()> {
		wire::serialize(&pipe.0, output)
	}

	pub fn size_of(pipe: &PipeWriter) -> usize {
		wire::size_of(&pipe.0)
	}

	pub fn deserialize<B: crate::pds::Backing<'static> + DecodeBacking>(
		input: &mut Input<'static, B>,
	) -> Result<PipeWriter> {
		Ok(PipeWriter::from_pipe(wire::deserialize(input)?))
	}
}

#[cfg(test)]
mod tests {
	#[cfg(madsim)]
	use std::sync::atomic::{AtomicBool, Ordering};
	use std::sync::{Arc, Mutex};
	use std::time::Duration;

	#[cfg(madsim)]
	use bytes::Bytes;
	use tokio::io::{AsyncReadExt, AsyncWriteExt};

	use super::{Pipe, PipeStream};
	#[cfg(not(madsim))]
	use crate::testing::clock::{manual_clock, settle};
	use crate::testing::generated::test::{IoFailed, Stdio, piper};
	#[cfg(madsim)]
	use crate::testing::link;
	#[cfg(madsim)]
	use crate::testing::time::{now, sleep, timeout};
	#[cfg(madsim)]
	use crate::testing::{FailingProvider, MemCarrier};
	use crate::testing::{MemProvider, TestConfig, linked};
	#[cfg(madsim)]
	use crate::{Port, Rtt};
	use crate::{Rpc, WeakRpc};

	#[cfg(madsim)]
	const WAIT: Duration = Duration::from_secs(5);

	#[derive(Default)]
	struct Piper {
		held: Mutex<Vec<Pipe>>,
		rpc: Option<WeakRpc<TestConfig>>,
	}

	fn echo(stream: PipeStream) {
		tokio::spawn(async move {
			let (mut r, mut w) = tokio::io::split(stream);
			let _ = tokio::io::copy(&mut r, &mut w).await;
			let _ = w.shutdown().await;
		});
	}

	fn failure(e: std::io::Error) -> piper::Error {
		IoFailed {
			message: e.to_string(),
		}
		.into()
	}

	impl piper::Server<TestConfig> for Arc<Piper> {
		async fn echo(&self, _from: u32, io: Pipe) -> Result<u64, piper::Error> {
			echo(io.connect().await.map_err(failure)?);
			Ok(1)
		}
		async fn ignore(&self, _from: u32, io: Pipe) -> Result<u64, piper::Error> {
			drop(io);
			Ok(0)
		}
		async fn hold(&self, _from: u32, io: Pipe) -> Result<u64, piper::Error> {
			self.held.lock().unwrap().push(io);
			Ok(0)
		}
		async fn spawn(&self, _from: u32, stdin: Stdio) -> Result<u64, piper::Error> {
			match stdin {
				Stdio::Null => Ok(0),
				Stdio::Pipe(io) => {
					echo(io.connect().await.map_err(failure)?);
					Ok(1)
				}
			}
		}
		async fn offer(&self, from: u32) -> Result<Pipe, piper::Error> {
			let rpc = self.rpc.clone().and_then(WeakRpc::upgrade).expect("rpc");
			let (pipe, accept) = rpc.remote(from).pipe("offer").await.map_err(failure)?;
			tokio::spawn(async move {
				if let Ok(stream) = accept.accept().await {
					echo(stream);
				}
			});
			Ok(pipe)
		}
		async fn drain(&self, _from: u32, io: Pipe) -> Result<u64, piper::Error> {
			let mut stream = io.connect().await.map_err(failure)?;
			let mut got = Vec::new();
			stream.read_to_end(&mut got).await.map_err(failure)?;
			Ok(got.len() as u64)
		}
		async fn send(&self, _from: u32, io: Pipe, len: u64) -> Result<u64, piper::Error> {
			let mut stream = io.connect().await.map_err(failure)?;
			tokio::spawn(async move {
				let _ = stream.write_all(&pattern(len as usize)).await;
				let _ = stream.shutdown().await;
			});
			Ok(len)
		}
	}

	fn pattern(len: usize) -> Vec<u8> {
		(0..len).map(|i| (i * 131 + i / 7) as u8).collect()
	}

	#[cfg(madsim)]
	async fn echo_transfer(
		a: &Rpc<TestConfig>,
		to: u32,
		len: usize,
		mut progress: impl FnMut(usize),
	) -> std::io::Result<Vec<u8>> {
		let (pipe, accept) = a.remote(to).pipe("transfer").await?;
		client(a, to)
			.echo(pipe)
			.await
			.map_err(|e| std::io::Error::other(e.to_string()))?;
		let stream = timeout(WAIT, accept.accept()).await.expect("accepted")?;
		let (mut reader, mut writer) = tokio::io::split(stream);
		let data = pattern(len);
		let writing = tokio::spawn(async move {
			for chunk in data.chunks(32 << 10) {
				writer.write_all(chunk).await?;
			}
			writer.shutdown().await?;
			Ok::<_, std::io::Error>(writer)
		});
		let mut got = Vec::with_capacity(len);
		let mut buf = vec![0u8; 64 << 10];
		loop {
			let n = timeout(Duration::from_secs(20), reader.read(&mut buf))
				.await
				.map_err(|_| std::io::Error::other("transfer stalled"))??;
			if n == 0 {
				break;
			}
			got.extend_from_slice(&buf[..n]);
			progress(got.len());
		}
		let _writer = writing.await.expect("writer task")?;
		Ok(got)
	}

	fn serve(rpc: &Rpc<TestConfig>) -> Arc<Piper> {
		let piper = Arc::new(Piper {
			held: Mutex::default(),
			rpc: Some(rpc.clone().downgrade()),
		});
		piper::Server::register_endpoints(piper.clone(), rpc);
		piper
	}

	fn client(rpc: &Rpc<TestConfig>, to: u32) -> piper::Client<TestConfig> {
		piper::Client::new(rpc.remote(to))
	}

	fn with_mem() -> (Rpc<TestConfig>, Rpc<TestConfig>, MemProvider) {
		let (a, b) = linked();
		let mem = MemProvider::default();
		a.add_pipe_provider("mem", 0, mem.clone());
		b.add_pipe_provider("mem", 0, mem.clone());
		(a, b, mem)
	}

	#[cfg(madsim)]
	async fn round_trip(stream: &mut PipeStream, payload: &[u8]) -> Vec<u8> {
		stream.write_all(payload).await.expect("write");
		stream.shutdown().await.expect("shutdown");
		let mut got = Vec::new();
		timeout(WAIT, stream.read_to_end(&mut got))
			.await
			.expect("echoed")
			.expect("read");
		got
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn echo_over_provider() {
		let (a, b, _mem) = with_mem();
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("echo").await.expect("offered");
		assert_eq!(client(&a, 2).echo(pipe).await.expect("echo"), 1);
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		assert_eq!(round_trip(&mut stream, b"hello").await, b"hello");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn dropped_pipe_fails_accept() {
		let (a, b, _mem) = with_mem();
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("ignored").await.expect("offered");
		client(&a, 2).ignore(pipe).await.expect("ignore");
		let e = timeout(WAIT, accept.accept())
			.await
			.expect("settled")
			.expect_err("dropped");
		assert!(e.to_string().contains("dropped without connecting"), "{e}");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn failed_provider_falls_back_to_the_session() {
		let (a, b) = linked();
		a.add_pipe_provider("mem", 0, MemProvider::default());
		b.add_pipe_provider("mem", 0, FailingProvider);
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("failing").await.expect("offered");
		assert_eq!(client(&a, 2).echo(pipe).await.expect("echo"), 1);
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		assert_eq!(round_trip(&mut stream, b"fallback").await, b"fallback");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn unknown_provider_falls_back_to_the_session() {
		let (a, b) = linked();
		a.add_pipe_provider("mem", 0, MemProvider::default());
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("unknown").await.expect("offered");
		assert_eq!(client(&a, 2).echo(pipe).await.expect("echo"), 1);
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		assert_eq!(round_trip(&mut stream, b"skipped").await, b"skipped");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn unsent_pipe_fails_accept() {
		let (a, _b, _mem) = with_mem();
		let (pipe, accept) = a.remote(2).pipe("unsent").await.expect("offered");
		drop(pipe);
		let e = timeout(WAIT, accept.accept())
			.await
			.expect("settled")
			.expect_err("dropped");
		assert!(
			e.to_string().contains("dropped before the peer connected"),
			"{e}"
		);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn unreachable_fails_pending_accept() {
		let (a, b, _mem) = with_mem();
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("held").await.expect("offered");
		client(&a, 2).hold(pipe).await.expect("hold");
		a.remove_direct(2);
		b.remove_direct(1);
		let e = timeout(WAIT, accept.accept())
			.await
			.expect("settled")
			.expect_err("unreachable");
		assert!(e.to_string().contains("unreachable"), "{e}");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn connected_stream_survives_reconnect() {
		let (a, b, _mem) = with_mem();
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("survivor").await.expect("offered");
		client(&a, 2).echo(pipe).await.expect("echo");
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		a.remove_direct(2);
		b.remove_direct(1);
		sleep(Duration::from_millis(50)).await;
		link(&a, &b);
		assert_eq!(round_trip(&mut stream, b"still here").await, b"still here");
	}

	/// A link that can be made to lose everything without either end noticing.
	#[cfg(madsim)]
	fn silent_link() -> (Port, Port, Arc<AtomicBool>) {
		let lost = Arc::new(AtomicBool::new(false));
		let (to_b, from_a) = tokio::sync::mpsc::channel::<Bytes>(64);
		let (to_a, from_b) = tokio::sync::mpsc::channel::<Bytes>(64);
		let end = |to: tokio::sync::mpsc::Sender<Bytes>,
		           mut from: tokio::sync::mpsc::Receiver<Bytes>| {
			let lost = lost.clone();
			Port::new(move |mut outgoing, incoming| async move {
				loop {
					tokio::select! {
						message = outgoing.recv() => match message {
							Some(message) if !lost.load(Ordering::SeqCst) => {
								let _ = to.send(message).await;
							}
							Some(_) => {}
							None => return,
						},
						Some(message) = from.recv() => {
							if incoming.send(message).await.is_err() {
								return;
							}
						}
					}
				}
			})
		};
		(end(to_b, from_b), end(to_a, from_a), lost)
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn data_flows_at_once_after_a_silent_outage() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let (port_a, port_b, lost) = silent_link();
		a.add_direct(2, port_a, Rtt(0)).expect("fresh link");
		b.add_direct(1, port_b, Rtt(0)).expect("fresh link");
		assert!(a.wait_for_connection_to(2).await.is_ok());
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("silent").await.expect("offered");
		client(&a, 2).echo(pipe).await.expect("echo");
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		let mut before = [0; 6];
		stream.write_all(b"before").await.expect("written");
		stream.read_exact(&mut before).await.expect("echoed");

		lost.store(true, Ordering::SeqCst);
		for second in 0..26u8 {
			stream.write_all(&[second]).await.expect("written");
			if second == 20 {
				b.remove_direct(1);
			}
			sleep(Duration::from_secs(1)).await;
		}

		let (port_a, port_b, _lost) = silent_link();
		a.replace_direct(2, port_a, Rtt(0));
		b.replace_direct(1, port_b, Rtt(0));
		let mut echoed = [0; 26];
		timeout(Duration::from_secs(1), stream.read_exact(&mut echoed))
			.await
			.expect("at once")
			.expect("read");
		assert!(echoed.iter().copied().eq(0..26));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn a_longer_grace_outlasts_a_longer_outage() {
		for (grace, survives) in [(60, false), (600, true)] {
			let (a, b) = linked();
			a.set_pipe_grace(Duration::from_secs(grace));
			b.set_pipe_grace(Duration::from_secs(grace));
			serve(&b);
			let (pipe, accept) = a.remote(2).pipe("outage").await.expect("offered");
			client(&a, 2).echo(pipe).await.expect("echo");
			let mut stream = timeout(WAIT, accept.accept())
				.await
				.expect("accepted")
				.expect("stream");
			a.remove_direct(2);
			b.remove_direct(1);
			sleep(Duration::from_secs(300)).await;
			link(&a, &b);
			let mut answer = [0; 4];
			let answered = async {
				stream.write_all(b"back").await?;
				stream.read_exact(&mut answer).await
			}
			.await;
			assert_eq!(answered.is_ok(), survives, "{answered:?}");
			assert!(!survives || answer == *b"back");
		}
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn late_stream_after_connected_report() {
		let (a, b) = linked();
		let mem = MemProvider::default();
		a.add_pipe_provider("mem", 0, mem.clone());
		b.add_pipe_provider("mem", 0, mem.delayed(Duration::from_millis(300)));
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("late").await.expect("offered");
		client(&a, 2).echo(pipe).await.expect("echo");
		a.remove_direct(2);
		b.remove_direct(1);
		sleep(Duration::from_millis(50)).await;
		link(&a, &b);
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		assert_eq!(round_trip(&mut stream, b"late").await, b"late");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn pipe_in_response() {
		let (a, b, _mem) = with_mem();
		serve(&b);
		let pipe = client(&a, 2).offer().await.expect("offer");
		let mut stream = timeout(WAIT, pipe.connect())
			.await
			.expect("connected")
			.expect("stream");
		assert_eq!(round_trip(&mut stream, b"back").await, b"back");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn pipe_inside_a_union() {
		let (a, b, _mem) = with_mem();
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("stdin").await.expect("offered");
		assert_eq!(
			client(&a, 2).spawn(Stdio::Pipe(pipe)).await.expect("spawn"),
			1
		);
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		assert_eq!(round_trip(&mut stream, b"union").await, b"union");
	}

	#[tokio::test]
	async fn pipe_only_goes_to_its_peer() {
		let (a, _b, _mem) = with_mem();
		let (pipe, _accept) = a.remote(2).pipe("misdirected").await.expect("offered");
		client(&a, 3).echo(pipe).await.expect_err("encoding fails");
	}

	#[tokio::test]
	async fn received_pipe_is_not_sent_on() {
		let (a, b, _mem) = with_mem();
		serve(&b);
		let pipe = client(&a, 2).offer().await.expect("offer");
		client(&a, 2).echo(pipe).await.expect_err("encoding fails");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn session_needs_no_provider() {
		let (a, b) = linked();
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("session").await.expect("offered");
		assert_eq!(format!("{pipe:?}").matches("session").count(), 2);
		assert_eq!(client(&a, 2).echo(pipe).await.expect("echo"), 1);
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		assert_eq!(round_trip(&mut stream, b"inband").await, b"inband");
	}

	#[tokio::test]
	#[should_panic(expected = "already registered")]
	async fn duplicate_provider_panics() {
		let (a, _b) = linked();
		a.add_pipe_provider("mem", 0, MemProvider::default());
		a.add_pipe_provider("mem", 1, MemProvider::default());
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn session_over_two_hops() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		link(&a, &b);
		link(&b, &c);
		serve(&c);
		sleep(Duration::from_millis(100)).await;
		let got = echo_transfer(&a, 3, 1 << 20, |_| {})
			.await
			.expect("transfer");
		assert!(got == pattern(1 << 20));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn large_session_transfer_keeps_rpc_answering() {
		let (a, b) = linked();
		serve(&b);
		crate::testing::answering(&b);
		let pinger = crate::testing::pinger(&a, 2);
		let mut pinged = false;
		let got = echo_transfer(&a, 2, 8 << 20, |n| {
			if !pinged && n > 2 << 20 {
				pinged = true;
				let pinger = pinger.clone();
				tokio::spawn(async move { pinger.ping(1).await });
			}
		})
		.await
		.expect("transfer");
		assert!(got == pattern(8 << 20));
		assert_eq!(
			timeout(WAIT, pinger.ping(41))
				.await
				.expect("ping")
				.expect("pong"),
			42
		);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn dropped_accept_resets_the_connector() {
		let (a, b) = linked();
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("abandoned").await.expect("offered");
		drop(accept);
		let e = timeout(WAIT, client(&a, 2).drain(pipe))
			.await
			.expect("settled")
			.expect_err("reset");
		let msg = e.to_string();
		assert!(
			msg.contains("no such pipe") || msg.contains("abandoned"),
			"{e}"
		);
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn one_way_session_cleans_up() {
		let (a, b) = linked();
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("one way").await.expect("offered");
		assert_eq!(
			client(&a, 2).send(pipe, 300 << 10).await.expect("send"),
			300 << 10
		);
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		let mut got = Vec::new();
		timeout(WAIT, stream.read_to_end(&mut got))
			.await
			.expect("eof")
			.expect("read");
		assert!(got == pattern(300 << 10));
		drop(stream);
		sleep(Duration::from_secs(3)).await;
		for rpc in [&a, &b] {
			assert!(rpc.inner.read().unwrap().sessions_empty());
		}
	}

	#[cfg(not(madsim))]
	#[tokio::test]
	async fn closed_session_lingers_until_the_clock_is_advanced() {
		let (a, b) = linked();
		serve(&b);
		let (pipe, accept) = a.remote(2).pipe("one way").await.expect("offered");
		assert_eq!(
			client(&a, 2).send(pipe, 1 << 10).await.expect("send"),
			1 << 10
		);
		let mut stream = accept.accept().await.expect("stream");
		let mut got = Vec::new();
		stream.read_to_end(&mut got).await.expect("read");
		assert!(got == pattern(1 << 10));
		drop(stream);
		settle().await;
		manual_clock().advance(Duration::from_secs(1));
		settle().await;
		for rpc in [&a, &b] {
			assert!(!rpc.inner.read().unwrap().sessions_empty());
		}
		manual_clock().advance(Duration::from_secs(1));
		settle().await;
		for rpc in [&a, &b] {
			assert!(rpc.inner.read().unwrap().sessions_empty());
		}
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn session_moves_between_carriers() {
		let (a, b) = linked();
		let (mem_a, mem_b) = MemCarrier::pair(&a, &b);
		a.add_pipe_carrier("mem", 10, mem_a.clone());
		b.add_pipe_carrier("mem", 10, mem_b);
		serve(&b);
		let len = 6 << 20;
		let mut stage = 0;
		let got = echo_transfer(&a, 2, len, |n| {
			let wanted = n * 5 / len;
			while stage < wanted {
				stage += 1;
				let available = stage % 2 == 1;
				a.set_pipe_carrier_available("mem", &2, available);
				b.set_pipe_carrier_available("mem", &1, available);
			}
		})
		.await
		.expect("transfer");
		assert!(got == pattern(len));
		assert!(mem_a.bytes() > 0, "the carrier was never used");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn session_survives_a_killed_carrier() {
		let (a, b) = linked();
		let (mem_a, mem_b) = MemCarrier::pair(&a, &b);
		a.add_pipe_carrier("mem", 10, mem_a.clone());
		b.add_pipe_carrier("mem", 10, mem_b);
		a.set_pipe_carrier_available("mem", &2, true);
		serve(&b);
		let len = 4 << 20;
		let mut killed = false;
		let got = echo_transfer(&a, 2, len, |n| {
			if !killed && n > len / 3 {
				killed = true;
				mem_a.kill();
			}
		})
		.await
		.expect("transfer");
		assert!(got == pattern(len));
		assert!(killed && mem_a.bytes() > 0);
	}

	#[cfg(madsim)]
	fn short_grace(rpc: &Rpc<TestConfig>) {
		rpc.set_session_config(super::session::SessionConfig {
			max_frame: 16 << 10,
			grace: Duration::from_secs(1),
			rto: Duration::from_millis(200),
			..super::session::SessionConfig::default()
		});
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn session_survives_a_short_outage() {
		let (a, b) = linked();
		short_grace(&a);
		short_grace(&b);
		serve(&b);
		let len = 4 << 20;
		let mut cut = false;
		let got = echo_transfer(&a, 2, len, |n| {
			if !cut && n > len / 3 {
				cut = true;
				a.remove_direct(2);
				b.remove_direct(1);
				let (a, b) = (a.clone(), b.clone());
				tokio::spawn(async move {
					sleep(Duration::from_millis(300)).await;
					link(&a, &b);
				});
			}
		})
		.await
		.expect("transfer");
		assert!(cut && got == pattern(len));
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn session_fails_after_grace() {
		let (a, b) = linked();
		short_grace(&a);
		short_grace(&b);
		serve(&b);
		let len = 4 << 20;
		let mut cut = false;
		let e = echo_transfer(&a, 2, len, |n| {
			if !cut && n > len / 3 {
				cut = true;
				a.remove_direct(2);
				b.remove_direct(1);
			}
		})
		.await
		.expect_err("grace expires");
		assert!(e.to_string().contains("no transport"), "{e}");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn probes_on_a_slow_link_resend_nothing() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let (pa, pb) = crate::testing::connect_throttled(Duration::from_millis(150));
		a.add_direct(2, pa, crate::Rtt(0))
			.expect("first connection");
		b.add_direct(1, pb, crate::Rtt(0))
			.expect("first connection");
		for rpc in [&a, &b] {
			rpc.set_session_config(super::session::SessionConfig {
				max_frame: 16 << 10,
				rto: Duration::from_millis(50),
				..super::session::SessionConfig::default()
			});
		}
		serve(&b);
		sleep(Duration::from_millis(500)).await;
		let (pipe, accept) = a.remote(2).pipe("slow").await.expect("offered");
		let drained = tokio::spawn({
			let client = client(&a, 2);
			async move { client.drain(pipe).await }
		});
		let mut stream = timeout(WAIT, accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		stream.write_all(&pattern(192 << 10)).await.expect("write");
		stream.shutdown().await.expect("shutdown");
		let len = timeout(Duration::from_secs(30), drained)
			.await
			.expect("drained")
			.expect("joined")
			.expect("drain");
		assert_eq!(len, 192 << 10);
		let resent = a.inner.read().unwrap().sessions_retransmitted();
		assert_eq!(resent, 0, "a slow lossless link resent {resent} bytes");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn shell_is_not_stuck_behind_a_bulk_pipe() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let (pa, pb) = crate::testing::connect_throttled(Duration::from_millis(20));
		a.add_direct(2, pa, crate::Rtt(0))
			.expect("first connection");
		b.add_direct(1, pb, crate::Rtt(0))
			.expect("first connection");
		serve(&b);
		sleep(Duration::from_millis(300)).await;

		let (bulk_pipe, bulk_accept) = a.remote(2).pipe("bulk").await.expect("offered");
		tokio::spawn({
			let client = client(&a, 2);
			async move { client.drain(bulk_pipe).await }
		});
		let mut bulk = timeout(WAIT, bulk_accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		tokio::spawn(async move {
			let _ = bulk.write_all(&pattern(8 << 20)).await;
		});
		sleep(Duration::from_millis(500)).await;

		let (shell_pipe, shell_accept) = a.remote(2).pipe("shell").await.expect("offered");
		client(&a, 2).echo(shell_pipe).await.expect("echo");
		let mut shell = timeout(WAIT, shell_accept.accept())
			.await
			.expect("accepted")
			.expect("stream");
		let mut byte = [0u8];
		for _ in 0..3 {
			let started = now();
			shell.write_all(b"x").await.expect("write");
			timeout(WAIT, shell.read_exact(&mut byte))
				.await
				.expect("echoed")
				.expect("read");
			assert!(
				started.elapsed() < Duration::from_millis(150),
				"a keystroke took {:?} behind the bulk pipe",
				started.elapsed()
			);
		}
	}

	#[cfg(madsim)]
	fn isolated() -> (Rpc<TestConfig>, Rpc<TestConfig>, Rpc<TestConfig>) {
		let hub = Rpc::<TestConfig>::new(1);
		let a = Rpc::<TestConfig>::new(9101);
		let b = Rpc::<TestConfig>::new(9102);
		link(&hub, &a);
		link(&hub, &b);
		(hub, a, b)
	}

	#[cfg(madsim)]
	async fn settled(rpcs: &[&Rpc<TestConfig>]) {
		let idle = || {
			rpcs.iter().all(|rpc| {
				let inner = rpc.inner.read().expect("read");
				inner.rendezvous_empty() && inner.sessions_empty()
			})
		};
		for _ in 0..80 {
			if idle() {
				return;
			}
			sleep(Duration::from_millis(100)).await;
		}
		panic!("rendezvous state left behind");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn brokered_pipe_crosses_a_refusing_hub() {
		let (hub, a, b) = isolated();
		serve(&a);
		serve(&b);
		assert!(
			timeout(WAIT, a.wait_for_connection_to(9102))
				.await
				.expect("routed")
				.is_ok()
		);
		let direct = timeout(WAIT, client(&a, 9102).offer())
			.await
			.expect("refusal reported");
		assert!(direct.is_err());

		let (x, y) = hub.pipe_pair("brokered");
		let len = 1u64 << 20;
		let to_a = client(&hub, 9101);
		let to_b = client(&hub, 9102);
		let (sent, drained) = timeout(WAIT, async {
			tokio::join!(to_a.send(x, len), to_b.drain(y))
		})
		.await
		.expect("transferred");
		assert_eq!(sent.expect("sent"), len);
		assert_eq!(drained.expect("drained"), len);

		let direct = timeout(WAIT, client(&a, 9102).offer())
			.await
			.expect("refusal reported");
		assert!(direct.is_err());
		settled(&[&hub, &a, &b]).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn brokered_pipe_carries_both_directions() {
		let (hub, a, b) = isolated();
		serve(&a);
		let held = serve(&b);
		let (x, y) = hub.pipe_pair("brokered");
		assert_eq!(client(&hub, 9102).hold(y).await.expect("held"), 0);
		let y = held.held.lock().unwrap().pop().expect("held");
		let to_a = client(&hub, 9101);
		let (echoing, stream) = timeout(WAIT, async { tokio::join!(to_a.echo(x), y.connect()) })
			.await
			.expect("connected");
		assert_eq!(echoing.expect("echo"), 1);
		let mut stream = stream.expect("stream");
		assert_eq!(
			round_trip(&mut stream, b"there and back").await,
			b"there and back"
		);
		drop(stream);
		settled(&[&hub, &a, &b]).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn one_end_stays_with_the_creator() {
		let (a, b) = linked();
		serve(&b);
		let (x, y) = a.pipe_pair("kept");
		let to_b = client(&a, 2);
		let (echoing, stream) = timeout(WAIT, async { tokio::join!(to_b.echo(y), x.connect()) })
			.await
			.expect("connected");
		assert_eq!(echoing.expect("echo"), 1);
		let mut stream = stream.expect("stream");
		assert_eq!(round_trip(&mut stream, b"kept").await, b"kept");
		drop(stream);
		settled(&[&a, &b]).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn both_ends_connect_locally() {
		let a = Rpc::<TestConfig>::new(1);
		let (x, y) = a.pipe_pair("local");
		let (x, y) = timeout(WAIT, async { tokio::join!(x.connect(), y.connect()) })
			.await
			.expect("connected");
		let (mut x, y) = (x.expect("stream"), y.expect("stream"));
		echo(y);
		assert_eq!(round_trip(&mut x, b"local").await, b"local");
		settled(&[&a]).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn an_end_can_be_passed_on() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let c = Rpc::<TestConfig>::new(3);
		link(&a, &b);
		link(&b, &c);
		let held = serve(&b);
		serve(&c);
		let (x, y) = a.pipe_pair("passed");
		assert_eq!(client(&a, 2).hold(y).await.expect("held"), 0);
		let y = held.held.lock().unwrap().pop().expect("held");
		let to_c = client(&b, 3);
		let (echoing, stream) = timeout(WAIT, async { tokio::join!(to_c.echo(y), x.connect()) })
			.await
			.expect("connected");
		assert_eq!(echoing.expect("echo"), 1);
		let mut stream = stream.expect("stream");
		assert_eq!(round_trip(&mut stream, b"passed").await, b"passed");
		drop(stream);
		settled(&[&a, &b, &c]).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn a_dropped_end_fails_the_other() {
		let (a, b) = linked();
		serve(&b);
		let (x, y) = a.pipe_pair("dropped");
		assert_eq!(client(&a, 2).ignore(y).await.expect("ignored"), 0);
		let refused = timeout(WAIT, x.connect()).await.expect("failed in time");
		assert!(refused.is_err());

		let (x, y) = a.pipe_pair("dropped");
		let waiting = tokio::spawn(x.connect());
		sleep(Duration::from_millis(50)).await;
		assert_eq!(client(&a, 2).ignore(y).await.expect("ignored"), 0);
		let refused = timeout(WAIT, waiting).await.expect("failed in time");
		assert!(refused.expect("joined").is_err());
		settled(&[&a, &b]).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn an_abandoned_connect_fails_the_other() {
		let (a, b) = linked();
		let held = serve(&b);
		let (x, y) = a.pipe_pair("abandoned");
		assert_eq!(client(&a, 2).hold(y).await.expect("held"), 0);
		let y = held.held.lock().unwrap().pop().expect("held");
		let waiting = tokio::spawn(y.connect());
		sleep(Duration::from_millis(50)).await;
		waiting.abort();
		let refused = timeout(WAIT, x.connect()).await.expect("failed in time");
		assert!(refused.is_err());
		settled(&[&a, &b]).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn an_unreachable_holder_fails_the_other() {
		let (a, b) = linked();
		let _held = serve(&b);
		let (x, y) = a.pipe_pair("lost");
		assert_eq!(client(&a, 2).hold(y).await.expect("held"), 0);
		let waiting = tokio::spawn(x.connect());
		sleep(Duration::from_millis(50)).await;
		a.remove_direct(2);
		let refused = timeout(WAIT, waiting).await.expect("failed in time");
		assert!(refused.expect("joined").is_err());
		settled(&[&a]).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn an_unreachable_rendezvous_fails_the_join() {
		let (a, b) = linked();
		let held = serve(&b);
		let (_x, y) = a.pipe_pair("lost");
		assert_eq!(client(&a, 2).hold(y).await.expect("held"), 0);
		let y = held.held.lock().unwrap().pop().expect("held");
		let waiting = tokio::spawn(y.connect());
		sleep(Duration::from_millis(50)).await;
		b.remove_direct(1);
		let refused = timeout(WAIT, waiting).await.expect("failed in time");
		assert!(refused.expect("joined").is_err());
	}

	#[cfg(madsim)]
	async fn brokered(
		hub: &Rpc<TestConfig>,
		a: &Rpc<TestConfig>,
		b: &Rpc<TestConfig>,
	) -> (PipeStream, PipeStream) {
		let (held_a, held_b) = (serve(a), serve(b));
		let (x, y) = hub.pipe_pair("brokered");
		assert_eq!(client(hub, a.me()).hold(x).await.expect("held"), 0);
		assert_eq!(client(hub, b.me()).hold(y).await.expect("held"), 0);
		let x = held_a.held.lock().unwrap().pop().expect("held");
		let y = held_b.held.lock().unwrap().pop().expect("held");
		let (x, y) = timeout(WAIT, async { tokio::join!(x.connect(), y.connect()) })
			.await
			.expect("connected");
		(x.expect("stream"), y.expect("stream"))
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn a_revoked_grant_resets_both_ends() {
		let (hub, a, b) = isolated();
		let (mut x, mut y) = brokered(&hub, &a, &b).await;
		x.write_all(b"before").await.expect("write");
		let mut got = [0u8; 6];
		timeout(WAIT, y.read_exact(&mut got))
			.await
			.expect("delivered")
			.expect("read");

		hub.inner.write().expect("write").revoke_pipe_grants();
		let _ = x.write_all(b"after").await;
		let _ = y.write_all(b"after").await;
		let mut rest = Vec::new();
		let failed = timeout(WAIT, y.read_to_end(&mut rest))
			.await
			.expect("reset in time");
		assert!(failed.is_err());
		let failed = timeout(WAIT, x.read_to_end(&mut rest))
			.await
			.expect("reset in time");
		assert!(failed.is_err());
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn a_brokered_stream_survives_reconnect() {
		let (hub, a, b) = isolated();
		let (mut x, y) = brokered(&hub, &a, &b).await;
		echo(y);
		hub.remove_direct(9102);
		b.remove_direct(1);
		sleep(Duration::from_millis(50)).await;
		link(&hub, &b);
		assert_eq!(round_trip(&mut x, b"still here").await, b"still here");
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn an_offerer_that_gives_up_fails_the_connector() {
		for wait in [0, 1, 2, 5, 20] {
			let (a, b) = linked();
			let held = serve(&b);
			let (x, y) = a.pipe_pair("abandoned");
			assert_eq!(client(&a, 2).hold(y).await.expect("held"), 0);
			let y = held.held.lock().unwrap().pop().expect("held");
			let offering = tokio::spawn(x.connect());
			let connecting = tokio::spawn(async move {
				let mut stream = y.connect().await?;
				let mut got = Vec::new();
				stream.read_to_end(&mut got).await?;
				Ok::<_, std::io::Error>(got)
			});
			sleep(Duration::from_millis(wait)).await;
			offering.abort();
			drop(offering.await);
			let ended = timeout(WAIT, connecting).await.expect("ended in time");
			let _ = ended.expect("joined");
			settled(&[&a, &b]).await;
		}
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn a_holder_of_both_ends_may_abandon_one() {
		let (a, b) = linked();
		let held = serve(&b);
		let (x, y) = a.pipe_pair("both");
		assert_eq!(client(&a, 2).hold(x).await.expect("held"), 0);
		assert_eq!(client(&a, 2).hold(y).await.expect("held"), 0);
		let y = held.held.lock().unwrap().pop().expect("held");
		let x = held.held.lock().unwrap().pop().expect("held");
		let offering = tokio::spawn(x.connect());
		sleep(Duration::from_millis(50)).await;
		let connecting = tokio::spawn(async move {
			let mut stream = y.connect().await?;
			let mut got = Vec::new();
			stream.read_to_end(&mut got).await?;
			Ok::<_, std::io::Error>(got)
		});
		offering.abort();
		drop(offering.await);
		let ended = timeout(WAIT, connecting).await.expect("ended in time");
		let _ = ended.expect("joined");
		settled(&[&a, &b]).await;
	}

	#[cfg(madsim)]
	#[tokio::test]
	async fn unidirectional_pipe_transfers_and_abort_fails_reader() {
		let (a, b) = linked();
		// 1. Clean transfer over uni_pipe_pair (PipeWriter -> PipeReader)
		let (writer, reader) = a.uni_pipe_pair("copy");
		let held = serve(&b);
		assert_eq!(client(&a, 2).hold(reader.0).await.expect("held"), 0);
		let reader = super::PipeReader::from_pipe(held.held.lock().unwrap().pop().expect("held"));

		let write_task = tokio::spawn(async move {
			let mut w = writer.connect().await.expect("writer connected");
			w.write_all(b"direct file bytes").await.expect("write");
			w.shutdown().await.expect("shutdown");
		});
		let mut r = timeout(WAIT, reader.connect())
			.await
			.expect("connected")
			.expect("reader");
		let mut got = Vec::new();
		timeout(WAIT, r.read_to_end(&mut got))
			.await
			.expect("read")
			.expect("eof");
		write_task.await.expect("write task");
		assert_eq!(got, b"direct file bytes");

		// 2. PipeWriteStream::abort(reason) fails the reader with an error rather than clean EOF
		let (writer, reader) = a.uni_pipe_pair("abort");
		assert_eq!(client(&a, 2).hold(reader.0).await.expect("held"), 0);
		let reader = super::PipeReader::from_pipe(held.held.lock().unwrap().pop().expect("held"));
		let abort_task = tokio::spawn(async move {
			let mut w = writer.connect().await.expect("writer connected");
			w.write_all(b"partial").await.expect("write");
			w.abort("disk read failed");
		});
		let mut r = timeout(WAIT, reader.connect())
			.await
			.expect("connected")
			.expect("reader");
		let mut buf = Vec::new();
		let err = timeout(WAIT, r.read_to_end(&mut buf))
			.await
			.expect("in time")
			.expect_err("expected reset error, not clean EOF");
		abort_task.await.expect("abort task");
		assert!(
			err.to_string().contains("disk read failed"),
			"unexpected error: {err}"
		);
		settled(&[&a, &b]).await;
	}
}
