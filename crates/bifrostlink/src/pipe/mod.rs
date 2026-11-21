use std::fmt;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc::UnboundedReceiver;

use crate::Config;
use crate::resource::ResourceId;

pub(crate) mod driver;
pub(crate) mod frame;
pub(crate) mod session;

pub(crate) const SESSION: &str = "session";

trait Io: AsyncRead + AsyncWrite + Send {}
impl<T: AsyncRead + AsyncWrite + Send> Io for T {}

pub struct PipeStream(Pin<Box<dyn Io>>);

impl PipeStream {
	pub fn new(io: impl AsyncRead + AsyncWrite + Send + 'static) -> Self {
		Self(Box::pin(io))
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
		self.0.as_mut().poll_read(cx, buf)
	}
}

impl AsyncWrite for PipeStream {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<io::Result<usize>> {
		self.0.as_mut().poll_write(cx, buf)
	}
	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		self.0.as_mut().poll_flush(cx)
	}
	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		self.0.as_mut().poll_shutdown(cx)
	}
	fn poll_write_vectored(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		bufs: &[io::IoSlice<'_>],
	) -> Poll<io::Result<usize>> {
		self.0.as_mut().poll_write_vectored(cx, bufs)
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

pub(crate) trait PipeHost: Send + Sync {
	fn connect<'a>(
		&'a self,
		id: ResourceId,
		provider: &'a str,
		ticket: &'a [u8],
		hint: &'a str,
	) -> Option<BoxFuture<'a, io::Result<PipeStream>>>;
	fn report(&self, id: ResourceId, result: Result<&str, &str>);
}

pub(crate) type Forget = Arc<dyn Fn() + Send + Sync>;

struct Candidate {
	provider: String,
	ticket: Vec<u8>,
}

enum State {
	Offered {
		id: ResourceId,
		to: Vec<u8>,
		hint: String,
		candidates: Vec<Candidate>,
		forget: Mutex<Option<Forget>>,
	},
	Received {
		id: ResourceId,
		hint: String,
		candidates: Vec<Candidate>,
		host: Arc<dyn PipeHost>,
		armed: bool,
	},
}

pub struct Pipe(State);

impl Pipe {
	pub(crate) fn offered(
		id: ResourceId,
		to: Vec<u8>,
		hint: &str,
		candidates: Vec<(String, Vec<u8>)>,
		forget: Forget,
	) -> Self {
		Self(State::Offered {
			id,
			to,
			hint: hint.to_owned(),
			candidates: candidates
				.into_iter()
				.map(|(provider, ticket)| Candidate { provider, ticket })
				.collect(),
			forget: Mutex::new(Some(forget)),
		})
	}

	pub async fn connect(mut self) -> io::Result<PipeStream> {
		let State::Received {
			id,
			hint,
			candidates,
			host,
			armed,
		} = &mut self.0
		else {
			return Err(io::Error::new(
				io::ErrorKind::InvalidInput,
				"only a pipe received from a peer can be connected",
			));
		};
		let mut errors = Vec::new();
		for Candidate { provider, ticket } in candidates.iter() {
			let Some(connecting) = host.connect(*id, provider, ticket, hint) else {
				errors.push(format!("{provider}: not available here"));
				continue;
			};
			match connecting.await {
				Ok(stream) => {
					*armed = false;
					host.report(*id, Ok(provider));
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
		host.report(*id, Err(&error));
		Err(io::Error::other(error))
	}

	fn parts(&self) -> (ResourceId, &str, &[Candidate]) {
		match &self.0 {
			State::Offered {
				id,
				hint,
				candidates,
				..
			}
			| State::Received {
				id,
				hint,
				candidates,
				..
			} => (*id, hint, candidates),
		}
	}
}

impl fmt::Debug for Pipe {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		let (id, hint, candidates) = self.parts();
		f.debug_struct("Pipe")
			.field("id", &id.0)
			.field("hint", &hint)
			.field(
				"providers",
				&candidates.iter().map(|c| &c.provider).collect::<Vec<_>>(),
			)
			.finish()
	}
}

impl Drop for Pipe {
	fn drop(&mut self) {
		match &mut self.0 {
			State::Offered { forget, .. } => {
				if let Some(forget) = forget.get_mut().ok().and_then(Option::take) {
					forget()
				}
			}
			State::Received {
				id,
				host,
				armed: true,
				..
			} => host.report(*id, Err("dropped without connecting")),
			State::Received { .. } => {}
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

	use super::{Candidate, Pipe, State};
	use crate::generated::{self, view};
	use crate::pds::{Error, Input, Output, Result};
	use crate::resource::{self, ResourceId};

	fn handle(pipe: &Pipe) -> view::PipeHandle<'_> {
		let (id, hint, candidates) = pipe.parts();
		view::PipeHandle {
			id: id.0,
			hint,
			candidates: candidates
				.iter()
				.map(|c| view::PipeCandidate {
					provider: &c.provider,
					ticket: &c.ticket,
				})
				.collect(),
		}
	}

	pub fn serialize(pipe: &Pipe, output: &mut Output) -> Result<()> {
		let State::Offered { to, forget, .. } = &pipe.0 else {
			warn!("a received pipe can't be sent on");
			return Err(Error::InvalidValue);
		};
		match resource::destination(|dest| dest.map(|dest| dest == to)) {
			None => {
				warn!("Pipe can only be serialized inside a bifrostlink message");
				return Err(Error::InvalidValue);
			}
			Some(false) => {
				warn!("a pipe can only be sent to the peer it was offered to");
				return Err(Error::InvalidValue);
			}
			Some(true) => {}
		}
		if forget.lock().ok().and_then(|mut f| f.take()).is_none() {
			warn!("pipe already sent");
			return Err(Error::InvalidValue);
		}
		view::pipe_handle::serialize(&handle(pipe), output)
	}

	pub fn size_of(pipe: &Pipe) -> usize {
		view::pipe_handle::size_of(&handle(pipe))
	}

	pub fn deserialize(input: &mut Input<'_>) -> Result<Pipe> {
		let handle = generated::pipe_handle::deserialize(input)?;
		let Some(host) = resource::pipe_host() else {
			warn!("Pipe can only be deserialized inside a bifrostlink message");
			return Err(Error::InvalidValue);
		};
		Ok(Pipe(State::Received {
			id: ResourceId(handle.id),
			hint: handle.hint,
			candidates: handle
				.candidates
				.into_iter()
				.map(|c| Candidate {
					provider: c.provider,
					ticket: c.ticket,
				})
				.collect(),
			host,
			armed: true,
		}))
	}
}

#[cfg(test)]
mod tests {
	use std::sync::{Arc, Mutex};
	use std::time::Duration;

	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	use tokio::time::{sleep, timeout};

	use super::{Pipe, PipeStream};
	use crate::testing::generated::test::Stdio;
	use crate::testing::generated::test::piper;
	use crate::testing::{
		FailingProvider, MemCarrier, MemProvider, TestConfig, TestError, link, linked,
	};
	use crate::{Rpc, WeakRpc};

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

	fn failure(e: std::io::Error) -> TestError {
		TestError(e.to_string())
	}

	impl piper::Server<TestConfig> for Arc<Piper> {
		async fn echo(&self, _from: u32, io: Pipe) -> Result<u64, TestError> {
			echo(io.connect().await.map_err(failure)?);
			Ok(1)
		}
		async fn ignore(&self, _from: u32, io: Pipe) -> Result<u64, TestError> {
			drop(io);
			Ok(0)
		}
		async fn hold(&self, _from: u32, io: Pipe) -> Result<u64, TestError> {
			self.held.lock().unwrap().push(io);
			Ok(0)
		}
		async fn spawn(&self, _from: u32, stdin: Stdio) -> Result<u64, TestError> {
			match stdin {
				Stdio::Null => Ok(0),
				Stdio::Pipe(io) => {
					echo(io.connect().await.map_err(failure)?);
					Ok(1)
				}
			}
		}
		async fn offer(&self, from: u32) -> Result<Pipe, TestError> {
			let rpc = self.rpc.clone().and_then(WeakRpc::upgrade).expect("rpc");
			let (pipe, accept) = rpc.remote(from).pipe("offer").await.map_err(failure)?;
			tokio::spawn(async move {
				if let Ok(stream) = accept.accept().await {
					echo(stream);
				}
			});
			Ok(pipe)
		}
		async fn drain(&self, _from: u32, io: Pipe) -> Result<u64, TestError> {
			let mut stream = io.connect().await.map_err(failure)?;
			let mut got = Vec::new();
			stream.read_to_end(&mut got).await.map_err(failure)?;
			Ok(got.len() as u64)
		}
		async fn send(&self, _from: u32, io: Pipe, len: u64) -> Result<u64, TestError> {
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
			.map_err(|e| std::io::Error::other(e.0))?;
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
		assert!(
			e.0.contains("no such pipe") || e.0.contains("abandoned"),
			"{e}"
		);
	}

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

	fn short_grace(rpc: &Rpc<TestConfig>) {
		rpc.set_session_config(super::session::SessionConfig {
			max_frame: 16 << 10,
			grace: Duration::from_secs(1),
			rto: Duration::from_millis(200),
			..super::session::SessionConfig::default()
		});
	}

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

	#[tokio::test]
	async fn probes_on_a_slow_link_resend_nothing() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let (pa, pb) = crate::testing::connect_throttled(Duration::from_millis(150));
		a.add_direct(2, pa, crate::Rtt(0));
		b.add_direct(1, pb, crate::Rtt(0));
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

	#[tokio::test]
	async fn shell_is_not_stuck_behind_a_bulk_pipe() {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		let (pa, pb) = crate::testing::connect_throttled(Duration::from_millis(20));
		a.add_direct(2, pa, crate::Rtt(0));
		b.add_direct(1, pb, crate::Rtt(0));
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
			let started = std::time::Instant::now();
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
}
