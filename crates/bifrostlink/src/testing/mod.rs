use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use pds_bytes_runtime::protobuf::{read_varint, write_varint};
use tokio::io::DuplexStream;
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};
use tokio::sync::oneshot;

use crate::error::{ListenerForYourRequestHasBeenDeadError, ResponseError};
use crate::{pds, AddressT, Config, PipeOffer, PipeProvider, PipeStream, Port, Rpc, Rtt};

#[allow(
	dead_code,
	non_camel_case_types,
	non_snake_case,
	unused_imports,
	unused_parens,
	unused_variables,
	clippy::all
)]
pub mod generated;

use generated::test::pinger;

#[derive(Debug)]
pub struct TestError(pub String);
impl std::fmt::Display for TestError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{}", self.0)
	}
}
impl From<ResponseError> for TestError {
	fn from(e: ResponseError) -> Self {
		TestError(e.0)
	}
}
impl From<TestError> for ResponseError {
	fn from(e: TestError) -> Self {
		ResponseError(e.0)
	}
}
impl From<pds::Error> for TestError {
	fn from(e: pds::Error) -> Self {
		TestError(e.to_string())
	}
}
impl From<ListenerForYourRequestHasBeenDeadError> for TestError {
	fn from(_: ListenerForYourRequestHasBeenDeadError) -> Self {
		TestError("listener dead".into())
	}
}
impl crate::error::ErrorT for TestError {}

impl AddressT for u32 {
	fn encode(&self, output: &mut pds::Output) -> pds::Result<()> {
		write_varint(output, u64::from(*self));
		Ok(())
	}
	fn decode(input: &mut pds::Input<'_>) -> pds::Result<Self> {
		u32::try_from(read_varint(input)?).map_err(|_| pds::Error::TooLargeInteger)
	}
}

pub struct TestConfig;
impl Config for TestConfig {
	type Address = u32;
	type Error = TestError;
}

#[derive(Default)]
pub struct Pinger {
	pub delay: Option<Duration>,
	pub seen: Option<UnboundedSender<u64>>,
}
impl pinger::Server<TestConfig> for Pinger {
	async fn ping(&self, _from: u32, value: u64) -> Result<u64, TestError> {
		if let Some(delay) = self.delay {
			tokio::time::sleep(delay).await;
		}
		Ok(value + 1)
	}
	async fn seen(&self, _from: u32, value: u64) {
		if let Some(seen) = &self.seen {
			let _ = seen.send(value);
		}
	}
}

pub fn answering(rpc: &Rpc<TestConfig>) {
	pinger::Server::register_endpoints(Pinger::default(), rpc);
}

pub fn pinger(rpc: &Rpc<TestConfig>, to: u32) -> pinger::Client<TestConfig> {
	pinger::Client::new(rpc.remote(to))
}

#[derive(Clone, Default)]
pub struct MemProvider {
	waiting: Arc<Mutex<HashMap<u64, oneshot::Sender<DuplexStream>>>>,
	next: Arc<AtomicU64>,
	delay: Option<Duration>,
}
impl MemProvider {
	pub fn delayed(&self, delay: Duration) -> Self {
		Self {
			delay: Some(delay),
			..self.clone()
		}
	}
}
impl PipeProvider<TestConfig> for MemProvider {
	fn offer<'a>(
		&'a self,
		_to: &'a u32,
		_hint: &'a str,
	) -> BoxFuture<'a, io::Result<Option<PipeOffer>>> {
		let key = self.next.fetch_add(1, Ordering::Relaxed);
		let (tx, rx) = oneshot::channel();
		self.waiting.lock().unwrap().insert(key, tx);
		Box::pin(async move {
			Ok(Some(PipeOffer {
				ticket: key.to_be_bytes().to_vec(),
				accept: Box::pin(async move {
					rx.await
						.map(PipeStream::new)
						.map_err(|_| io::Error::other("mem pipe abandoned"))
				}),
			}))
		})
	}
	fn connect<'a>(
		&'a self,
		_from: &'a u32,
		ticket: &'a [u8],
		_hint: &'a str,
	) -> BoxFuture<'a, io::Result<PipeStream>> {
		Box::pin(async move {
			let key = u64::from_be_bytes(
				ticket
					.try_into()
					.map_err(|_| io::Error::other("bad mem ticket"))?,
			);
			let tx = self
				.waiting
				.lock()
				.unwrap()
				.remove(&key)
				.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no such mem pipe"))?;
			let (ours, theirs) = tokio::io::duplex(64 * 1024);
			match self.delay {
				Some(delay) => {
					tokio::spawn(async move {
						tokio::time::sleep(delay).await;
						let _ = tx.send(theirs);
					});
				}
				None => tx
					.send(theirs)
					.map_err(|_| io::Error::other("mem pipe accept gone"))?,
			}
			Ok(PipeStream::new(ours))
		})
	}
}

pub struct FailingProvider;
impl PipeProvider<TestConfig> for FailingProvider {
	fn connect<'a>(
		&'a self,
		_from: &'a u32,
		_ticket: &'a [u8],
		_hint: &'a str,
	) -> BoxFuture<'a, io::Result<PipeStream>> {
		Box::pin(async { Err(io::Error::other("refused by the test provider")) })
	}
}

pub fn connect_throttled(per_message: Duration) -> (Port, Port) {
	let (a_out, mut a_out_rx) = unbounded_channel::<Bytes>();
	let (b_out, mut b_out_rx) = unbounded_channel::<Bytes>();
	let port_a = Port::new(move |mut rx, tx| async move {
		loop {
			tokio::select! {
				msg = rx.recv() => match msg {
					Some(m) => {
						tokio::time::sleep(per_message).await;
						let _ = a_out.send(m);
					}
					None => break,
				},
				msg = b_out_rx.recv() => match msg { Some(m) => { let _ = tx.send(m); }, None => break },
			}
		}
	});
	let port_b = Port::new(move |mut rx, tx| async move {
		loop {
			tokio::select! {
				msg = rx.recv() => match msg { Some(m) => { let _ = b_out.send(m); }, None => break },
				msg = a_out_rx.recv() => match msg { Some(m) => { let _ = tx.send(m); }, None => break },
			}
		}
	});
	(port_a, port_b)
}

pub fn connect() -> (Port, Port) {
	let (a_out, mut a_out_rx) = unbounded_channel::<Bytes>();
	let (b_out, mut b_out_rx) = unbounded_channel::<Bytes>();
	// a_out carries A->B, b_out carries B->A.
	let port_a = Port::new(move |mut rx, tx| async move {
		loop {
			tokio::select! {
				msg = rx.recv() => match msg { Some(m) => { let _ = a_out.send(m); }, None => break },
				msg = b_out_rx.recv() => match msg { Some(m) => { let _ = tx.send(m); }, None => break },
			}
		}
	});
	let port_b = Port::new(move |mut rx, tx| async move {
		loop {
			tokio::select! {
				msg = rx.recv() => match msg { Some(m) => { let _ = b_out.send(m); }, None => break },
				msg = a_out_rx.recv() => match msg { Some(m) => { let _ = tx.send(m); }, None => break },
			}
		}
	});
	(port_a, port_b)
}

pub fn link(a: &Rpc<TestConfig>, b: &Rpc<TestConfig>) {
	let (pa, pb) = connect();
	a.add_direct(b.me(), pa, Rtt(0));
	b.add_direct(a.me(), pb, Rtt(0));
}

pub fn linked() -> (Rpc<TestConfig>, Rpc<TestConfig>) {
	let a = Rpc::<TestConfig>::new(1);
	let b = Rpc::<TestConfig>::new(2);
	link(&a, &b);
	(a, b)
}
