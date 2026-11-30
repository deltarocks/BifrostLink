use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use pds_bytes_runtime::protobuf::{read_varint, write_varint};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::sync::oneshot;
use tokio::task::AbortHandle;

use crate::error::{ListenerForYourRequestHasBeenDeadError, ResponseError};
use crate::{
	AddressT, Config, PipeCarrier, PipeOffer, PipeProvider, PipeStream, Port, Rpc, Rtt, Transit,
	WeakRpc, pds,
};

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

pub const UNROUTED: u32 = 9001;
pub const SEALED: u32 = 9002;
pub const UNEXPORTED: u32 = 9003;
pub const ISOLATED: std::ops::RangeInclusive<u32> = 9100..=9199;

pub struct TestConfig;
impl Config for TestConfig {
	type Address = u32;
	type Error = TestError;

	fn import_route(_me: &u32, _neighbor: &u32, to: &u32, _path: &[u32]) -> bool {
		*to != UNROUTED
	}

	fn export_route(_me: &u32, _neighbor: &u32, to: &u32, _path: &[u32]) -> bool {
		*to != UNEXPORTED
	}

	fn forward(
		_me: &u32,
		_arrived_from: &u32,
		sender: &u32,
		receiver: &u32,
		transit: Transit,
	) -> bool {
		if ISOLATED.contains(sender) || ISOLATED.contains(receiver) {
			return false;
		}
		*receiver != SEALED
			|| matches!(transit, Transit::Request { service, .. } if service == crate::INTERNAL_SERVICE_ID)
	}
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

#[derive(Clone)]
pub struct MemCarrier {
	me: u32,
	other: WeakRpc<TestConfig>,
	relays: Arc<Mutex<Vec<AbortHandle>>>,
	bytes: Arc<AtomicU64>,
}
impl MemCarrier {
	pub fn pair(a: &Rpc<TestConfig>, b: &Rpc<TestConfig>) -> (Self, Self) {
		let relays = Arc::new(Mutex::new(Vec::new()));
		let bytes = Arc::new(AtomicU64::new(0));
		let carrier = |me: &Rpc<TestConfig>, other: &Rpc<TestConfig>| Self {
			me: me.me(),
			other: other.clone().downgrade(),
			relays: relays.clone(),
			bytes: bytes.clone(),
		};
		(carrier(a, b), carrier(b, a))
	}
	pub fn kill(&self) {
		for relay in self.relays.lock().unwrap().drain(..) {
			relay.abort();
		}
	}
	pub fn bytes(&self) -> u64 {
		self.bytes.load(Ordering::Relaxed)
	}
}
async fn relay(from: DuplexStream, to: DuplexStream, bytes: Arc<AtomicU64>) {
	let (from_read, from_write) = tokio::io::split(from);
	let (to_read, to_write) = tokio::io::split(to);
	let pump = |mut r: tokio::io::ReadHalf<DuplexStream>,
	            mut w: tokio::io::WriteHalf<DuplexStream>,
	            bytes: Arc<AtomicU64>| async move {
		let mut buf = vec![0u8; 16 << 10];
		loop {
			let n = match r.read(&mut buf).await {
				Ok(0) | Err(_) => break,
				Ok(n) => n,
			};
			bytes.fetch_add(n as u64, Ordering::Relaxed);
			if w.write_all(&buf[..n]).await.is_err() {
				break;
			}
		}
		let _ = w.shutdown().await;
	};
	tokio::join!(
		pump(from_read, to_write, bytes.clone()),
		pump(to_read, from_write, bytes)
	);
}
impl PipeCarrier<TestConfig> for MemCarrier {
	fn open<'a>(&'a self, peer: &'a u32, _hint: &'a str) -> BoxFuture<'a, io::Result<PipeStream>> {
		Box::pin(async move {
			let other = self
				.other
				.clone()
				.upgrade()
				.ok_or_else(|| io::Error::other("peer rpc gone"))?;
			assert_eq!(other.me(), *peer);
			let (ours, relay_ours) = tokio::io::duplex(64 << 10);
			let (relay_theirs, theirs) = tokio::io::duplex(64 << 10);
			let task = tokio::spawn(relay(relay_ours, relay_theirs, self.bytes.clone()));
			self.relays.lock().unwrap().push(task.abort_handle());
			other.accept_pipe_carrier("mem", self.me, PipeStream::new(theirs));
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
		let up = async move {
			while let Some(m) = rx.recv().await {
				tokio::time::sleep(per_message).await;
				let _ = a_out.send(m);
			}
		};
		let down = async move {
			while let Some(m) = b_out_rx.recv().await {
				let _ = tx.send(m).await;
			}
		};
		tokio::select! {
			biased;
			_ = up => {}
			_ = down => {}
		}
	});
	let port_b = Port::new(move |mut rx, tx| async move {
		loop {
			tokio::select! {
				biased;
				msg = rx.recv() => match msg { Some(m) => { let _ = b_out.send(m); }, None => break },
				msg = a_out_rx.recv() => match msg { Some(m) => { let _ = tx.send(m).await; }, None => break },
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
				biased;
				msg = rx.recv() => match msg { Some(m) => { let _ = a_out.send(m); }, None => break },
				msg = b_out_rx.recv() => match msg { Some(m) => { let _ = tx.send(m).await; }, None => break },
			}
		}
	});
	let port_b = Port::new(move |mut rx, tx| async move {
		loop {
			tokio::select! {
				biased;
				msg = rx.recv() => match msg { Some(m) => { let _ = b_out.send(m); }, None => break },
				msg = a_out_rx.recv() => match msg { Some(m) => { let _ = tx.send(m).await; }, None => break },
			}
		}
	});
	(port_a, port_b)
}

pub fn link(a: &Rpc<TestConfig>, b: &Rpc<TestConfig>) {
	let (pa, pb) = connect();
	a.add_direct(b.me(), pa, Rtt(0)).expect("first connection");
	b.add_direct(a.me(), pb, Rtt(0)).expect("first connection");
}

pub fn linked() -> (Rpc<TestConfig>, Rpc<TestConfig>) {
	let a = Rpc::<TestConfig>::new(1);
	let b = Rpc::<TestConfig>::new(2);
	link(&a, &b);
	(a, b)
}
