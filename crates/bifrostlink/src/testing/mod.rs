use std::time::Duration;

use bytes::Bytes;
use pds_bytes_runtime::protobuf::{read_varint, write_varint};
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};

use crate::error::{ListenerForYourRequestHasBeenDeadError, ResponseError};
use crate::{pds, AddressT, Config, Port, Rpc, Rtt};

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
