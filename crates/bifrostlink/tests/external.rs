use std::time::Duration;

use bifrostlink::error::{ErrorT, ListenerForYourRequestHasBeenDeadError, ResponseError};
use bifrostlink::{AddressT, Config, Port, Rpc, Rtt};
use bytes::Bytes;
use tokio::sync::mpsc::unbounded_channel;
use tokio::time::timeout;

mod pds {
	pub use bifrostlink::pds::*;
}
mod pds_native {
	pub use bifrostlink::pds_native::*;
}

#[allow(
	dead_code,
	non_camel_case_types,
	non_snake_case,
	unused_imports,
	unused_parens,
	unused_variables,
	clippy::all
)]
#[path = "../src/testing/generated/mod.rs"]
mod generated;

use generated::test::pinger;

#[derive(Clone, Hash, PartialEq, Eq, Debug)]
enum Address {
	User,
	Agent,
}

impl AddressT for Address {
	fn encode(&self, output: &mut bifrostlink::pds::Output) -> bifrostlink::pds::Result<()> {
		output.write(&[match self {
			Address::User => 0,
			Address::Agent => 1,
		}]);
		Ok(())
	}
	fn decode(input: &mut bifrostlink::pds::Input<'_>) -> bifrostlink::pds::Result<Self> {
		match input.read()? {
			0 => Ok(Address::User),
			1 => Ok(Address::Agent),
			_ => Err(bifrostlink::pds::Error::InvalidValue),
		}
	}
}

#[derive(Debug)]
struct Error(String);
impl std::fmt::Display for Error {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str(&self.0)
	}
}
impl From<ResponseError> for Error {
	fn from(e: ResponseError) -> Self {
		Error(e.0)
	}
}
impl From<Error> for ResponseError {
	fn from(e: Error) -> Self {
		ResponseError(e.0)
	}
}
impl From<bifrostlink::pds::Error> for Error {
	fn from(e: bifrostlink::pds::Error) -> Self {
		Error(e.to_string())
	}
}
impl From<ListenerForYourRequestHasBeenDeadError> for Error {
	fn from(_: ListenerForYourRequestHasBeenDeadError) -> Self {
		Error("listener dead".into())
	}
}
impl ErrorT for Error {}

struct Link;
impl Config for Link {
	type Address = Address;
	type Error = Error;
}

struct Pinger;
impl pinger::Server<Link> for Pinger {
	async fn ping(&self, _from: Address, value: u64) -> Result<u64, Error> {
		Ok(value * 2)
	}
	async fn seen(&self, _from: Address, _value: u64) {}
}

fn connect() -> (Port, Port) {
	let (a_out, mut a_out_rx) = unbounded_channel::<Bytes>();
	let (b_out, mut b_out_rx) = unbounded_channel::<Bytes>();
	let port_a = Port::new(move |mut rx, tx| async move {
		loop {
			tokio::select! {
				msg = rx.recv() => match msg { Some(m) => { let _ = a_out.send(m); }, None => break },
				msg = b_out_rx.recv() => match msg { Some(m) => { let _ = tx.send(m).await; }, None => break },
			}
		}
	});
	let port_b = Port::new(move |mut rx, tx| async move {
		loop {
			tokio::select! {
				msg = rx.recv() => match msg { Some(m) => { let _ = b_out.send(m); }, None => break },
				msg = a_out_rx.recv() => match msg { Some(m) => { let _ = tx.send(m).await; }, None => break },
			}
		}
	});
	(port_a, port_b)
}

#[tokio::test]
async fn generated_services_work_outside_bifrostlink() {
	let user = Rpc::<Link>::new(Address::User);
	let agent = Rpc::<Link>::new(Address::Agent);
	pinger::Server::register_endpoints(Pinger, &agent);
	let (pu, pa) = connect();
	user.add_direct(Address::Agent, pu, Rtt(0))
		.expect("first connection");
	agent
		.add_direct(Address::User, pa, Rtt(0))
		.expect("first connection");

	let client = pinger::Client::new(user.remote(Address::Agent));
	let answer = timeout(Duration::from_secs(5), client.ping(21))
		.await
		.expect("answered")
		.expect("response");
	assert_eq!(answer, 42);
}
