use bifrostlink::hello::{self, Methods};
use bifrostlink::{AddressT, Config, Port, Rpc, Rtt};
use bytes::Bytes;
use tokio::sync::mpsc::unbounded_channel;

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
mod generated {
	include!(concat!(env!("OUT_DIR"), "/test/mod.rs"));
}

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
			_ => Err(bifrostlink::pds::Error::from(bifrostlink::pds::NoArmMatched {})),
		}
	}
}

struct Link;
impl Config for Link {
	type Address = Address;
}

struct Pinger;
impl pinger::Server<Link> for Pinger {
	async fn ping(&self, _from: Address, value: u64) -> Result<u64, pinger::Error> {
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
	let methods = Methods::new().trusted();
	let (near, far) = tokio::join!(
		hello::connect(pu, &methods, Some(&Address::User)),
		hello::accept(pa, &methods, &Address::Agent, |_, asked| asked
			.ok_or_else(|| "no address".to_owned()))
	);
	user.add_link(near.expect("linked"), Rtt(0))
		.expect("first link");
	agent
		.add_link(far.expect("linked"), Rtt(0))
		.expect("first link");

	let client = pinger::Client::new(user.remote(Address::Agent));
	let answer = client.ping(21).await.expect("response");
	assert_eq!(answer, 42);
}
