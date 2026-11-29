use std::sync::{Arc, Mutex};

use bifrostlink::error::{ErrorT, ListenerForYourRequestHasBeenDeadError, ResponseError};
use bifrostlink::pds::protobuf::{read_varint, write_varint};
use bifrostlink::{AddressT, Config, Pipe, PipeStream, Resource, Rpc, Rtt, WeakRpc};
use bifrostlink_ports::stdio::from_stdio;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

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
#[path = "../../bifrostlink/src/testing/generated/mod.rs"]
mod generated;

use generated::test::{Stdio, giver, pinger, piper, taker};

#[derive(Clone, Copy, Hash, PartialEq, Eq, Debug)]
struct Address(u32);

impl AddressT for Address {
	fn encode(&self, output: &mut pds::Output) -> pds::Result<()> {
		write_varint(output, u64::from(self.0));
		Ok(())
	}
	fn decode(input: &mut pds::Input<'_>) -> pds::Result<Self> {
		u32::try_from(read_varint(input)?)
			.map(Address)
			.map_err(|_| pds::Error::TooLargeInteger)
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
impl From<pds::Error> for Error {
	fn from(e: pds::Error) -> Self {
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

fn failure(e: std::io::Error) -> Error {
	Error(e.to_string())
}

fn pattern(len: usize) -> Vec<u8> {
	(0..len).map(|i| (i * 131 + i / 7) as u8).collect()
}

fn echo(stream: PipeStream) {
	tokio::spawn(async move {
		let (mut r, mut w) = tokio::io::split(stream);
		let _ = tokio::io::copy(&mut r, &mut w).await;
		let _ = w.shutdown().await;
	});
}

struct Peer {
	rpc: WeakRpc<Link>,
	held: Mutex<Vec<Pipe>>,
}

impl Peer {
	fn rpc(&self) -> Rpc<Link> {
		self.rpc.clone().upgrade().expect("rpc alive")
	}
	fn pinger(&self, to: Address) -> pinger::Client<Link> {
		pinger::Client::new(self.rpc().remote(to))
	}
}

impl pinger::Server<Link> for Arc<Peer> {
	async fn ping(&self, from: Address, value: u64) -> Result<u64, Error> {
		if value >= 1000 {
			return Ok(self.pinger(from).ping(value - 1000).await? + 1000);
		}
		Ok(value + 1)
	}
	async fn seen(&self, from: Address, value: u64) {
		let _ = self.pinger(from).seen(value);
	}
}

impl giver::Server<Link> for Arc<Peer> {
	async fn give(&self, _from: Address, res: Resource<u64>) {
		drop(res);
	}
	async fn give_many(&self, _from: Address, res: Vec<Resource<u64>>) {
		drop(res);
	}
}

impl taker::Server<Link> for Arc<Peer> {
	async fn take(&self, _from: Address, res: Resource<u64>) -> Result<u64, Error> {
		Ok(res.get_and_drop() + 1)
	}
	async fn ask(&self, from: Address) -> Result<Resource<u64>, Error> {
		let client = self.pinger(from);
		Ok(Resource::new(99, move || {
			tokio::spawn(async move {
				let _ = client.seen(9999);
			});
		}))
	}
}

impl piper::Server<Link> for Arc<Peer> {
	async fn echo(&self, _from: Address, io: Pipe) -> Result<u64, Error> {
		echo(io.connect().await.map_err(failure)?);
		Ok(1)
	}
	async fn ignore(&self, _from: Address, io: Pipe) -> Result<u64, Error> {
		drop(io);
		Ok(0)
	}
	async fn hold(&self, _from: Address, io: Pipe) -> Result<u64, Error> {
		self.held.lock().expect("not poisoned").push(io);
		Ok(0)
	}
	async fn spawn(&self, _from: Address, stdin: Stdio) -> Result<u64, Error> {
		match stdin {
			Stdio::Null => Ok(0),
			Stdio::Pipe(io) => {
				echo(io.connect().await.map_err(failure)?);
				Ok(1)
			}
		}
	}
	async fn offer(&self, from: Address) -> Result<Pipe, Error> {
		let (pipe, accept) = self
			.rpc()
			.remote(from)
			.pipe("offer")
			.await
			.map_err(failure)?;
		tokio::spawn(async move {
			if let Ok(stream) = accept.accept().await {
				echo(stream);
			}
		});
		Ok(pipe)
	}
	async fn drain(&self, _from: Address, io: Pipe) -> Result<u64, Error> {
		let mut stream = io.connect().await.map_err(failure)?;
		let mut got = Vec::new();
		stream.read_to_end(&mut got).await.map_err(failure)?;
		Ok(got.len() as u64)
	}
	async fn send(&self, _from: Address, io: Pipe, len: u64) -> Result<u64, Error> {
		let mut stream = io.connect().await.map_err(failure)?;
		tokio::spawn(async move {
			let _ = stream.write_all(&pattern(len as usize)).await;
			let _ = stream.shutdown().await;
		});
		Ok(len)
	}
}

fn address(arg: Option<String>) -> Address {
	Address(
		arg.and_then(|a| a.parse().ok())
			.expect("usage: interop_peer <me> <peer>"),
	)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
	let mut args = std::env::args().skip(1);
	let me = address(args.next());
	let peer = address(args.next());
	let rpc = Rpc::<Link>::new(me);
	let served = Arc::new(Peer {
		rpc: rpc.clone().downgrade(),
		held: Mutex::default(),
	});
	pinger::Server::register_endpoints(served.clone(), &rpc);
	giver::Server::register_endpoints(served.clone(), &rpc);
	taker::Server::register_endpoints(served.clone(), &rpc);
	piper::Server::register_endpoints(served, &rpc);
	rpc.add_direct(peer, from_stdio(), Rtt(0))
		.expect("first connection");
	std::future::pending::<()>().await;
}
