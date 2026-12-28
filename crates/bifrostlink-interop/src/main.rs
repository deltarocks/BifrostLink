use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bifrostlink::hello::{self, Methods, accept, connect};
use bifrostlink::pds::protobuf::{read_varint, write_varint};
use bifrostlink::{
	AddressT, CollectionFrame, CollectionSink, Config, Pipe, PipeStream, Resource, Rpc,
	RpcError, Rtt, Stream, WeakRpc,
};
use bifrostlink_noise::method::{Initiator, Responder};
use bifrostlink_noise::{KeyPair, PublicKey};
use bifrostlink_ports::stdio::from_stdio;
use bifrostlink_ports::unix_socket::from_socket;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::UnixStream;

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
	unreachable_patterns,
	unused_imports,
	unused_parens,
	unused_variables,
	clippy::all
)]
mod generated {
	include!(concat!(env!("OUT_DIR"), "/test/mod.rs"));
}

use generated::test::{
	Counter, CounterPair, Denied, FutureError, IoFailed, NoGrant, NotFound, Session, Stdio,
	counter, errors, factory, giver, pinger, piper, session, streamer, taker,
};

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
			.map_err(|_| pds::Error::from(pds::IntegerOverflow {}))
	}
}

struct Link;
impl Config for Link {
	type Address = Address;
}

fn failure(e: std::io::Error) -> piper::Error {
	IoFailed {
		message: e.to_string(),
	}
	.into()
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
	cap_drops: Arc<AtomicU64>,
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
	async fn ping(&self, from: Address, value: u64) -> Result<u64, pinger::Error> {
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
	async fn take(&self, _from: Address, res: Resource<u64>) -> Result<u64, taker::Error> {
		Ok(res.get_and_drop() + 1)
	}
	async fn ask(&self, from: Address) -> Result<Resource<u64>, taker::Error> {
		let client = self.pinger(from);
		Ok(Resource::new(99, move || {
			tokio::spawn(async move {
				let _ = client.seen(9999);
			});
		}))
	}
}

impl piper::Server<Link> for Arc<Peer> {
	async fn echo(&self, _from: Address, io: Pipe) -> Result<u64, piper::Error> {
		echo(io.connect().await.map_err(failure)?);
		Ok(1)
	}
	async fn ignore(&self, _from: Address, io: Pipe) -> Result<u64, piper::Error> {
		drop(io);
		Ok(0)
	}
	async fn hold(&self, _from: Address, io: Pipe) -> Result<u64, piper::Error> {
		self.held.lock().expect("not poisoned").push(io);
		Ok(0)
	}
	async fn spawn(&self, _from: Address, stdin: Stdio) -> Result<u64, piper::Error> {
		match stdin {
			Stdio::Null => Ok(0),
			Stdio::Pipe(io) => {
				echo(io.connect().await.map_err(failure)?);
				Ok(1)
			}
		}
	}
	async fn offer(&self, from: Address) -> Result<Pipe, piper::Error> {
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
	async fn drain(&self, _from: Address, io: Pipe) -> Result<u64, piper::Error> {
		let mut stream = io.connect().await.map_err(failure)?;
		let mut got = Vec::new();
		stream.read_to_end(&mut got).await.map_err(failure)?;
		Ok(got.len() as u64)
	}
	async fn send(&self, _from: Address, io: Pipe, len: u64) -> Result<u64, piper::Error> {
		let mut stream = io.connect().await.map_err(failure)?;
		tokio::spawn(async move {
			let _ = stream.write_all(&pattern(len as usize)).await;
			let _ = stream.shutdown().await;
		});
		Ok(len)
	}
}

impl errors::Server<Link> for Arc<Peer> {
	async fn ok_or_service_err(
		&self,
		_from: Address,
		mode: u8,
	) -> Result<u64, errors::ok_or_service_err::Error> {
		match mode {
			0 => Ok(42),
			1 => Err(Denied {}.into()),
			2 => Err(IoFailed {
				message: "disk full".into(),
			}
			.into()),
			_ => panic!("requested panic"),
		}
	}
	async fn lookup(&self, _from: Address, key: u64) -> Result<u64, errors::lookup::Error> {
		if key == 0 {
			return Err(NotFound { key }.into());
		}
		Ok(key * 10)
	}
	async fn unknown_err(&self, _from: Address) -> Result<u64, errors::unknown_err::Error> {
		Err(FutureError {
			detail: "from the future".into(),
		}
		.into())
	}
}

impl streamer::Server<Link> for Arc<Peer> {
	async fn range(
		&self,
		_from: Address,
		count: u64,
		fail_at: Option<u64>,
	) -> Result<Stream<u64, streamer::range::Error>, streamer::range::Error> {
		let (stream, sink) = Stream::channel();
		tokio::spawn(async move {
			for i in 0..count {
				if fail_at == Some(i) {
					sink.fail(NotFound { key: i }.into());
					return;
				}
				if sink.send(i).await.is_err() {
					return;
				}
			}
			sink.end();
		});
		Ok(stream)
	}
	async fn sum(
		&self,
		_from: Address,
		mut values: Stream<u64>,
	) -> Result<u64, streamer::sum::Error> {
		let mut total = 0u64;
		while let Some(item) = values.next().await {
			let v = item.map_err(|e| IoFailed {
				message: e.to_string(),
			})?;
			total = total.wrapping_add(v);
		}
		Ok(total)
	}
	async fn echo_stream(
		&self,
		_from: Address,
		mut values: Stream<u64>,
	) -> Result<Stream<u64, streamer::echo_stream::Error>, streamer::echo_stream::Error> {
		let (stream, sink) = Stream::channel();
		tokio::spawn(async move {
			while let Some(item) = values.next().await {
				match item {
					Ok(v) => {
						if sink.send(v * 2).await.is_err() {
							return;
						}
					}
					Err(e) => {
						sink.fail(IoFailed {
							message: e.to_string(),
						}
						.into());
						return;
					}
				}
			}
			sink.end();
		});
		Ok(stream)
	}
	async fn reject_early(
		&self,
		_from: Address,
		_values: Stream<u64>,
	) -> Result<u64, streamer::reject_early::Error> {
		Err(NotFound { key: 404 }.into())
	}
	async fn labeled_stream(
		&self,
		_from: Address,
		label: String,
		count: u64,
	) -> Result<generated::test::LabeledStream, streamer::labeled_stream::Error> {
		Ok(generated::test::LabeledStream {
			label,
			values: Stream::from_iter(0..count),
		})
	}
	async fn stream_of_streams(
		&self,
		_from: Address,
		groups: u64,
		per_group: u64,
	) -> Result<
		Stream<generated::test::LabeledStream, streamer::stream_of_streams::Error>,
		streamer::stream_of_streams::Error,
	> {
		let items: Vec<_> = (0..groups)
			.map(|g| {
				let start = g * per_group;
				generated::test::LabeledStream {
					label: format!("group-{g}"),
					values: Stream::from_iter(start..start + per_group),
				}
			})
			.collect();
		Ok(Stream::from_iter(items))
	}
}

struct InteropCounter {
	value: AtomicU64,
	peer: pinger::Client<Link>,
	drops: Arc<AtomicU64>,
}

impl InteropCounter {
	fn new(initial: u64, peer: pinger::Client<Link>, drops: Arc<AtomicU64>) -> Self {
		Self {
			value: AtomicU64::new(initial),
			peer,
			drops,
		}
	}
}

impl Drop for InteropCounter {
	fn drop(&mut self) {
		let n = self.drops.fetch_add(1, Ordering::SeqCst) + 1;
		let client = self.peer.clone();
		tokio::spawn(async move {
			let _ = client.seen(8000 + n);
		});
	}
}

fn map_counter_err(e: counter::Error) -> factory::Error {
	match e {
		counter::Error::Denied(d) => factory::Error::Denied(d),
		counter::Error::IoFailed(i) => factory::Error::IoFailed(i),
		counter::Error::Codec(c) => factory::Error::Codec(c),
		counter::Error::Rpc(r) => factory::Error::Rpc(r),
	}
}

impl counter::Server for InteropCounter {
	async fn inc(&self, by: u64) -> Result<u64, counter::Error> {
		Ok(self.value.fetch_add(by, Ordering::SeqCst) + by)
	}
	async fn get(&self) -> Result<u64, counter::Error> {
		Ok(self.value.load(Ordering::SeqCst))
	}
	async fn fork(&self) -> Result<Counter, counter::Error> {
		let cur = self.value.load(Ordering::SeqCst);
		Ok(Counter::new(InteropCounter::new(
			cur,
			self.peer.clone(),
			self.drops.clone(),
		)))
	}
	async fn add_stream(&self, count: u64) -> Result<Stream<u64, counter::Error>, counter::Error> {
		let mut vals = Vec::with_capacity(count as usize);
		for _ in 0..count {
			vals.push(self.value.fetch_add(1, Ordering::SeqCst) + 1);
		}
		Ok(Stream::from_iter(vals))
	}
	async fn add_notify(&self, by: u64) {
		self.value.fetch_add(by, Ordering::SeqCst);
	}
	async fn fail(&self, msg: String) -> Result<u64, counter::Error> {
		Err(IoFailed { message: msg }.into())
	}
}

impl factory::Server<Link> for Arc<Peer> {
	async fn create(
		&self,
		from: Address,
		initial: u64,
		fail: bool,
	) -> Result<Counter, factory::Error> {
		if fail {
			return Err(IoFailed {
				message: "rust factory failed".into(),
			}
			.into());
		}
		Ok(Counter::new(InteropCounter::new(
			initial,
			self.pinger(from),
			self.cap_drops.clone(),
		)))
	}
	async fn create_pair(
		&self,
		from: Address,
		label: String,
		a: u64,
		b: u64,
	) -> Result<CounterPair, factory::Error> {
		Ok(CounterPair {
			label,
			first: Counter::new(InteropCounter::new(
				a,
				self.pinger(from),
				self.cap_drops.clone(),
			)),
			second: Counter::new(InteropCounter::new(
				b,
				self.pinger(from),
				self.cap_drops.clone(),
			)),
		})
	}
	async fn sum_two(&self, _from: Address, a: Counter, b: Counter) -> Result<u64, factory::Error> {
		let va = a.get().await.map_err(map_counter_err)?;
		let vb = b.get().await.map_err(map_counter_err)?;
		Ok(va + vb)
	}
	async fn check_local(&self, _from: Address, c: Counter) -> Result<bool, factory::Error> {
		Ok(c.as_local::<InteropCounter>().is_some())
	}
	async fn use_callback(
		&self,
		_from: Address,
		cb: Counter,
		by: u64,
	) -> Result<u64, factory::Error> {
		if by >= 1000 {
			// Exercise Rust -> TS promise pipelining!
			return cb.fork().inc(by - 1000).await.map_err(map_counter_err);
		}
		cb.inc(by).await.map_err(map_counter_err)
	}
	async fn stream_counters(
		&self,
		from: Address,
		count: u64,
	) -> Result<Stream<Counter, factory::Error>, factory::Error> {
		let items: Vec<Counter> = (0..count)
			.map(|i| {
				Counter::new(InteropCounter::new(
					i * 10,
					self.pinger(from),
					self.cap_drops.clone(),
				))
			})
			.collect();
		Ok(Stream::from_iter(items))
	}
	async fn create_session(
		&self,
		from: Address,
		name: String,
	) -> Result<Session, factory::Error> {
		let ctrl_slot: Arc<Mutex<Option<bifrostlink::CapControl<session::Error>>>> =
			Arc::new(Mutex::new(None));
		let (cap, ctrl) = Session::controlled(InteropSession {
			name,
			rpc: self.rpc.clone(),
			peer: from,
			ctrl: ctrl_slot.clone(),
		});
		*ctrl_slot.lock().expect("lock") = Some(ctrl);
		Ok(cap)
	}
}

struct InteropSession {
	name: String,
	rpc: WeakRpc<Link>,
	peer: Address,
	ctrl: Arc<Mutex<Option<bifrostlink::CapControl<session::Error>>>>,
}

impl session::Server for InteropSession {
	fn resume_id(&self) -> Option<Vec<u8>> {
		Some(format!("sess:{}", self.name).into_bytes())
	}

	async fn ping(&self, n: u64) -> Result<u64, session::Error> {
		Ok(n + 100)
	}

	async fn config(&self) -> Result<Stream<String, session::Error>, session::Error> {
		let (stream, sink) = Stream::channel();
		let name = self.name.clone();
		tokio::spawn(async move {
			let _ = sink.push(format!("{name}:v1"));
			tokio::time::sleep(std::time::Duration::from_millis(15)).await;
			let _ = sink.push(format!("{name}:v2"));
			sink.end();
		});
		Ok(stream)
	}

	async fn items(
		&self,
	) -> Result<Stream<CollectionFrame<String, u64>, session::Error>, session::Error> {
		let (stream, sink) = CollectionSink::channel();
		tokio::spawn(async move {
			let _ = sink.send_snapshot(vec![("a".to_owned(), 1u64), ("b".to_owned(), 2u64)]).await;
			tokio::time::sleep(std::time::Duration::from_millis(15)).await;
			let _ = sink.upsert("b".to_owned(), 20);
			let _ = sink.upsert("c".to_owned(), 30);
			let _ = sink.remove("a".to_owned());
			sink.end();
		});
		Ok(stream)
	}

	async fn events(
		&self,
		from: Option<u64>,
	) -> Result<Stream<(u64, String), session::Error>, session::Error> {
		let start = from.map(|c| c + 1).unwrap_or(1);
		if start > 100 {
			return Err(RpcError::Expired.into());
		}
		let (stream, sink) = Stream::channel();
		let name = self.name.clone();
		tokio::spawn(async move {
			let _ = sink.ready();
			for seq in start..=start + 2 {
				let _ = sink.push((seq, format!("{name}:ev{seq}")));
			}
			sink.end();
		});
		Ok(stream)
	}

	async fn output(
		&self,
		from: Option<u64>,
	) -> Result<Stream<(u64, Vec<u8>), session::Error>, session::Error> {
		let data = b"hello world!";
		let offset = from.unwrap_or(0) as usize;
		if offset > data.len() {
			return Err(RpcError::Expired.into());
		}
		let (stream, sink) = Stream::channel();
		let _ = sink.push((data.len() as u64, data[offset..].to_vec()));
		sink.end();
		Ok(stream)
	}

	async fn log(
		&self,
		from: Option<u64>,
	) -> Result<Stream<(u64, String), session::Error>, session::Error> {
		let start = from.map(|c| c + 1).unwrap_or(1);
		let (stream, sink) = Stream::channel();
		tokio::spawn(async move {
			let _ = sink.ready();
			for i in start..=start + 1 {
				if sink.send((i, format!("line-{i}"))).await.is_err() {
					return;
				}
			}
			sink.end();
		});
		Ok(stream)
	}

	async fn attach_pipe(&self, detached: bool) -> Result<Pipe, session::Error> {
		let rpc = self.rpc.clone().upgrade().ok_or_else(|| IoFailed { message: "rpc closed".into() })?;
		let (mut pipe, accept) = rpc
			.remote(self.peer)
			.pipe("session-pipe")
			.await
			.map_err(|e| IoFailed { message: e.to_string() })?;
		if detached {
			pipe.detach();
		}
		tokio::spawn(async move {
			if let Ok(stream) = accept.accept().await {
				echo(stream);
			}
		});
		Ok(pipe)
	}

	async fn slow_op(&self, id: u64) -> Result<u64, session::Error> {
		if id == 999 {
			// Trigger typed NoGrant revocation of this session!
			if let Some(ctrl) = self.ctrl.lock().expect("lock").clone() {
				ctrl.revoke(session::Error::NoGrant(NoGrant {
					grant: "session".into(),
				}));
			}
			tokio::time::sleep(std::time::Duration::from_secs(60)).await;
		}
		Ok(id)
	}

	async fn compacted(&self) -> Result<Stream<String, session::Error>, session::Error> {
		Ok(Stream::from_iter(["k1".to_owned(), "k2".to_owned()]))
	}
}

fn address(arg: Option<String>) -> Address {
	Address(
		arg.and_then(|a| a.parse().ok())
			.expect("usage: interop_peer <me> <peer>"),
	)
}

async fn initiate(me: Address, mut args: impl Iterator<Item = String>) -> hello::Link<Address> {
	let usage = "usage: interop_peer <me> <peer> connect <socket> <secret file> <responder>";
	let [socket, secret, responder] = std::array::from_fn(|_| args.next().expect(usage));
	let secret = std::fs::read(secret).expect("a secret key");
	let key = KeyPair::from_secret(secret.try_into().expect("a secret key has 32 bytes"));
	let responder: PublicKey = std::array::from_fn(|at| {
		u8::from_str_radix(&responder[at * 2..][..2], 16).expect("a public key in hex")
	});
	let methods = Methods::new().method(Initiator::new(key, responder));
	let socket = UnixStream::connect(socket).await.expect("a socket");
	connect(from_socket(socket), &methods, Some(&me))
		.await
		.expect("a peer that says hello")
}

async fn respond(me: Address, peer: Address, known: Option<String>) -> hello::Link<Address> {
	let methods = match known {
		None => Methods::new().trusted(),
		Some(known) => {
			let key = KeyPair::generate();
			let mut out = tokio::io::stdout();
			out.write_all(&key.public()).await.expect("stdout");
			out.flush().await.expect("stdout");
			let hex = |key: &[u8]| key.iter().map(|b| format!("{b:02x}")).collect::<String>();
			Methods::new().method(Responder::new(key, move |key| hex(key) == known))
		}
	};
	let link = accept(from_stdio(), &methods, &me, |_, asked| {
		asked
			.filter(|asked| *asked == peer)
			.ok_or_else(|| "another peer is expected".to_owned())
	});
	link.await.expect("a peer that says hello")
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
		cap_drops: Arc::new(AtomicU64::new(0)),
	});
	pinger::Server::register_endpoints(served.clone(), &rpc);
	giver::Server::register_endpoints(served.clone(), &rpc);
	taker::Server::register_endpoints(served.clone(), &rpc);
	piper::Server::register_endpoints(served.clone(), &rpc);
	errors::Server::register_endpoints(served.clone(), &rpc);
	streamer::Server::register_endpoints(served.clone(), &rpc);
	factory::Server::register_endpoints(served, &rpc);
	let weak_rpc = rpc.clone().downgrade();
	Session::register_resume(&rpc, move |from, resume_id| {
		let weak_rpc = weak_rpc.clone();
		async move {
			let s = String::from_utf8(resume_id.to_vec()).map_err(|_| RpcError::Expired)?;
			let Some(name) = s.strip_prefix("sess:") else {
				return Err(RpcError::Expired.into());
			};
			if name == "expired" {
				return Err(RpcError::Expired.into());
			}
			if name == "nogrant" {
				return Err(NoGrant {
					grant: "resume".into(),
				}
				.into());
			}
			let ctrl_slot: Arc<Mutex<Option<bifrostlink::CapControl<session::Error>>>> =
				Arc::new(Mutex::new(None));
			let (cap, ctrl) = Session::controlled(InteropSession {
				name: name.to_owned(),
				rpc: weak_rpc,
				peer: from,
				ctrl: ctrl_slot.clone(),
			});
			*ctrl_slot.lock().expect("lock") = Some(ctrl);
			Ok(cap)
		}
	});
	let link = match args.next() {
		Some(mode) if mode == "connect" => initiate(me, args).await,
		known => respond(me, peer, known).await,
	};
	rpc.add_link(link, Rtt(0)).expect("first link");
	std::future::pending::<()>().await;
}
