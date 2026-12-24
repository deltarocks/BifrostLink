//! What two peers tell each other before a link exists: who they are, which protocol they speak,
//! and how they prove it.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use tokio::time::timeout;
use tracing::warn;

use crate::hello_wire::link_message::Message;
use crate::hello_wire::{Hello, HelloHeader, LinkMessage, Ready};
use crate::hello_wire::{hello_header, link_message};
use crate::{AddressT, Port, pds};

/// Can't start any other message: it would be a request with a target that doesn't exist.
const PREFIX: &[u8] = b"\x60BFRL";
const VERSION: u32 = 1;
const TRUSTED: &str = "none";
const MAX_STEPS: usize = 16;
const PATIENCE: Duration = Duration::from_secs(10);
const LAST_WORDS: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
	Initiator,
	Responder,
}

/// A way in which peers prove who they are.
pub trait Method: Send + Sync {
	/// The same on both sides, and another one if anything about the steps changes.
	fn name(&self) -> &str;

	/// Has to make sure that the peer was given the same prologue.
	fn start(&self, role: Role, prologue: &[u8]) -> Box<dyn Exchange>;
}

/// One run of a [`Method`].
pub trait Exchange: Send {
	/// The initiator begins, so that only its first call gets no step of the peer.
	///
	/// An error is the reason for which the peer is refused. It is told to the peer.
	fn step(&mut self, received: Option<Bytes>) -> BoxFuture<'_, Result<Step, String>>;
}

pub enum Step {
	/// Sends this, and waits for the next step of the peer.
	Continue(Bytes),
	/// Sends this, if there is something, and is finished.
	Finish(Option<Bytes>, Outcome),
}

#[derive(Default)]
pub struct Outcome {
	/// What was proven about the peer, as its key.
	pub key: Option<Bytes>,
	/// Applied to everything after the steps.
	pub transport: Option<Transport>,
}

pub type Transform = Box<dyn FnMut(&[u8]) -> Result<Vec<u8>, String> + Send>;

pub struct Transport {
	pub seal: Transform,
	pub open: Transform,
}

/// How a side is willing to link, best first.
#[derive(Clone, Default)]
pub struct Methods {
	/// `None` is for a transport that is trusted.
	offered: Vec<Option<Arc<dyn Method>>>,
	patience: Option<Duration>,
}

fn name(method: Option<&Arc<dyn Method>>) -> &str {
	method.map_or(TRUSTED, |method| method.name())
}

impl Methods {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	/// Accepts whoever is at the other end of the transport, as for a process that was started here.
	#[must_use]
	pub fn trusted(mut self) -> Self {
		self.offered.push(None);
		self
	}

	#[must_use]
	pub fn method(mut self, method: impl Method + 'static) -> Self {
		self.offered.push(Some(Arc::new(method)));
		self
	}

	/// How long the peer may take for each message, 10 seconds by default.
	#[must_use]
	pub fn patience(mut self, patience: Duration) -> Self {
		self.patience = Some(patience);
		self
	}

	fn find(&self, wanted: &str) -> Option<usize> {
		self.offered
			.iter()
			.position(|method| name(method.as_ref()) == wanted)
	}
}

#[derive(Debug, thiserror::Error)]
pub enum HelloError {
	#[error("the transport was closed before the link was made")]
	Closed,
	#[error("the peer sent no hello in time, or is too old to know it")]
	TimedOut,
	#[error("the peer refused the link: {0}")]
	Refused(String),
	#[error("refused the peer: {0}")]
	Unacceptable(String),
}

fn unacceptable(reason: impl Into<String>) -> HelloError {
	HelloError::Unacceptable(reason.into())
}

/// What is known about the peer besides its address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proof {
	/// `None` if the transport was trusted.
	pub method: Option<String>,
	pub key: Option<Bytes>,
}

/// A transport whose ends know each other, for [`Rpc::add_link`](crate::Rpc::add_link).
#[derive(Debug)]
pub struct Link<A> {
	pub(crate) me: A,
	pub(crate) peer: A,
	pub(crate) port: Port,
	proof: Proof,
}

impl<A> Link<A> {
	pub fn me(&self) -> &A {
		&self.me
	}

	pub fn peer(&self) -> &A {
		&self.peer
	}

	pub fn proof(&self) -> &Proof {
		&self.proof
	}
}

fn encode(message: Message) -> Bytes {
	let message = LinkMessage {
		message: Some(message),
	};
	let mut output = pds::Output::new();
	output.write(PREFIX);
	link_message::serialize(&message, &mut output).expect("has no limits");
	output.into_inner().into()
}

fn decode(message: &[u8]) -> Option<Message> {
	let mut input = pds::Input::new(message.strip_prefix(PREFIX)?);
	link_message::deserialize(&mut input).ok()?.message
}

fn encode_address<A: AddressT>(address: &A) -> Result<Vec<u8>, HelloError> {
	let mut output = pds::Output::new();
	address
		.encode(&mut output)
		.map_err(|e| unacceptable(format!("the address can't be encoded: {e}")))?;
	Ok(output.into_inner())
}

fn decode_address<A: AddressT>(address: &[u8]) -> Result<A, HelloError> {
	let mut input = pds::Input::new(address);
	match A::decode(&mut input) {
		Ok(address) if input.remaining() == 0 => Ok(address),
		_ => Err(unacceptable("the address can't be read")),
	}
}

fn header(role: Role, me: Option<Vec<u8>>, methods: Vec<String>) -> Vec<u8> {
	let header = HelloHeader {
		responder: role == Role::Responder,
		oldest: VERSION,
		newest: VERSION,
		me,
		methods,
	};
	let mut output = pds::Output::new();
	hello_header::serialize(&header, &mut output).expect("has no limits");
	output.into_inner()
}

fn read_header(header: &[u8], role: Role) -> Result<HelloHeader, HelloError> {
	let header = hello_header::deserialize(&mut pds::Input::new(header))
		.map_err(|e| unacceptable(format!("the hello can't be read: {e}")))?;
	if header.responder != (role == Role::Responder) {
		return Err(unacceptable("both sides have the same role"));
	}
	if !(header.oldest..=header.newest).contains(&VERSION) {
		return Err(unacceptable(format!(
			"it speaks the versions {} to {}, and this side {VERSION}",
			header.oldest, header.newest
		)));
	}
	Ok(header)
}

struct Wire {
	port: Port,
	patience: Duration,
}

impl Wire {
	fn new(port: Port, methods: &Methods) -> Self {
		Self {
			port,
			patience: methods.patience.unwrap_or(PATIENCE),
		}
	}

	async fn send_raw(&mut self, message: Bytes) -> Result<(), HelloError> {
		let sent = timeout(self.patience, self.port.sender.send(message)).await;
		match sent.map_err(|_| HelloError::TimedOut)? {
			Ok(()) => Ok(()),
			Err(_) => Err(self.why_closed().await),
		}
	}

	/// A peer that refuses closes the transport too, which can be noticed first.
	async fn why_closed(&mut self) -> HelloError {
		loop {
			match self.receive_raw().await {
				Ok(message) => {
					if let Some(Message::Refused(reason)) = decode(&message) {
						return HelloError::Refused(reason);
					}
				}
				Err(_) => return HelloError::Closed,
			}
		}
	}

	async fn send(&mut self, message: Message) -> Result<(), HelloError> {
		self.send_raw(encode(message)).await
	}

	async fn receive_raw(&mut self) -> Result<Bytes, HelloError> {
		timeout(self.patience, self.port.receiver.recv())
			.await
			.map_err(|_| HelloError::TimedOut)?
			.ok_or(HelloError::Closed)
	}

	async fn receive(&mut self) -> Result<Message, HelloError> {
		match decode(&self.receive_raw().await?) {
			Some(Message::Refused(reason)) => Err(HelloError::Refused(reason)),
			Some(message) => Ok(message),
			None => Err(unacceptable("a message isn't a part of the hello")),
		}
	}

	async fn receive_hello(&mut self) -> Result<Hello, HelloError> {
		match self.receive().await? {
			Message::Hello(hello) => Ok(hello),
			_ => Err(unacceptable("it didn't say hello")),
		}
	}

	/// Tells the peer why, and lets the transport deliver it before it is dropped.
	async fn close(self, error: &HelloError) {
		let Port {
			sender,
			mut receiver,
			abort_handle: _running,
		} = self.port;
		let reason = match error {
			HelloError::Unacceptable(reason) => reason.clone(),
			HelloError::TimedOut => "it took too long".to_owned(),
			HelloError::Closed | HelloError::Refused(_) => return,
		};
		let _ = timeout(LAST_WORDS, async move {
			let _ = sender.send(encode(Message::Refused(reason))).await;
			drop(sender);
			while receiver.recv().await.is_some() {}
		})
		.await;
	}

	/// Goes on until the own side of the method is finished.
	async fn exchange(
		&mut self,
		exchange: &mut dyn Exchange,
		mut received: Option<Bytes>,
	) -> Result<Outcome, HelloError> {
		for _ in 0..MAX_STEPS {
			let step = match received.take() {
				Some(step) => step,
				None => match self.receive().await? {
					Message::Step(step) => step.into(),
					_ => return Err(unacceptable("it didn't go on with the method")),
				},
			};
			match exchange.step(Some(step)).await.map_err(unacceptable)? {
				Step::Continue(step) => self.send(Message::Step(step.to_vec())).await?,
				Step::Finish(step, outcome) => {
					if let Some(step) = step {
						self.send(Message::Step(step.to_vec())).await?;
					}
					return Ok(outcome);
				}
			}
		}
		Err(unacceptable("the method has too many steps"))
	}

	async fn send_ready(
		&mut self,
		ready: Ready,
		transport: &mut Option<Transport>,
	) -> Result<(), HelloError> {
		let mut message = encode(Message::Ready(ready));
		if let Some(transport) = transport {
			message = (transport.seal)(&message).map_err(unacceptable)?.into();
		}
		self.send_raw(message).await
	}

	async fn receive_ready(
		&mut self,
		responder_header: &[u8],
		transport: &mut Option<Transport>,
	) -> Result<Ready, HelloError> {
		let mut message = self.receive_raw().await?;
		if let Some(Message::Refused(reason)) = decode(&message) {
			return Err(HelloError::Refused(reason));
		}
		if let Some(transport) = transport {
			message = (transport.open)(&message).map_err(unacceptable)?.into();
		}
		match decode(&message) {
			Some(Message::Ready(ready)) if ready.responder_header == responder_header => Ok(ready),
			Some(Message::Ready(_)) => Err(unacceptable("the hello was changed on the way")),
			_ => Err(unacceptable("it isn't ready after the last step")),
		}
	}
}

struct Agreed<A> {
	me: A,
	peer: A,
	proof: Proof,
	transport: Option<Transport>,
}

impl<A: AddressT> Agreed<A> {
	fn link(self, port: Port) -> Result<Link<A>, HelloError> {
		let port = match self.transport {
			Some(transport) => sealed(port, transport),
			None => port,
		};
		Ok(Link {
			me: self.me,
			peer: self.peer,
			port,
			proof: self.proof,
		})
	}
}

/// Greets the peer at the other end, which has to [`accept`].
///
/// Asks for an address, or lets the peer choose one.
pub async fn connect<A: AddressT>(
	port: Port,
	methods: &Methods,
	asked: Option<&A>,
) -> Result<Link<A>, HelloError> {
	let mut wire = Wire::new(port, methods);
	match initiate(&mut wire, methods, asked).await {
		Ok(agreed) => agreed.link(wire.port),
		Err(e) => {
			wire.close(&e).await;
			Err(e)
		}
	}
}

/// Answers a peer that wants to [`connect`].
///
/// Once it is known who the peer is, `admit` decides which address it gets, given the one it asks
/// for. The reason for a refusal is told to the peer.
pub async fn accept<A: AddressT>(
	port: Port,
	methods: &Methods,
	me: &A,
	admit: impl FnOnce(&Proof, Option<A>) -> Result<A, String>,
) -> Result<Link<A>, HelloError> {
	let mut wire = Wire::new(port, methods);
	match respond(&mut wire, methods, me, admit).await {
		Ok(agreed) => agreed.link(wire.port),
		Err(e) => {
			wire.close(&e).await;
			Err(e)
		}
	}
}

async fn begin(
	method: &dyn Method,
	header: &[u8],
) -> Result<(Box<dyn Exchange>, Bytes, Option<Outcome>), HelloError> {
	let mut exchange = method.start(Role::Initiator, header);
	match exchange.step(None).await.map_err(unacceptable)? {
		Step::Continue(step) => Ok((exchange, step, None)),
		Step::Finish(step, outcome) => Ok((exchange, step.unwrap_or_default(), Some(outcome))),
	}
}

async fn initiate<A: AddressT>(
	wire: &mut Wire,
	methods: &Methods,
	asked: Option<&A>,
) -> Result<Agreed<A>, HelloError> {
	let names = methods.offered.iter().map(|m| name(m.as_ref()).to_owned());
	let me = asked.map(encode_address).transpose()?;
	let header = header(Role::Initiator, me, names.collect());
	let mut begun = match methods.offered.first() {
		Some(Some(method)) => Some(begin(&**method, &header).await?),
		_ => None,
	};
	wire.send(Message::Hello(Hello {
		header: header.clone(),
		step: begun.as_ref().map(|(_, step, _)| step.to_vec()),
	}))
	.await?;

	let answer = wire.receive_hello().await?;
	let theirs = read_header(&answer.header, Role::Responder)?;
	let chosen = match theirs.methods.as_slice() {
		[chosen] => methods.find(chosen),
		_ => None,
	};
	let chosen = chosen.ok_or_else(|| unacceptable("it chose a method that wasn't offered"))?;
	let method = methods.offered[chosen].as_ref();

	let mut outcome = Outcome::default();
	if let Some(method) = method {
		let mut answer = answer.step.map(Bytes::from);
		if chosen != 0 {
			let again = begin(&**method, &header).await?;
			wire.send(Message::Step(again.1.to_vec())).await?;
			begun = Some(again);
			answer = None;
		}
		let (mut exchange, _, finished) = begun.expect("begun for the first and for others");
		outcome = match finished {
			Some(outcome) => outcome,
			None => wire.exchange(&mut *exchange, answer).await?,
		};
	}

	let mut transport = outcome.transport;
	let ready = Ready {
		responder_header: answer.header.clone(),
		you: None,
	};
	wire.send_ready(ready, &mut transport).await?;
	let ready = wire.receive_ready(&answer.header, &mut transport).await?;
	let given = ready
		.you
		.ok_or_else(|| unacceptable("it gave this side no address"))?;
	let peer = theirs
		.me
		.ok_or_else(|| unacceptable("it didn't say its address"))?;
	Ok(Agreed {
		me: decode_address(&given)?,
		peer: decode_address(&peer)?,
		proof: Proof {
			method: method.map(|method| method.name().to_owned()),
			key: outcome.key,
		},
		transport,
	})
}

async fn respond<A: AddressT>(
	wire: &mut Wire,
	methods: &Methods,
	me: &A,
	admit: impl FnOnce(&Proof, Option<A>) -> Result<A, String>,
) -> Result<Agreed<A>, HelloError> {
	let hello = wire.receive_hello().await?;
	let theirs = read_header(&hello.header, Role::Initiator)?;
	let asked = theirs.me.as_deref().map(decode_address).transpose()?;
	let (at, chosen) = theirs
		.methods
		.iter()
		.enumerate()
		.find_map(|(at, name)| Some((at, methods.find(name)?)))
		.ok_or_else(|| unacceptable("it offers no method that this side accepts"))?;
	let method = methods.offered[chosen].as_ref();
	let header = header(
		Role::Responder,
		Some(encode_address(me)?),
		vec![name(method).to_owned()],
	);
	let mut answer = Hello {
		header: header.clone(),
		step: None,
	};

	let outcome = match method {
		None => {
			wire.send(Message::Hello(answer)).await?;
			Outcome::default()
		}
		Some(method) => {
			let mut exchange = method.start(Role::Responder, &hello.header);
			let mut finished = None;
			if at == 0 {
				let step = hello
					.step
					.ok_or_else(|| unacceptable("the first step is missing"))?;
				let step = exchange.step(Some(step.into())).await;
				answer.step = match step.map_err(unacceptable)? {
					Step::Continue(step) => Some(step.to_vec()),
					Step::Finish(step, outcome) => {
						finished = Some(outcome);
						step.map(|step| step.to_vec())
					}
				};
			}
			wire.send(Message::Hello(answer)).await?;
			match finished {
				Some(outcome) => outcome,
				None => wire.exchange(&mut *exchange, None).await?,
			}
		}
	};

	let proof = Proof {
		method: method.map(|method| method.name().to_owned()),
		key: outcome.key,
	};
	let peer = admit(&proof, asked).map_err(unacceptable)?;
	if peer == *me {
		return Err(unacceptable("both sides have the same address"));
	}
	let mut transport = outcome.transport;
	let ready = Ready {
		responder_header: header.clone(),
		you: Some(encode_address(&peer)?),
	};
	wire.send_ready(ready, &mut transport).await?;
	wire.receive_ready(&header, &mut transport).await?;
	Ok(Agreed {
		me: me.clone(),
		peer,
		proof,
		transport,
	})
}

fn sealed(port: Port, transport: Transport) -> Port {
	let Transport { mut seal, mut open } = transport;
	Port::new(move |mut rx, tx| async move {
		let Port {
			sender,
			mut receiver,
			abort_handle: _running,
		} = port;
		let output = async move {
			while let Some(message) = rx.recv().await {
				match seal(&message) {
					Ok(message) => {
						if sender.send(message.into()).await.is_err() {
							break;
						}
					}
					Err(e) => {
						warn!("a message can't be sealed, closing the link: {e}");
						break;
					}
				}
			}
			drop(sender);
			std::future::pending::<()>().await;
		};
		let input = async move {
			while let Some(message) = receiver.recv().await {
				match open(&message) {
					Ok(message) => {
						if tx.send(message.into()).await.is_err() {
							break;
						}
					}
					Err(e) => {
						warn!("a message can't be opened, closing the link: {e}");
						break;
					}
				}
			}
		};
		tokio::select! {
			() = output => {}
			() = input => {}
		}
	})
}

#[cfg(test)]
mod tests {
	use std::time::Duration;

	use bytes::Bytes;
	use futures::future::BoxFuture;

	use super::{
		Exchange, Hello, HelloError, Link, Message, Method, Methods, Outcome, PREFIX, Proof, Role,
		Step, Transport, accept, connect, decode, encode, encode_address, hello_header,
	};
	use crate::testing::generated::test::pinger;
	use crate::testing::{TestConfig, answering};
	use crate::{AddLinkError, Port, Rpc, Rtt, pds};

	/// Any number of steps, each of which repeats the prologue. Seals by adding a counter.
	struct Rounds {
		name: &'static str,
		steps: usize,
	}

	struct Run {
		left: usize,
		prologue: Vec<u8>,
	}

	fn counting(sign: u8) -> super::Transform {
		let mut count = 1u8;
		Box::new(move |message| {
			count = count.wrapping_add(2);
			let shift = count.wrapping_mul(sign);
			let mut message: Vec<u8> = message.iter().map(|b| b.wrapping_add(shift)).collect();
			if sign == 1 {
				message.push(message.iter().fold(count, |sum, b| sum.wrapping_add(*b)));
			} else {
				let sum = message.pop().ok_or("empty")?.wrapping_sub(shift);
				let sealed = message.iter().map(|b| b.wrapping_sub(shift));
				if sealed.fold(count, u8::wrapping_add) != sum {
					return Err("changed on the way".to_owned());
				}
			}
			Ok(message)
		})
	}

	impl Method for Rounds {
		fn name(&self) -> &str {
			self.name
		}

		fn start(&self, _: Role, prologue: &[u8]) -> Box<dyn Exchange> {
			Box::new(Run {
				left: self.steps,
				prologue: prologue.to_vec(),
			})
		}
	}

	impl Exchange for Run {
		fn step(&mut self, received: Option<Bytes>) -> BoxFuture<'_, Result<Step, String>> {
			Box::pin(async move {
				if let Some(received) = received {
					if received != self.prologue {
						return Err("another prologue".to_owned());
					}
					self.left -= 1;
				}
				let done = |send| {
					let outcome = Outcome {
						key: Some(Bytes::from_static(b"key")),
						transport: Some(Transport {
							seal: counting(1),
							open: counting(255),
						}),
					};
					Ok(Step::Finish(send, outcome))
				};
				let send = Bytes::from(self.prologue.clone());
				match self.left {
					0 => done(None),
					1 => done(Some(send)),
					_ => {
						self.left -= 1;
						Ok(Step::Continue(send))
					}
				}
			})
		}
	}

	fn rounds(name: &'static str, steps: usize) -> Methods {
		Methods::new().method(Rounds { name, steps })
	}

	/// Both ends of a transport, whose messages pass `change`, given the number of the message.
	fn wired(change: impl Fn(usize, Bytes) -> Bytes + Send + 'static) -> (Port, Port) {
		let (a, mut from_a) = Port::pair();
		let (b, mut from_b) = Port::pair();
		tokio::spawn(async move {
			let mut count = 0;
			loop {
				let (message, to) = tokio::select! {
					message = from_a.receiver.recv() => (message, &from_b.sender),
					message = from_b.receiver.recv() => (message, &from_a.sender),
				};
				let Some(message) = message else { break };
				if to.send(change(count, message)).await.is_err() {
					break;
				}
				count += 1;
			}
		});
		(a, b)
	}

	fn as_asked(_: &Proof, asked: Option<u32>) -> Result<u32, String> {
		asked.ok_or_else(|| "no address".to_owned())
	}

	type Linked = Result<Link<u32>, HelloError>;

	async fn meet((a, b): (Port, Port), ours: &Methods, theirs: &Methods) -> (Linked, Linked) {
		tokio::join!(connect(a, ours, Some(&1)), accept(b, theirs, &2, as_asked))
	}

	async fn answers(near: Link<u32>, far: Link<u32>) {
		let a = Rpc::<TestConfig>::new(1);
		let b = Rpc::<TestConfig>::new(2);
		answering(&b);
		a.add_link(near, Rtt(0)).expect("the first link");
		b.add_link(far, Rtt(0)).expect("the first link");
		let client = pinger::Client::new(a.remote(2));
		for value in 0..5 {
			assert_eq!(client.ping(value).await.expect("answered"), value + 1);
		}
	}

	#[tokio::test]
	async fn a_trusted_transport_becomes_a_link() {
		let trusted = Methods::new().trusted();
		let (near, far) = meet(wired(|_, m| m), &trusted, &trusted).await;
		let (near, far) = (near.expect("linked"), far.expect("linked"));
		assert_eq!((near.me(), near.peer()), (&1, &2));
		assert_eq!((far.me(), far.peer()), (&2, &1));
		assert_eq!(near.proof().method, None);
		answers(near, far).await;
	}

	#[tokio::test]
	async fn a_method_can_have_any_number_of_steps() {
		for steps in 1..=8 {
			let methods = rounds("rounds", steps);
			let (near, far) = meet(wired(|_, m| m), &methods, &methods).await;
			let (near, far) = (near.expect("linked"), far.expect("linked"));
			assert_eq!(far.proof().method.as_deref(), Some("rounds"));
			assert_eq!(far.proof().key.as_deref(), Some(&b"key"[..]));
			answers(near, far).await;
		}
		let methods = rounds("rounds", 80);
		let (near, far) = meet(wired(|_, m| m), &methods, &methods).await;
		assert!(near.is_err() && far.is_err());
	}

	#[tokio::test]
	async fn the_best_method_of_the_initiator_that_both_have_is_used() {
		let two = Rounds {
			name: "b",
			steps: 2,
		};
		let ours = rounds("a", 3).method(two).trusted();
		for (theirs, chosen) in [
			(rounds("b", 2), Some("b")),
			(rounds("b", 2).trusted(), Some("b")),
			(Methods::new().trusted(), None),
			(rounds("c", 2).trusted(), None),
		] {
			let (near, far) = meet(wired(|_, m| m), &ours, &theirs).await;
			let (near, far) = (near.expect("linked"), far.expect("linked"));
			assert_eq!(near.proof().method.as_deref(), chosen);
			assert_eq!(near.proof(), far.proof());
			answers(near, far).await;
		}
	}

	#[tokio::test]
	async fn the_peer_is_told_why_it_is_refused() {
		let ours = Methods::new().trusted();
		for theirs in [Methods::new(), rounds("a", 1)] {
			let (near, far) = meet(wired(|_, m| m), &ours, &theirs).await;
			let Err(HelloError::Refused(told)) = near else {
				panic!("not refused: {near:?}")
			};
			let Err(HelloError::Unacceptable(reason)) = far else {
				panic!("accepted: {far:?}")
			};
			assert_eq!(told, reason);
			assert!(reason.contains("no method"));
		}

		for methods in [Methods::new().trusted(), rounds("a", 2), rounds("a", 3)] {
			let (a, b) = wired(|_, m| m);
			let (near, far) = tokio::join!(
				connect(a, &methods, Some(&1)),
				accept(b, &methods, &2, |_, _| Err("not today".to_owned()))
			);
			assert!(matches!(near, Err(HelloError::Refused(reason)) if reason == "not today"));
			assert!(far.is_err());
		}
	}

	#[tokio::test]
	async fn the_responder_can_choose_the_address() {
		let trusted = Methods::new().trusted();
		let (a, b) = wired(|_, m| m);
		let (near, far) = tokio::join!(
			connect::<u32>(a, &trusted, None),
			accept(b, &trusted, &2, |proof, asked| {
				assert_eq!((proof.method.as_ref(), asked), (None, None));
				Ok(77)
			})
		);
		assert_eq!(near.expect("linked").me(), &77);
		assert_eq!(far.expect("linked").peer(), &77);

		let (a, b) = wired(|_, m| m);
		let (near, far) = tokio::join!(
			connect(a, &trusted, Some(&2)),
			accept(b, &trusted, &2, as_asked)
		);
		assert!(near.is_err() && far.is_err(), "both have the same address");
	}

	#[tokio::test]
	async fn a_link_belongs_to_one_address_and_is_added_once() {
		let trusted = Methods::new().trusted();
		let rpc = Rpc::<TestConfig>::new(1);
		let mut links = Vec::new();
		for _ in 0..3 {
			let (near, _) = meet(wired(|_, m| m), &trusted, &trusted).await;
			links.push(near.expect("linked"));
		}
		let mut next = || links.pop().expect("three");
		let other = Rpc::<TestConfig>::new(5);
		let refused = other.add_link(next(), Rtt(0));
		assert!(matches!(refused, Err(AddLinkError::OtherAddress(_))));
		rpc.add_link(next(), Rtt(0)).expect("the first");
		let Err(AddLinkError::AlreadyConnected(second)) = rpc.add_link(next(), Rtt(0)) else {
			panic!("two links to one peer")
		};
		rpc.replace_link(second, Rtt(0)).expect("replaced");
	}

	#[tokio::test]
	async fn a_peer_without_a_hello_is_refused() {
		let soon = Methods::new().trusted().patience(Duration::from_millis(50));
		let (a, _silent) = Port::pair();
		let silent = connect::<u32>(a, &soon, Some(&1)).await;
		assert!(matches!(silent, Err(HelloError::TimedOut)));

		for first in [
			&b"\x00\x01"[..],
			b"",
			b"\x60BFR",
			b"\x60BFRL",
			b"\x60BFRL\xff\xff",
		] {
			let (b, old) = Port::pair();
			old.sender
				.send(Bytes::copy_from_slice(first))
				.await
				.expect("sent");
			let refused = accept(b, &soon, &2u32, as_asked).await;
			assert!(matches!(refused, Err(HelloError::Unacceptable(_))));
		}

		let (a, gone) = Port::pair();
		drop(gone);
		let closed = connect::<u32>(a, &soon, Some(&1)).await;
		assert!(matches!(closed, Err(HelloError::Closed)));
	}

	#[tokio::test]
	async fn what_a_newer_peer_adds_is_ignored() {
		let mut header = pds::Output::new();
		let newer = super::HelloHeader {
			responder: false,
			oldest: 1,
			newest: 9,
			me: Some(encode_address(&1u32).expect("encoded")),
			methods: vec!["from the future".to_owned(), "none".to_owned()],
		};
		hello_header::serialize(&newer, &mut header).expect("encoded");
		header.write(&[15 << 3 | 2, 3, 1, 2, 3]);
		let hello = Message::Hello(Hello {
			header: header.into_inner(),
			step: Some(vec![1, 2, 3]),
		});
		let mut hello = encode(hello).to_vec();
		hello.extend([15 << 3, 7]);

		let trusted = Methods::new().trusted();
		let (b, mut peer) = Port::pair();
		peer.sender.send(hello.into()).await.expect("sent");
		let newer = async {
			let answer = peer.receiver.recv().await.expect("answered");
			let Some(Message::Hello(answer)) = decode(&answer) else {
				panic!("no hello")
			};
			let ready = super::Ready {
				responder_header: answer.header,
				you: None,
			};
			peer.sender
				.send(encode(Message::Ready(ready)))
				.await
				.expect("sent");
		};
		let (link, ()) = tokio::join!(accept(b, &trusted, &2, as_asked), newer);
		assert_eq!(link.expect("linked").peer(), &1);
	}

	#[tokio::test]
	async fn a_version_that_this_side_does_not_speak_is_refused() {
		let mut header = pds::Output::new();
		let newer = super::HelloHeader {
			responder: false,
			oldest: 2,
			newest: 9,
			me: None,
			methods: vec!["none".to_owned()],
		};
		hello_header::serialize(&newer, &mut header).expect("encoded");
		let hello = Hello {
			header: header.into_inner(),
			step: None,
		};
		let (b, peer) = Port::pair();
		peer.sender
			.send(encode(Message::Hello(hello)))
			.await
			.expect("sent");
		let refused = accept(b, &Methods::new().trusted(), &2u32, as_asked).await;
		assert!(
			matches!(refused, Err(HelloError::Unacceptable(reason)) if reason.contains("versions 2 to 9"))
		);
	}

	#[tokio::test]
	async fn nothing_passes_before_the_peer_is_ready() {
		let methods = rounds("a", 2);
		let (a, b) = wired(|at, message| match at {
			2 | 3 => Bytes::from_static(b"\x00 an ordinary message"),
			_ => message,
		});
		let (near, far) = meet((a, b), &methods, &methods).await;
		assert!(near.is_err() && far.is_err());
	}

	#[tokio::test]
	async fn a_change_on_the_way_ends_the_hello() {
		let quick = |steps| rounds("rounds", steps).patience(Duration::from_millis(200));
		for (steps, messages) in [(2, 4), (3, 5)] {
			for changed in 0..messages {
				let mut at = PREFIX.len();
				loop {
					let (seen, last) = std::sync::mpsc::channel();
					let ports = wired(move |count, message| {
						if count != changed || at >= message.len() {
							return message;
						}
						let _ = seen.send(());
						let mut message = message.to_vec();
						message[at] ^= 1;
						message.into()
					});
					let (near, far) = meet(ports, &quick(steps), &quick(steps)).await;
					if last.try_recv().is_err() {
						assert!(near.is_ok() && far.is_ok());
						break;
					}
					assert!(
						near.is_err() || far.is_err(),
						"byte {at} of message {changed} with {steps} steps"
					);
					at += 1;
				}
			}
		}
	}
}
