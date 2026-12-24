use std::sync::Arc;

use bifrostlink::hello::{Exchange, Method, Outcome, Role, Step, Transport};
use bifrostlink::pds::{BoxFuture, Bytes};

use crate::{Handshake, KeyPair, METHOD, PublicKey};

type Accepts = Arc<dyn Fn(&PublicKey) -> bool + Send + Sync>;

/// For [`hello::connect`](bifrostlink::hello::connect), to a peer whose key is known.
#[derive(Clone)]
pub struct Initiator {
	key: KeyPair,
	responder: PublicKey,
}

impl Initiator {
	#[must_use]
	pub fn new(key: KeyPair, responder: PublicKey) -> Self {
		Self { key, responder }
	}
}

/// For [`hello::accept`](bifrostlink::hello::accept).
#[derive(Clone)]
pub struct Responder {
	key: KeyPair,
	accepts: Accepts,
}

impl Responder {
	/// Refuses peers whose key isn't accepted.
	#[must_use]
	pub fn new(key: KeyPair, accepts: impl Fn(&PublicKey) -> bool + Send + Sync + 'static) -> Self {
		Self {
			key,
			accepts: Arc::new(accepts),
		}
	}
}

struct Run {
	handshake: Option<Handshake>,
	accepts: Option<Accepts>,
}

impl Method for Initiator {
	fn name(&self) -> &str {
		METHOD
	}

	fn start(&self, role: Role, prologue: &[u8]) -> Box<dyn Exchange> {
		let handshake = (role == Role::Initiator)
			.then(|| Handshake::initiator(prologue, &self.key, self.responder));
		Box::new(Run {
			handshake,
			accepts: None,
		})
	}
}

impl Method for Responder {
	fn name(&self) -> &str {
		METHOD
	}

	fn start(&self, role: Role, prologue: &[u8]) -> Box<dyn Exchange> {
		let handshake =
			(role == Role::Responder).then(|| Handshake::responder(prologue, &self.key));
		Box::new(Run {
			handshake,
			accepts: Some(self.accepts.clone()),
		})
	}
}

impl Run {
	fn go_on(&mut self, received: Option<Bytes>) -> Result<Step, String> {
		let mut handshake = self
			.handshake
			.take()
			.ok_or("the method was made for the other side of the link")?;
		if let Some(received) = received {
			// What it carries may have been sent before, and isn't used.
			handshake.read(&received).map_err(|e| e.to_string())?;
			if let Some(accepts) = &self.accepts
				&& !handshake.peer().is_some_and(|key| accepts(&key))
			{
				return Err("the key isn't accepted".to_owned());
			}
		}
		let mut send = None;
		if !handshake.is_finished() {
			send = Some(Bytes::from(
				handshake.write(b"").map_err(|e| e.to_string())?,
			));
		}
		if !handshake.is_finished() {
			let send = send.expect("written, as it wasn't finished");
			self.handshake = Some(handshake);
			return Ok(Step::Continue(send));
		}
		let key = handshake.peer().map(|key| Bytes::copy_from_slice(&key));
		let (mut sealer, mut opener) = handshake.finish().map_err(|e| e.to_string())?;
		let transport = Transport {
			seal: Box::new(move |message| sealer.seal(message).map_err(|e| e.to_string())),
			open: Box::new(move |sealed| opener.open(sealed).map_err(|e| e.to_string())),
		};
		let outcome = Outcome {
			key,
			transport: Some(transport),
		};
		Ok(Step::Finish(send, outcome))
	}
}

impl Exchange for Run {
	fn step(&mut self, received: Option<Bytes>) -> BoxFuture<'_, Result<Step, String>> {
		Box::pin(std::future::ready(self.go_on(received)))
	}
}
