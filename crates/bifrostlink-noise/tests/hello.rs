use std::sync::{Arc, Mutex};

use bifrostlink::hello::{HelloError, Link, Methods, accept, connect};
use bifrostlink::{AddressT, Config, Port, Rpc, Rtt, pds};
use bifrostlink_noise::KeyPair;
use bifrostlink_noise::method::{Initiator, Responder};
use pds::Bytes;
use tokio::sync::mpsc::unbounded_channel;

#[derive(Clone, Copy, Hash, PartialEq, Eq, Debug)]
struct Address(u8);

impl AddressT for Address {
	fn encode(&self, output: &mut pds::Output) -> pds::Result<()> {
		output.write(&[self.0]);
		Ok(())
	}
	fn decode(input: &mut pds::Input<'_>) -> pds::Result<Self> {
		Ok(Self(input.read()?))
	}
}

struct Net;
impl Config for Net {
	type Address = Address;
}

type Seen = Arc<Mutex<Vec<Bytes>>>;

fn wired(seen: &Seen) -> (Port, Port) {
	let (a_out, mut a_in) = unbounded_channel::<Bytes>();
	let (b_out, mut b_in) = unbounded_channel::<Bytes>();
	let port = |out: tokio::sync::mpsc::UnboundedSender<Bytes>, seen: Seen| {
		move |mut rx: tokio::sync::mpsc::Receiver<Bytes>| async move {
			while let Some(message) = rx.recv().await {
				seen.lock().expect("lock").push(message.clone());
				let _ = out.send(message);
			}
		}
	};
	let (send_a, send_b) = (port(a_out, seen.clone()), port(b_out, seen.clone()));
	let a = Port::new(move |rx, tx| async move {
		let receive = async {
			while let Some(message) = b_in.recv().await {
				let _ = tx.send(message).await;
			}
		};
		tokio::join!(send_a(rx), receive);
	});
	let b = Port::new(move |rx, tx| async move {
		let receive = async {
			while let Some(message) = a_in.recv().await {
				let _ = tx.send(message).await;
			}
		};
		tokio::join!(send_b(rx), receive);
	});
	(a, b)
}

type Linked = Result<Link<Address>, HelloError>;

async fn meet(seen: &Seen, ours: Methods, theirs: Methods) -> (Linked, Linked) {
	let (a, b) = wired(seen);
	tokio::join!(
		connect(a, &ours, Some(&Address(1))),
		accept(b, &theirs, &Address(2), |_, asked| asked
			.ok_or_else(|| "no address".to_owned()))
	)
}

#[tokio::test]
async fn a_link_is_encrypted_and_knows_both_keys() {
	let (client, agent) = (KeyPair::generate(), KeyPair::generate());
	let known = client.public();
	let seen = Seen::default();
	let (near, far) = meet(
		&seen,
		Methods::new().method(Initiator::new(client.clone(), agent.public())),
		Methods::new().method(Responder::new(agent.clone(), move |key| *key == known)),
	)
	.await;
	let (near, far) = (near.expect("linked"), far.expect("linked"));
	assert_eq!(near.proof().key.as_deref(), Some(&agent.public()[..]));
	assert_eq!(far.proof().key.as_deref(), Some(&client.public()[..]));
	assert_eq!(seen.lock().expect("lock").len(), 4);

	let (a, b) = (Rpc::<Net>::new(Address(1)), Rpc::<Net>::new(Address(2)));
	let (told, mut heard) = unbounded_channel();
	b.on_datagram(7, move |from, payload| {
		let _ = told.send((from, payload));
	});
	a.add_link(near, Rtt(0)).expect("first link");
	b.add_link(far, Rtt(0)).expect("first link");
	assert!(a.remote(Address(2)).datagram(7, b"a secret"));
	let (from, payload) = heard.recv().await.expect("heard");
	assert_eq!((from, &payload[..]), (Address(1), &b"a secret"[..]));
	let seen = seen.lock().expect("lock");
	let secret = |message: &Bytes| message.windows(8).any(|bytes| bytes == b"a secret");
	assert!(seen.len() > 4 && !seen.iter().any(secret));
}

#[tokio::test]
async fn another_client_or_agent_is_refused() {
	let (client, agent) = (KeyPair::generate(), KeyPair::generate());
	let known = client.public();
	let theirs = || Methods::new().method(Responder::new(agent.clone(), move |key| *key == known));
	let seen = Seen::default();

	let stranger = Initiator::new(KeyPair::generate(), agent.public());
	let (near, far) = meet(&seen, Methods::new().method(stranger), theirs()).await;
	assert!(matches!(near, Err(HelloError::Refused(reason)) if reason.contains("isn't accepted")));
	assert!(far.is_err());

	let mistaken = Initiator::new(client.clone(), KeyPair::generate().public());
	let (near, far) = meet(&seen, Methods::new().method(mistaken), theirs()).await;
	assert!(near.is_err() && far.is_err());

	let trusting = Methods::new().trusted();
	let (near, far) = meet(&seen, trusting, theirs()).await;
	assert!(near.is_err() && far.is_err());

	let wrong_way = Methods::new().method(Responder::new(client, |_| true));
	let (near, _) = meet(&seen, wrong_way, theirs()).await;
	assert!(matches!(near, Err(HelloError::Unacceptable(reason)) if reason.contains("other side")));
}
