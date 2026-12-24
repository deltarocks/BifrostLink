use bifrostlink_noise::{Error, Handshake, KeyPair, MAX_STEP, Opener, Sealer};

const HELLO: &[u8] = b"hello of the initiator";
const PART: usize = MAX_STEP - 16;

struct Keys {
	client: KeyPair,
	agent: KeyPair,
}

impl Keys {
	fn new() -> Self {
		Self {
			client: KeyPair::generate(),
			agent: KeyPair::generate(),
		}
	}

	fn client(&self) -> Handshake {
		Handshake::initiator(HELLO, &self.client, self.agent.public())
	}

	fn agent(&self) -> Handshake {
		Handshake::responder(HELLO, &self.agent)
	}
}

type Side = (Sealer, Opener);

fn linked() -> (Side, Side) {
	let keys = Keys::new();
	let (mut client, mut agent) = (keys.client(), keys.agent());
	let step = client.write(b"").expect("step 1");
	agent.read(&step).expect("step 1");
	let step = agent.write(b"").expect("step 2");
	client.read(&step).expect("step 2");
	(
		client.finish().expect("finished"),
		agent.finish().expect("finished"),
	)
}

#[test]
fn both_sides_know_each_other_after_two_steps() {
	let keys = Keys::new();
	let (mut client, mut agent) = (keys.client(), keys.agent());

	let step = client.write(b"early").expect("step 1");
	assert!(!step.windows(5).any(|bytes| bytes == b"early"));
	assert_eq!(agent.read(&step).expect("step 1"), b"early");
	assert_eq!(agent.peer(), Some(keys.client.public()));

	let step = agent.write(b"answer").expect("step 2");
	assert_eq!(client.read(&step).expect("step 2"), b"answer");
	assert!(client.is_finished() && agent.is_finished());

	let (mut client_seal, mut client_open) = client.finish().expect("finished");
	let (mut agent_seal, mut agent_open) = agent.finish().expect("finished");
	let sealed = client_seal.seal(b"ready").expect("sealed");
	assert_eq!(agent_open.open(&sealed).expect("opened"), b"ready");
	let sealed = agent_seal.seal(b"ready too").expect("sealed");
	assert_eq!(client_open.open(&sealed).expect("opened"), b"ready too");
}

#[test]
fn another_hello_or_agent_is_refused() {
	let keys = Keys::new();
	let step = keys.client().write(b"").expect("step 1");
	let mut other_hello = Handshake::responder(b"hello of someone else", &keys.agent);
	assert_eq!(other_hello.read(&step), Err(Error::Refused));
	let mut other_agent = Handshake::responder(HELLO, &KeyPair::generate());
	assert_eq!(other_agent.read(&step), Err(Error::Refused));
}

#[test]
fn a_changed_byte_of_a_step_is_refused() {
	let keys = Keys::new();
	let first = keys.client().write(b"early").expect("step 1");
	for at in 0..first.len() {
		let mut changed = first.clone();
		changed[at] ^= 1;
		assert_eq!(keys.agent().read(&changed), Err(Error::Refused), "{at}");
	}
	for len in 0..first.len() {
		assert_eq!(keys.agent().read(&first[..len]), Err(Error::Refused));
	}
}

/// Whoever uses early data has to remember the steps, as the handshake can't tell.
#[test]
fn a_repeated_first_step_is_accepted() {
	let keys = Keys::new();
	let step = keys.client().write(b"early").expect("step 1");
	assert_eq!(keys.agent().read(&step).expect("first"), b"early");
	assert_eq!(keys.agent().read(&step).expect("again"), b"early");
}

#[test]
fn calls_out_of_turn_fail() {
	let keys = Keys::new();
	assert_eq!(keys.agent().write(b""), Err(Error::OutOfTurn));
	assert_eq!(keys.client().read(&[0; 200]), Err(Error::OutOfTurn));
	assert!(matches!(keys.client().finish(), Err(Error::OutOfTurn)));
	let too_long = vec![0; MAX_STEP];
	assert_eq!(keys.client().write(&too_long), Err(Error::TooLong));
	let too_long = vec![0; MAX_STEP + 1];
	assert_eq!(keys.agent().read(&too_long), Err(Error::TooLong));
}

#[test]
fn messages_of_any_length_are_opened() {
	let ((mut seal, _), (_, mut open)) = linked();
	for len in [0, 1, PART - 1, PART, PART + 1, 2 * PART, 1_000_000] {
		let message: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
		let sealed = seal.seal(&message).expect("sealed");
		assert!(open.open(&sealed).expect("opened") == message, "{len}");
	}
}

#[test]
fn a_message_that_was_cut_changed_or_moved_ends_the_link() {
	type Attack = fn(Vec<u8>, Vec<u8>) -> Vec<u8>;
	let attacks: [Attack; 6] = [
		|first, _| first[..MAX_STEP].to_vec(),
		|first, _| first[..first.len() - 1].to_vec(),
		|first, _| first[..MAX_STEP + 3].to_vec(),
		|_, _| Vec::new(),
		|_, second| second,
		|mut first, _| {
			first[MAX_STEP + 5] ^= 1;
			first
		},
	];
	for (at, attack) in attacks.into_iter().enumerate() {
		let ((mut seal, _), (_, mut open)) = linked();
		let first = seal.seal(&vec![7; PART + 100]).expect("sealed");
		let second = seal.seal(b"second").expect("sealed");
		let sent = attack(first.clone(), second);
		assert_eq!(open.open(&sent), Err(Error::Refused), "attack {at}");
		assert_eq!(open.open(&first), Err(Error::Ended), "attack {at}");
	}
}
