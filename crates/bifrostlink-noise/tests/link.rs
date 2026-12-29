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

	fn loaded(&self) -> Self {
		Self {
			client: KeyPair::from_secret(self.client.secret()),
			agent: KeyPair::from_secret(self.agent.secret()),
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
fn every_generated_key_and_first_step_is_another() {
	let keys = Keys::new();
	assert_ne!(keys.client.secret(), keys.agent.secret());
	assert_ne!(keys.client().write(b""), keys.client().write(b""));
}

#[test]
fn a_key_is_saved_and_loaded() {
	let key = KeyPair::generate();
	let loaded = KeyPair::from_secret(key.secret());
	assert_eq!(loaded.public(), key.public());
	assert_eq!(loaded.secret(), key.secret());
}

/// <https://www.rfc-editor.org/rfc/rfc7748#section-6.1>
#[test]
fn the_public_key_is_derived_as_in_rfc_7748() {
	let secret = [
		0x77, 0x07, 0x6d, 0x0a, 0x73, 0x18, 0xa5, 0x7d, 0x3c, 0x16, 0xc1, 0x72, 0x51, 0xb2, 0x66,
		0x45, 0xdf, 0x4c, 0x2f, 0x87, 0xeb, 0xc0, 0x99, 0x2a, 0xb1, 0x77, 0xfb, 0xa5, 0x1d, 0xb9,
		0x2c, 0x2a,
	];
	let public = [
		0x85, 0x20, 0xf0, 0x09, 0x89, 0x30, 0xa7, 0x54, 0x74, 0x8b, 0x7d, 0xdc, 0xb4, 0x3e, 0xf7,
		0x5a, 0x0d, 0xbf, 0x3a, 0x0d, 0x26, 0x38, 0x1a, 0xf4, 0xeb, 0xa4, 0xa9, 0x8e, 0xaa, 0x9b,
		0x4e, 0x6a,
	];
	assert_eq!(KeyPair::from_secret(secret).public(), public);
}

#[test]
fn debug_shows_only_the_public_key() {
	let key = KeyPair::from_secret([7; 32]);
	let expected = format!("KeyPair {{ public: {:?}, .. }}", key.public());
	assert_eq!(format!("{key:?}"), expected);
}

#[test]
fn loaded_keys_link_with_the_saved_ones() {
	let keys = Keys::new();
	let loaded = keys.loaded();
	for (near, far) in [(&loaded, &keys), (&keys, &loaded), (&loaded, &loaded)] {
		let (mut client, mut agent) = (near.client(), far.agent());
		let step = client.write(b"").expect("step 1");
		agent.read(&step).expect("step 1");
		let step = agent.write(b"").expect("step 2");
		client.read(&step).expect("step 2");
		assert_eq!(client.peer(), Some(keys.agent.public()));
		assert_eq!(agent.peer(), Some(keys.client.public()));
		let (mut seal, _) = client.finish().expect("finished");
		let (_, mut open) = agent.finish().expect("finished");
		let sealed = seal.seal(b"ready").expect("sealed");
		assert_eq!(open.open(&sealed).expect("opened"), b"ready");
	}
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
