//! `Noise_IK_25519_ChaChaPoly_BLAKE2s` for links: the initiator knows the key of the responder, and
//! can send data in its first step.
//!
//! [`method`] makes it a way to link. The rest reads or writes no transport, and is compiled to wasm
//! for TypeScript.

use std::fmt;

use clatter::NqHandshakeCore;
use clatter::bytearray::SensitiveByteArray;
use clatter::cipherstate::CipherState;
use clatter::crypto::cipher::ChaChaPoly;
use clatter::crypto::dh::X25519;
use clatter::crypto::hash::Blake2s;
use clatter::handshakepattern::noise_ik;
use clatter::traits::{Dh, Handshaker};

use crate::random::SystemRng;

#[cfg(not(target_arch = "wasm32"))]
pub mod method;
mod random;
#[cfg(target_arch = "wasm32")]
mod wasm;

pub const METHOD: &str = "Noise_IK_25519_ChaChaPoly_BLAKE2s";

pub const KEY_LEN: usize = 32;
/// The longest step, and the longest part of a sealed message.
pub const MAX_STEP: usize = 65535;
const TAG: usize = 16;

pub type PublicKey = [u8; KEY_LEN];

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
	#[error("the peer has another key, or the message was changed")]
	Refused,
	#[error("the step doesn't fit into {MAX_STEP} bytes")]
	TooLong,
	#[error("the handshake expects another call")]
	OutOfTurn,
	#[error("an earlier message failed, or there were too many")]
	Ended,
}

#[derive(Clone)]
pub struct KeyPair(clatter::KeyPair<PublicKey, <X25519 as Dh>::PrivateKey>);

impl KeyPair {
	/// # Panics
	///
	/// If the system has no randomness.
	#[must_use]
	pub fn generate() -> Self {
		Self(X25519::genkey_rng(&mut SystemRng).expect("x25519 keys can be made of any bytes"))
	}

	#[must_use]
	pub fn from_secret(secret: [u8; KEY_LEN]) -> Self {
		let secret = SensitiveByteArray::new(secret);
		Self(clatter::KeyPair {
			public: X25519::pubkey(&secret),
			secret,
		})
	}

	#[must_use]
	pub fn public(&self) -> PublicKey {
		self.0.public
	}

	#[must_use]
	pub fn secret(&self) -> [u8; KEY_LEN] {
		*self.0.secret
	}
}

impl fmt::Debug for KeyPair {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("KeyPair")
			.field("public", &self.0.public)
			.finish_non_exhaustive()
	}
}

type Noise = NqHandshakeCore<X25519, ChaChaPoly, Blake2s, SystemRng>;

/// The initiator writes a step and reads one, the responder the other way around.
///
/// After an error, the handshake can't go on.
pub struct Handshake(Noise);

impl Handshake {
	/// Both sides have to give the same prologue.
	#[must_use]
	pub fn initiator(prologue: &[u8], key: &KeyPair, responder: PublicKey) -> Self {
		Self::new(prologue, true, key, Some(responder))
	}

	#[must_use]
	pub fn responder(prologue: &[u8], key: &KeyPair) -> Self {
		Self::new(prologue, false, key, None)
	}

	fn new(prologue: &[u8], initiator: bool, key: &KeyPair, peer: Option<PublicKey>) -> Self {
		let key = Some(key.0.clone());
		let noise = Noise::new(noise_ik(), prologue, initiator, key, None, peer, None);
		Self(noise.expect("the pattern has its keys"))
	}

	/// The payload of the first step can be read by whoever gets the key of the responder later, and
	/// is accepted again when someone repeats the step.
	pub fn write(&mut self, payload: &[u8]) -> Result<Vec<u8>, Error> {
		if self.0.is_finished() || !self.0.is_write_turn() {
			return Err(Error::OutOfTurn);
		}
		let overhead = self
			.0
			.get_next_message_overhead()
			.map_err(|_| Error::OutOfTurn)?;
		let len = payload.len() + overhead;
		if len > MAX_STEP {
			return Err(Error::TooLong);
		}
		let mut step = vec![0; len];
		let written = self
			.0
			.write_message(payload, &mut step)
			.map_err(|_| Error::Refused)?;
		step.truncate(written);
		Ok(step)
	}

	/// Gives the payload of the step.
	pub fn read(&mut self, step: &[u8]) -> Result<Vec<u8>, Error> {
		if self.0.is_finished() || self.0.is_write_turn() {
			return Err(Error::OutOfTurn);
		}
		if step.len() > MAX_STEP {
			return Err(Error::TooLong);
		}
		let overhead = self
			.0
			.get_next_message_overhead()
			.map_err(|_| Error::OutOfTurn)?;
		let len = step.len().checked_sub(overhead).ok_or(Error::Refused)?;
		let mut payload = vec![0; len];
		let read = self
			.0
			.read_message(step, &mut payload)
			.map_err(|_| Error::Refused)?;
		payload.truncate(read);
		Ok(payload)
	}

	/// The key of the peer. A responder has it after the first step, and has to check it.
	#[must_use]
	pub fn peer(&self) -> Option<PublicKey> {
		self.0.get_remote_static()
	}

	#[must_use]
	pub fn is_finished(&self) -> bool {
		self.0.is_finished()
	}

	pub fn finish(self) -> Result<(Sealer, Opener), Error> {
		if !self.0.is_finished() {
			return Err(Error::OutOfTurn);
		}
		let initiator = self.0.is_initiator();
		let ciphers = self.0.finalize().map_err(|_| Error::OutOfTurn)?.take();
		let (to_responder, to_initiator) = (
			ciphers.initiator_to_responder,
			ciphers.responder_to_initiator,
		);
		let (ours, theirs) = if initiator {
			(to_responder, to_initiator)
		} else {
			(to_initiator, to_responder)
		};
		Ok((Sealer(Some(ours)), Opener(Some(theirs))))
	}
}

/// Authenticated with each part, so that a message can't be cut off between two.
const MORE: &[u8] = &[0];
const LAST: &[u8] = &[1];

pub struct Sealer(Option<CipherState<ChaChaPoly>>);

impl Sealer {
	/// Messages of any length are sealed, and have to be opened in the same order.
	pub fn seal(&mut self, message: &[u8]) -> Result<Vec<u8>, Error> {
		const PART: usize = MAX_STEP - TAG;

		let mut cipher = self.0.take().ok_or(Error::Ended)?;
		let parts = message.len().div_ceil(PART).max(1);
		let mut sealed = vec![0; message.len() + parts * TAG];
		for (at, to) in sealed.chunks_mut(MAX_STEP).enumerate() {
			let from = &message[at * PART..][..to.len() - TAG];
			let position = if at + 1 == parts { LAST } else { MORE };
			cipher
				.encrypt_with_ad(position, from, to)
				.map_err(|_| Error::Ended)?;
		}
		self.0 = Some(cipher);
		Ok(sealed)
	}
}

pub struct Opener(Option<CipherState<ChaChaPoly>>);

impl Opener {
	/// Fails if the message was changed, repeated, left out or reordered, and from then on always.
	pub fn open(&mut self, sealed: &[u8]) -> Result<Vec<u8>, Error> {
		let mut cipher = self.0.take().ok_or(Error::Ended)?;
		let parts = sealed.len().div_ceil(MAX_STEP);
		if parts == 0 {
			return Err(Error::Refused);
		}
		let mut message = Vec::with_capacity(sealed.len());
		for (at, from) in sealed.chunks(MAX_STEP).enumerate() {
			let len = from.len().checked_sub(TAG).ok_or(Error::Refused)?;
			let start = message.len();
			message.resize(start + len, 0);
			let position = if at + 1 == parts { LAST } else { MORE };
			cipher
				.decrypt_with_ad(position, from, &mut message[start..])
				.map_err(|_| Error::Refused)?;
		}
		self.0 = Some(cipher);
		Ok(message)
	}
}
