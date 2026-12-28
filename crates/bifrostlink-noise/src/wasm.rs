use wasm_bindgen::prelude::*;

use crate::{Error, KEY_LEN, Opener, PublicKey, Sealer};

fn error(error: Error) -> JsError {
	JsError::new(&error.to_string())
}

fn public_key(key: &[u8]) -> Result<PublicKey, JsError> {
	key.try_into()
		.map_err(|_| JsError::new(&format!("a public key has {KEY_LEN} bytes")))
}

#[wasm_bindgen]
pub struct KeyPair(crate::KeyPair);

#[wasm_bindgen]
impl KeyPair {
	pub fn generate() -> Self {
		Self(crate::KeyPair::generate())
	}

	#[wasm_bindgen(js_name = fromSecret)]
	pub fn from_secret(secret: &[u8]) -> Result<KeyPair, JsError> {
		let secret = secret
			.try_into()
			.map_err(|_| JsError::new(&format!("a secret key has {KEY_LEN} bytes")))?;
		Ok(Self(crate::KeyPair::from_secret(secret)))
	}

	#[wasm_bindgen(getter, js_name = publicKey)]
	pub fn public_key(&self) -> Vec<u8> {
		self.0.public().to_vec()
	}

	#[wasm_bindgen(getter)]
	pub fn secret(&self) -> Vec<u8> {
		self.0.secret().to_vec()
	}
}

#[wasm_bindgen]
pub struct Handshake(crate::Handshake);

#[wasm_bindgen]
impl Handshake {
	pub fn initiator(
		prologue: &[u8],
		key: &KeyPair,
		responder: &[u8],
	) -> Result<Handshake, JsError> {
		let responder = public_key(responder)?;
		let handshake = crate::Handshake::initiator(prologue, &key.0, responder);
		Ok(Self(handshake))
	}

	pub fn responder(prologue: &[u8], key: &KeyPair) -> Self {
		Self(crate::Handshake::responder(prologue, &key.0))
	}

	pub fn write(&mut self, payload: &[u8]) -> Result<Vec<u8>, JsError> {
		self.0.write(payload).map_err(error)
	}

	pub fn read(&mut self, step: &[u8]) -> Result<Vec<u8>, JsError> {
		self.0.read(step).map_err(error)
	}

	#[wasm_bindgen(getter)]
	pub fn peer(&self) -> Option<Vec<u8>> {
		self.0.peer().map(|key| key.to_vec())
	}

	#[wasm_bindgen(getter)]
	pub fn finished(&self) -> bool {
		self.0.is_finished()
	}

	/// The handshake can't be used afterwards.
	pub fn finish(self) -> Result<Transport, JsError> {
		let (sealer, opener) = self.0.finish().map_err(error)?;
		Ok(Transport { sealer, opener })
	}
}

#[wasm_bindgen]
pub struct Transport {
	sealer: Sealer,
	opener: Opener,
}

#[wasm_bindgen]
impl Transport {
	pub fn seal(&mut self, message: &[u8]) -> Result<Vec<u8>, JsError> {
		self.sealer.seal(message).map_err(error)
	}

	pub fn open(&mut self, sealed: &[u8]) -> Result<Vec<u8>, JsError> {
		self.opener.open(sealed).map_err(error)
	}
}

#[wasm_bindgen]
pub fn method() -> String {
	crate::METHOD.to_owned()
}
