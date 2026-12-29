use clatter::rand_core::{CryptoRng, Error, RngCore, impls};

#[derive(Default, Clone)]
pub struct SystemRng;

#[cfg(not(target_arch = "wasm32"))]
fn fill(dest: &mut [u8]) {
	use rand::TryRng as _;

	rand::rngs::SysRng
		.try_fill_bytes(dest)
		.expect("the system has randomness");
}

#[cfg(target_arch = "wasm32")]
fn fill(dest: &mut [u8]) {
	use wasm_bindgen::prelude::*;

	#[wasm_bindgen]
	extern "C" {
		#[wasm_bindgen(js_namespace = ["globalThis", "crypto"], js_name = getRandomValues, catch)]
		fn get_random_values(dest: &mut [u8]) -> Result<(), JsValue>;
	}

	/// <https://developer.mozilla.org/en-US/docs/Web/API/Crypto/getRandomValues#exceptions>
	const MAX: usize = 65536;

	for part in dest.chunks_mut(MAX) {
		assert!(get_random_values(part).is_ok(), "the system has randomness");
	}
}

impl RngCore for SystemRng {
	fn next_u32(&mut self) -> u32 {
		impls::next_u32_via_fill(self)
	}

	fn next_u64(&mut self) -> u64 {
		impls::next_u64_via_fill(self)
	}

	fn fill_bytes(&mut self, dest: &mut [u8]) {
		fill(dest);
	}

	fn try_fill_bytes(&mut self, dest: &mut [u8]) -> Result<(), Error> {
		fill(dest);
		Ok(())
	}
}

impl CryptoRng for SystemRng {}
