fn encoded_len(len: usize) -> usize {
	len + len.div_ceil(7)
}

fn decoded_len(encoded: usize) -> usize {
	let Some(m) = encoded.checked_sub(1) else {
		return 0;
	};
	m - m / 8
}

pub fn encode(bytes: &[u8]) -> String {
	let len = bytes.len();
	let mut out = vec![0u8; encoded_len(len)];
	for (i, &byte) in bytes.iter().enumerate() {
		out[i] = byte & 0x7f;
		out[len + i / 8] |= (byte >> 7) << (i % 8);
	}
	out.into_iter().map(char::from).collect()
}

pub fn decode(s: &str) -> Option<Vec<u8>> {
	let chars = s
		.chars()
		.map(|c| u8::try_from(c).ok())
		.collect::<Option<Vec<u8>>>()?;
	let len = decoded_len(chars.len());
	if encoded_len(len) != chars.len() {
		return None;
	}
	let (data, overhead) = chars.split_at(len);
	Some(
		data.iter()
			.enumerate()
			.map(|(i, &c)| c | (((overhead[i / 8] >> (i % 8)) & 1) << 7))
			.collect(),
	)
}

#[cfg(test)]
mod tests {
	use std::collections::HashSet;

	use super::*;

	struct XorShift(u64);
	impl XorShift {
		fn bytes(&mut self, len: usize) -> Vec<u8> {
			(0..len)
				.map(|_| {
					self.0 ^= self.0 << 13;
					self.0 ^= self.0 >> 7;
					self.0 ^= self.0 << 17;
					(self.0 >> 24) as u8
				})
				.collect()
		}
	}

	fn latin1(codes: &[u8]) -> String {
		codes.iter().copied().map(char::from).collect()
	}

	fn check(bytes: &[u8]) {
		let encoded = encode(bytes);
		assert_eq!(encoded.chars().count(), encoded_len(bytes.len()));
		assert!(encoded.chars().all(|c| c <= '\u{ff}'));
		assert_eq!(decode(&encoded).as_deref(), Some(bytes));
	}

	#[test]
	fn round_trip_exhaustive_small() {
		check(&[]);
		for len in 1..4usize {
			let step = 3 + 10u64.pow(len as u32);
			let mut v = step;
			while v < 1 << (8 * len) {
				check(&v.to_be_bytes()[8 - len..]);
				v += step;
			}
		}
	}

	#[test]
	fn round_trip_random() {
		let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
		for len in (4..200).chain([1053, 2048, 11302]) {
			check(&rng.bytes(len));
		}
	}

	#[test]
	fn fixed_vectors() {
		assert_eq!(encode(&[]), "");
		assert_eq!(encode(&[0x00]), "\u{0}\u{0}");
		assert_eq!(encode(&[0xff]), "\u{7f}\u{1}");
		assert_eq!(
			encode(&[0x80; 8]),
			format!("{}\u{ff}\u{0}", "\u{0}".repeat(8))
		);
		assert_eq!(
			encode(&[0x80; 9]),
			format!("{}\u{ff}\u{1}", "\u{0}".repeat(9))
		);

		let vectors: &[(&[u8], &[u8])] = &[
			(&[], &[]),
			(&[0x00], &[0x00, 0x00]),
			(&[0xff], &[0x7f, 0x01]),
			(
				&[0x80; 8],
				&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0x00],
			),
			(&[0x01, 0x81, 0x7f, 0xfe], &[0x01, 0x01, 0x7f, 0x7e, 0x0a]),
			(
				&[0x80, 0x00, 0xff, 0x7f, 0x81, 0x01, 0xc0],
				&[0x00, 0x00, 0x7f, 0x7f, 0x01, 0x01, 0x40, 0x55],
			),
			(
				&[0x80; 9],
				&[
					0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff, 0x01,
				],
			),
			(
				&[
					0x5a, 0x7f, 0xa4, 0xc9, 0xee, 0x13, 0x38, 0x5d, 0x82, 0xa7, 0xcc, 0xf1, 0x16,
					0x3b, 0x60,
				],
				&[
					0x5a, 0x7f, 0x24, 0x49, 0x6e, 0x13, 0x38, 0x5d, 0x02, 0x27, 0x4c, 0x71, 0x16,
					0x3b, 0x60, 0x1c, 0x0f, 0x00,
				],
			),
			(b"hello", &[0x68, 0x65, 0x6c, 0x6c, 0x6f, 0x00]),
			(
				b"12345678",
				&[0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x00, 0x00],
			),
			(
				"\u{43f}\u{440}\u{438}\u{432}\u{435}\u{442}".as_bytes(),
				&[
					0x50, 0x3f, 0x51, 0x00, 0x50, 0x38, 0x50, 0x32, 0x50, 0x35, 0x51, 0x02, 0xff,
					0x0f,
				],
			),
		];
		for (bytes, codes) in vectors {
			let expected = latin1(codes);
			assert_eq!(encode(bytes), expected, "{bytes:02x?}");
			assert_eq!(decode(&expected).as_deref(), Some(*bytes), "{bytes:02x?}");
		}
	}

	#[test]
	fn decode_is_as_lenient_as_reference() {
		assert_eq!(decode("\u{80}\u{0}"), Some(vec![0x80]));
		assert_eq!(
			decode(&format!("{}\u{ff}\u{ff}", "\u{0}".repeat(8))),
			Some(vec![0x80; 8])
		);
		assert_eq!(
			decode("\u{1}\u{2}\u{3}\u{ff}"),
			Some(vec![0x81, 0x82, 0x83])
		);
	}

	#[test]
	fn decode_rejects_invalid() {
		assert_eq!(decode("a"), None);
		assert_eq!(decode("\u{100}\u{0}"), None);
		assert_eq!(decode("\u{0}\u{100}"), None);
		assert_eq!(decode("\u{1f600}\u{0}"), None);
		assert_eq!(decode(&"\u{0}".repeat(9)), None);
	}

	#[test]
	fn overhead_validity() {
		for (bytes, encoded) in [(0, 0), (1, 2), (7, 8), (8, 10), (9, 11)] {
			assert_eq!(encoded_len(bytes), encoded, "bytes = {bytes}");
			assert_eq!(decoded_len(encoded), bytes, "encoded = {encoded}");
		}
	}

	#[test]
	fn overhead() {
		for len in 0..4096 {
			assert_eq!(decoded_len(encoded_len(len)), len);
		}
		let valid: HashSet<usize> = (0..4096).map(encoded_len).collect();
		for enc in 0..4096usize {
			let reference = if enc == 0 {
				0
			} else {
				(7 * enc - 7).div_ceil(8)
			};
			assert_eq!(decoded_len(enc), reference, "enc = {enc}");
			assert_eq!(
				decode(&"\u{0}".repeat(enc)).is_some(),
				valid.contains(&enc),
				"enc = {enc}"
			);
		}
		let invalid: Vec<usize> = (0..40).filter(|e| !valid.contains(e)).collect();
		assert_eq!(invalid, [1, 9, 17, 25, 33]);
	}
}
