const CHUNK = 0x2000;

export function k8EncodedLength(length: number): number {
	return length + Math.ceil(length / 7);
}

export function k8DecodedLength(encodedLength: number): number {
	if (encodedLength === 0) {
		return 0;
	}
	return Math.ceil((7 * encodedLength - 7) / 8);
}

export function k8Encode(bytes: Uint8Array): string {
	const length = bytes.length;
	const out = new Uint8Array(k8EncodedLength(length));
	for (let i = 0; i < length; i++) {
		const byte = bytes[i];
		out[i] = byte & 0x7f;
		out[length + (i >>> 3)] |= (byte >>> 7) << (i & 7);
	}
	let result = '';
	for (let i = 0; i < out.length; i += CHUNK) {
		result += String.fromCharCode(...out.subarray(i, i + CHUNK));
	}
	return result;
}

export function k8Decode(
	encoded: string,
	start = 0,
	end = k8DecodedLength(encoded.length),
): Uint8Array {
	const length = k8DecodedLength(encoded.length);
	if (k8EncodedLength(length) !== encoded.length) {
		throw new RangeError(`${encoded.length} is not a k8 encoded length`);
	}
	if (start < 0 || end < start || end > length) {
		throw new RangeError(`k8 range ${start}..${end} is outside 0..${length}`);
	}
	const out = new Uint8Array(end - start);
	for (let i = start; i < end; i++) {
		const low = encoded.charCodeAt(i);
		const carries = encoded.charCodeAt(length + (i >>> 3));
		if (low > 0xff || carries > 0xff) {
			throw new RangeError(`invalid k8 character at ${i}`);
		}
		out[i - start] = low | (((carries >>> (i & 7)) & 1) << 7);
	}
	return out;
}
