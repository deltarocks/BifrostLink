export type Key = string;

export function keyOf(bytes: Uint8Array): Key {
	let out = '';
	for (let i = 0; i < bytes.length; i += 0x2000) {
		out += String.fromCharCode(...bytes.subarray(i, i + 0x2000));
	}
	return out;
}

export function bytesOf(key: Key): Uint8Array {
	const out = new Uint8Array(key.length);
	for (let i = 0; i < key.length; i++) {
		out[i] = key.charCodeAt(i);
	}
	return out;
}
