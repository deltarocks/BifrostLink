import { assertEquals, assertThrows } from '@std/assert';
import { k8Decode, k8DecodedLength, k8Encode, k8EncodedLength } from './k8.ts';

function chars(s: string): number[] {
	return [...s].map((c) => c.charCodeAt(0));
}

function xorshift(seed: number): () => number {
	let x = seed >>> 0;
	return () => {
		x ^= x << 13;
		x >>>= 0;
		x ^= x >>> 17;
		x ^= x << 5;
		x >>>= 0;
		return x & 0xff;
	};
}

Deno.test('k8 vectors match the Rust codec', () => {
	const vectors: Array<[number[], number[]]> = [
		[[], []],
		[[0x00], [0x00, 0x00]],
		[[0xff], [0x7f, 0x01]],
		[Array(8).fill(0x80), [...Array(8).fill(0), 0xff, 0x00]],
		[Array(9).fill(0x80), [...Array(9).fill(0), 0xff, 0x01]],
		[[0x01, 0x81, 0x7f, 0xfe], [0x01, 0x01, 0x7f, 0x7e, 0x0a]],
		[
			[0x80, 0x00, 0xff, 0x7f, 0x81, 0x01, 0xc0],
			[0x00, 0x00, 0x7f, 0x7f, 0x01, 0x01, 0x40, 0x55],
		],
	];
	for (const [bytes, encoded] of vectors) {
		assertEquals(chars(k8Encode(new Uint8Array(bytes))), encoded);
		assertEquals(
			k8Decode(String.fromCharCode(...encoded)),
			new Uint8Array(bytes),
		);
	}
});

Deno.test('k8 round trips', () => {
	const next = xorshift(0x2545f491);
	for (const len of [...Array(200).keys(), 1053, 2048, 11302, 1 << 20]) {
		const bytes = new Uint8Array(len).map(next);
		const encoded = k8Encode(bytes);
		assertEquals(encoded.length, k8EncodedLength(len));
		assertEquals(k8Decode(encoded), bytes);
	}
});

Deno.test('k8 decodes ranges', () => {
	const input = new Uint8Array([
		0xd0,
		0xbf,
		0xd1,
		0x80,
		0xd0,
		0xb8,
		0xd0,
		0xb2,
		0xd0,
		0xb5,
		0xd1,
		0x82,
	]);
	const encoded = k8Encode(input);
	assertEquals(k8Decode(encoded, 4, 10), input.slice(4, 10));
	assertEquals(
		k8Decode(k8Encode(new TextEncoder().encode('hello')), 1, 4),
		new TextEncoder().encode('ell'),
	);
});

Deno.test('k8 lengths', () => {
	for (const [bytes, encoded] of [[0, 0], [1, 2], [7, 8], [8, 10], [9, 11]]) {
		assertEquals(k8EncodedLength(bytes), encoded);
		assertEquals(k8DecodedLength(encoded), bytes);
	}
	for (let i = 0; i < 4096; i++) {
		assertEquals(k8DecodedLength(k8EncodedLength(i)), i);
	}
});

Deno.test('k8 decodes like the original codec', () => {
	assertEquals(k8Decode(String.fromCharCode(0x80, 0)), new Uint8Array([0x80]));
	assertEquals(
		k8Decode(String.fromCharCode(0x01, 0xfe)),
		new Uint8Array([0x01]),
	);
});

Deno.test('k8 rejects invalid input', () => {
	assertThrows(() => k8Decode('\u0000'), RangeError);
	assertThrows(() => k8Decode(String.fromCharCode(0x100, 0)), RangeError);
	assertThrows(() => k8Decode(String.fromCharCode(0, 0x100)), RangeError);
});
