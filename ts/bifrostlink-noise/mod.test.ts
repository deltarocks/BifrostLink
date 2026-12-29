import {
	assert,
	assertEquals,
	assertNotEquals,
	assertThrows,
} from '@std/assert';
import { Handshake, KeyPair, method } from './mod.ts';

const text = (text: string) => new TextEncoder().encode(text);
const hello = text('hello of the initiator');

Deno.test('both sides know each other after two steps', () => {
	assertEquals(method(), 'Noise_IK_25519_ChaChaPoly_BLAKE2s');
	const clientKey = KeyPair.generate();
	const agentKey = KeyPair.generate();
	const client = Handshake.initiator(hello, clientKey, agentKey.publicKey);
	const agent = Handshake.responder(hello, agentKey);

	assertEquals(agent.read(client.write(text('early'))), text('early'));
	assertEquals(agent.peer, clientKey.publicKey);
	assertEquals(client.read(agent.write(text('answer'))), text('answer'));
	assert(client.finished && agent.finished);

	const near = client.finish();
	const far = agent.finish();
	const long = new Uint8Array(200_000).map((_, i) => i);
	assertEquals(far.open(near.seal(long)), long);
	assertEquals(near.open(far.seal(text('back'))), text('back'));
});

Deno.test('every generated key and first step is another', () => {
	const [a, b] = [KeyPair.generate(), KeyPair.generate()];
	assertNotEquals(a.secret, b.secret);
	const step = () => Handshake.initiator(hello, a, b.publicKey).write(text(''));
	assertNotEquals(step(), step());
});

Deno.test('a key is saved and loaded', () => {
	const key = KeyPair.generate();
	const loaded = KeyPair.fromSecret(key.secret);
	assertEquals(loaded.publicKey, key.publicKey);
	assertEquals(loaded.secret, key.secret);
	for (const len of [0, 31, 33]) {
		assertThrows(
			() => KeyPair.fromSecret(new Uint8Array(len)),
			Error,
			'a secret key has 32 bytes',
		);
	}
});

Deno.test('loaded keys link with the saved ones', () => {
	const clientKey = KeyPair.generate();
	const agentKey = KeyPair.generate();
	const loadedClient = KeyPair.fromSecret(clientKey.secret);
	const loadedAgent = KeyPair.fromSecret(agentKey.secret);
	for (
		const [ours, theirs] of [
			[loadedClient, agentKey],
			[clientKey, loadedAgent],
			[loadedClient, loadedAgent],
		]
	) {
		const client = Handshake.initiator(hello, ours, agentKey.publicKey);
		const agent = Handshake.responder(hello, theirs);
		agent.read(client.write(text('')));
		client.read(agent.write(text('')));
		assertEquals(client.peer, agentKey.publicKey);
		assertEquals(agent.peer, clientKey.publicKey);
		const near = client.finish();
		const far = agent.finish();
		assertEquals(far.open(near.seal(text('ready'))), text('ready'));
	}
});

Deno.test('another hello, key or message is refused', () => {
	const clientKey = KeyPair.generate();
	const agentKey = KeyPair.generate();
	assertThrows(
		() => Handshake.initiator(hello, clientKey, new Uint8Array(31)),
		Error,
		'32 bytes',
	);
	const step = Handshake.initiator(hello, clientKey, agentKey.publicKey)
		.write(text('early'));
	for (
		const agent of [
			Handshake.responder(text('another hello'), agentKey),
			Handshake.responder(hello, KeyPair.generate()),
		]
	) {
		assertThrows(() => agent.read(step), Error, 'another key');
	}
});
