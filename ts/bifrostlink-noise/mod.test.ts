import { assert, assertEquals, assertThrows } from '@std/assert';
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
