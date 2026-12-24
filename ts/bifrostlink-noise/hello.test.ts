import { assert, assertEquals } from '@std/assert';
import { accept, connect } from '../bifrostlink/hello.ts';
import { lengthPrefixed } from '../bifrostlink/ports.ts';
import { duplexPair } from '../bifrostlink/stream.ts';
import {
	codec,
	node,
	Pinger,
	test,
	within,
} from '../bifrostlink/testing/mod.ts';
import { KeyPair, noiseInitiator, noiseResponder } from './mod.ts';

const same = (a: Uint8Array) => (b: Uint8Array) =>
	a.every((byte, i) => byte === b[i]);

const asked = (_: unknown, asked: number | undefined) => asked!;

Deno.test('only the accepted key gets a link', async () => {
	const client = KeyPair.generate();
	const agent = KeyPair.generate();
	const responder = noiseResponder(agent, same(client.publicKey));
	for (const key of [client, KeyPair.generate()]) {
		const [a, b] = duplexPair();
		const initiator = noiseInitiator(key, agent.publicKey);
		const [near, far] = await Promise.allSettled([
			connect(a, { codec, methods: [initiator], me: 1 }),
			accept(b, { codec, methods: [responder], me: 2, admit: asked }),
		]);
		if (key !== client) {
			assert(near.status === 'rejected' && far.status === 'rejected');
			assertEquals(near.reason.reason, "the key isn't accepted");
			continue;
		}
		assert(near.status === 'fulfilled' && far.status === 'fulfilled');
		assertEquals(near.value.proof.key, agent.publicKey);
		assertEquals(far.value.proof.key, client.publicKey);
		const [one, two] = [node(1), node(2)];
		test.Pinger.register_endpoints(new Pinger(), two);
		one.addLink(near.value);
		two.addLink(far.value);
		const pinger = new test.Pinger.Client(one.remote(2));
		assertEquals(await within(pinger.ping({ value: 1n })), 2n);
		one.close();
		two.close();
	}
});

const BINARY = new URL(
	'../../target/debug/interop_peer',
	import.meta.url,
).pathname;

Deno.test('an encrypted link to a rust peer', async () => {
	const key = KeyPair.generate();
	const hex = [...key.publicKey].map((b) => b.toString(16).padStart(2, '0'));
	const child = new Deno.Command(BINARY, {
		args: ['2', '1', hex.join('')],
		stdin: 'piped',
		stdout: 'piped',
	}).spawn();
	const reader = child.stdout.getReader();
	const agent: number[] = [];
	while (agent.length < 32) {
		const { value, done } = await within(reader.read());
		assert(!done);
		agent.push(...value);
	}
	reader.releaseLock();
	assertEquals(agent.length, 32);

	const rpc = node(1);
	const port = lengthPrefixed({
		readable: child.stdout,
		writable: child.stdin,
	});
	const methods = [noiseInitiator(key, new Uint8Array(agent))];
	rpc.addLink(await connect(port, { codec, methods, me: 1 }));
	const pinger = new test.Pinger.Client(rpc.remote(2));
	for (const value of [1n, 2n, 3n]) {
		assertEquals(await within(pinger.ping({ value })), value + 1n);
	}
	rpc.close();
	child.kill();
	await child.status;
});
