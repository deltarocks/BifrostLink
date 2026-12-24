import { assert, assertEquals, assertRejects } from '@std/assert';
import {
	accept,
	type AcceptOptions,
	connect,
	HelloError,
	type Method,
	type Transport,
	TRUSTED,
} from './hello.ts';
import { duplexPair } from './stream.ts';
import { codec, node, Pinger, test, within } from './testing/mod.ts';

const text = (text: string) => new TextEncoder().encode(text);

function counting(sign: number): (message: Uint8Array) => Uint8Array {
	let count = 0;
	return (message) => {
		count += sign;
		return message.map((byte) => byte + count);
	};
}

const transport = (): Transport => ({ seal: counting(1), open: counting(-1) });

/** Any number of steps, each of which repeats the prologue. */
function rounds(name: string, steps: number): Method {
	return {
		name,
		start(_, prologue) {
			let left = steps;
			return {
				step(received) {
					if (received !== null) {
						assertEquals(received, prologue, 'another prologue');
						left--;
					}
					const finished = { key: text('key'), transport: transport() };
					if (left === 0) {
						return { finished };
					}
					if (left === 1) {
						return { send: prologue, finished };
					}
					left--;
					return { send: prologue };
				},
			};
		},
	};
}

const asAsked: AcceptOptions<number>['admit'] = (_, asked) => {
	if (asked === undefined) {
		throw new Error('no address');
	}
	return asked;
};

type Methods = AcceptOptions<number>['methods'];

function meet(ours: Methods, theirs: Methods, admit = asAsked) {
	const [a, b] = duplexPair();
	return Promise.allSettled([
		connect(a, { codec, methods: ours, me: 1 }),
		accept(b, { codec, methods: theirs, me: 2, admit }),
	]);
}

async function linked(ours: Methods, theirs: Methods) {
	const [near, far] = await meet(ours, theirs);
	assert(near.status === 'fulfilled', String(near));
	assert(far.status === 'fulfilled', String(far));
	const a = node(1);
	const b = node(2);
	test.Pinger.register_endpoints(new Pinger(), b);
	a.addLink(near.value);
	b.addLink(far.value);
	const client = new test.Pinger.Client(a.remote(2));
	for (const value of [1n, 2n, 3n]) {
		assertEquals(await within(client.ping({ value })), value + 1n);
	}
	a.close();
	b.close();
	assertEquals(near.value.proof, far.value.proof);
	return near.value.proof;
}

Deno.test('a trusted transport becomes a link', async () => {
	assertEquals(await linked([TRUSTED], [TRUSTED]), {});
});

Deno.test('a method can have any number of steps', async () => {
	for (let steps = 1; steps <= 8; steps++) {
		const methods = [rounds('rounds', steps)];
		assertEquals(await linked(methods, methods), {
			method: 'rounds',
			key: text('key'),
		});
	}
	const endless = [rounds('rounds', 80)];
	const ends = await meet(endless, endless);
	assert(ends.every(({ status }) => status === 'rejected'));
});

Deno.test('the best method of the initiator that both have is used', async () => {
	const ours = [rounds('a', 3), rounds('b', 2), TRUSTED] as const;
	const b = rounds('b', 2);
	assertEquals((await linked(ours, [b])).method, 'b');
	assertEquals((await linked(ours, [TRUSTED, b])).method, 'b');
	assertEquals((await linked(ours, [TRUSTED])).method, undefined);
});

Deno.test('the peer is told why it is refused', async () => {
	const today = () => {
		throw new Error('not today');
	};
	for (
		const [ours, theirs, admit, reason] of [
			[[TRUSTED], [], asAsked, 'offers no method'],
			[[TRUSTED], [TRUSTED], today, 'not today'],
			[[rounds('a', 2)], [rounds('a', 2)], today, 'not today'],
			[[rounds('a', 3)], [rounds('a', 3)], today, 'not today'],
			[[TRUSTED], [TRUSTED], () => 2, 'the same address'],
		] as const
	) {
		const [near, far] = await meet(ours, theirs, admit);
		assert(near.status === 'rejected' && far.status === 'rejected');
		assertEquals(near.reason.code, 'refused');
		assertEquals(far.reason.code, 'unacceptable');
		assertEquals(near.reason.reason, far.reason.reason);
		assert(near.reason.reason.includes(reason), near.reason.reason);
	}
});

Deno.test('the responder can choose the address', async () => {
	const [a, b] = duplexPair();
	const methods = [TRUSTED] as const;
	const [near, far] = await Promise.all([
		connect(a, { codec, methods }),
		accept(b, { codec, methods, me: 2, admit: () => 77 }),
	]);
	assertEquals([near.me, near.peer, far.me, far.peer], [77, 2, 2, 77]);
});

Deno.test('a peer without a hello is refused', async () => {
	const options = { codec, methods: [TRUSTED], patienceMs: 50 } as const;
	const [silent] = duplexPair();
	const late = await assertRejects(() => connect(silent, options), HelloError);
	assertEquals(late.code, 'timed_out');

	for (const first of [[0, 1], [], [0x60, 0x42, 0x46, 0x52, 0x4c, 0xff]]) {
		const [b, old] = duplexPair();
		const writer = old.writable.getWriter();
		writer.write(new Uint8Array(first)).catch(() => {});
		const refused = await assertRejects(
			() => accept(b, { ...options, me: 2, admit: asAsked }),
			HelloError,
		);
		assertEquals(refused.code, 'unacceptable');
	}
});

Deno.test('a link is only added to the rpc with its address', async () => {
	const [near] = await meet([TRUSTED], [TRUSTED]);
	assert(near.status === 'fulfilled');
	const other = node(5);
	await assertRejects(
		// deno-lint-ignore require-await
		async () => other.addLink(near.value),
		Error,
		'another address',
	);
	other.close();
});
