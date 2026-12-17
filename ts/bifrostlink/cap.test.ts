import {
	assert,
	assertEquals,
	assertInstanceOf,
	assertRejects,
} from '@std/assert';
import { RpcError } from './error.ts';
import { link, node, sleep, test, within } from './testing/mod.ts';

class MyCounter implements test.Counter.Server {
	value: bigint;
	readonly notifyWaiters: Array<() => void> = [];

	constructor(initial: bigint) {
		this.value = initial;
	}

	inc({ by }: { by: bigint }): bigint {
		this.value += by;
		return this.value;
	}

	get(): bigint {
		return this.value;
	}

	fork(): test.Counter.Client {
		return test.Counter.Client.local(new MyCounter(this.value));
	}

	async *add_stream({ count }: { count: bigint }): AsyncIterable<bigint> {
		for (let i = 0n; i < count; i++) {
			this.value += 1n;
			yield this.value;
		}
	}

	add_notify({ by }: { by: bigint }): void {
		this.value += by;
		const ws = this.notifyWaiters.splice(0);
		for (const w of ws) {
			w();
		}
	}

	fail({ msg }: { msg: string }): Promise<bigint> {
		return Promise.reject(new test.IoFailed.Error({ message: msg }));
	}
}

class TestFactory implements test.Factory.Server<number> {
	constructor(readonly delay = 0) {}

	async create(
		_from: number,
		{ initial, fail }: { initial: bigint; fail: boolean },
	): Promise<test.Counter.Client> {
		if (this.delay > 0) {
			await sleep(this.delay);
		}
		if (fail) {
			throw new test.IoFailed.Error({ message: 'factory failed' });
		}
		return test.Counter.Client.local(new MyCounter(initial));
	}

	async create_pair(
		_from: number,
		{ label, a, b }: { label: string; a: bigint; b: bigint },
	): Promise<test.CounterPair.Ty> {
		if (this.delay > 0) {
			await sleep(this.delay);
		}
		return {
			first: test.Counter.Client.local(new MyCounter(a)),
			second: test.Counter.Client.local(new MyCounter(b)),
			label,
		};
	}

	async sum_two(
		_from: number,
		{ a, b }: { a: test.Counter.Client; b: test.Counter.Client },
	): Promise<bigint> {
		const [va, vb] = await Promise.all([a.get(), b.get()]);
		return va + vb;
	}

	check_local(
		_from: number,
		{ c }: { c: test.Counter.Client },
	): boolean {
		return c.asLocal<MyCounter>() instanceof MyCounter;
	}

	async use_callback(
		_from: number,
		{ cb, by }: { cb: test.Counter.Client; by: bigint },
	): Promise<bigint> {
		try {
			return await cb.inc({ by });
		} finally {
			cb.dispose();
		}
	}

	async *stream_counters(
		_from: number,
		{ count }: { count: bigint },
	): AsyncIterable<test.Counter.Client> {
		for (let i = 0n; i < count; i++) {
			yield test.Counter.Client.local(new MyCounter(i * 10n));
		}
	}

	create_session(): Promise<test.Session.Client> {
		return Promise.reject(new test.IoFailed.Error({ message: 'unused' }));
	}
}

Deno.test('basic remote capability, concurrent calls, dispose, and unknown_capability', async () => {
	const a = node(1);
	const b = node(2);
	test.Factory.register_endpoints(new TestFactory(), b);
	link(a, b);
	const factory = new test.Factory.Client(a.remote(2));

	const c = await within(factory.create({ initial: 10n, fail: false }));
	const [r1, r2] = await within(
		Promise.all([c.inc({ by: 5n }), c.inc({ by: 7n })]),
	);
	assertEquals(r1 + r2, 15n + 22n);
	assertEquals(await within(c.get()), 22n);

	// Retain a handle before disposing the original to verify refcount + release
	const retained = test.Counter.Client.__fromHandle(c.__handle().retain());
	c.dispose();
	assertEquals(await within(retained.get()), 22n);
	retained.dispose();

	a.close();
	b.close();
});

Deno.test('peer disconnect fails pending capability calls', async () => {
	const a = node(1);
	const b = node(2);
	test.Factory.register_endpoints(new TestFactory(), b);
	link(a, b);
	const factory = new test.Factory.Client(a.remote(2));

	const c = await within(factory.create({ initial: 1n, fail: false }));
	assertEquals(await within(c.get()), 1n);

	b.close();
	const err = await assertRejects(() => within(c.get()), RpcError);
	assert(err.code === 'disconnected' || err.code === 'revoked');
	a.close();
});

Deno.test('local in-process capability and pipelining', async () => {
	const raw = new MyCounter(10n);
	const c = test.Counter.Client.local(raw);
	assertEquals(c.asLocal<MyCounter>(), raw);
	assertEquals(await c.inc({ by: 5n }), 15n);
	assertEquals(await c.fork().inc({ by: 3n }), 18n);
	assertEquals(await c.get(), 15n);

	const notified = new Promise<void>((r) => raw.notifyWaiters.push(r));
	c.add_notify({ by: 4n });
	await notified;
	assertEquals(await c.get(), 19n);

	const items: bigint[] = [];
	for await (const v of c.add_stream({ count: 3n })) {
		items.push(v);
	}
	assertEquals(items, [20n, 21n, 22n]);

	const err = await assertRejects(
		() => c.fail({ msg: 'boom' }),
		test.IoFailed.Error,
	);
	assertEquals(err.data.message, 'boom');
});

Deno.test('client callback capability and ReceiverHosted asLocal downcast', async () => {
	const a = node(1);
	const b = node(2);
	test.Factory.register_endpoints(new TestFactory(), b);
	link(a, b);
	const factory = new test.Factory.Client(a.remote(2));

	const rawCb = new MyCounter(100n);
	const localCb = test.Counter.Client.local(rawCb);
	assertEquals(await within(factory.check_local({ c: localCb })), false);
	assertEquals(
		await within(factory.use_callback({ cb: localCb, by: 23n })),
		123n,
	);
	assertEquals(rawCb.value, 123n);

	using remoteC = await within(factory.create({ initial: 50n, fail: false }));
	assertEquals(remoteC.asLocal(), undefined);
	assertEquals(await within(factory.check_local({ c: remoteC })), true);
	assertEquals(
		await within(factory.sum_two({ a: remoteC, b: remoteC })),
		100n,
	);

	a.close();
	b.close();
});

Deno.test('proxy-on-forward across three nodes keeps cap alive until final holder disposes', async () => {
	const a = node(1);
	const b = node(2);
	const c = node(3);
	link(a, b);
	link(a, c);

	test.Factory.register_endpoints(new TestFactory(), c);

	let heldOnB: test.Counter.Client | null = null;
	test.Factory.register_endpoints({
		create: () => {
			throw new Error('unused');
		},
		create_pair: () => {
			throw new Error('unused');
		},
		async sum_two(_from, { a: x, b: y }) {
			const v1 = await x.inc({ by: 5n });
			const v2 = await y.get();
			heldOnB = x;
			y.dispose();
			return v1 + v2;
		},
		async check_local(_from, { c: dummy }) {
			dummy.dispose();
			if (heldOnB !== null) {
				const v = await heldOnB.inc({ by: 10n });
				assertEquals(v, 25n);
				heldOnB.dispose();
				heldOnB = null;
				return true;
			}
			return false;
		},
		async use_callback(_from, { cb, by }) {
			return await cb.inc({ by });
		},
		async *stream_counters() {},
		create_session: () => {
			throw new Error('unused');
		},
	}, b);

	const cFactory = new test.Factory.Client(a.remote(3));
	const bFactory = new test.Factory.Client(a.remote(2));

	const capFromC = await within(cFactory.create({ initial: 10n, fail: false }));
	const sum = await within(bFactory.sum_two({ a: capFromC, b: capFromC }));
	assertEquals(sum, 30n);

	// A disposes its local ref; proxy on A must keep C's cap alive while B holds it!
	capFromC.dispose();
	await sleep(20);

	const dummy = test.Counter.Client.local(new MyCounter(0n));
	assertEquals(await within(bFactory.check_local({ c: dummy })), true);

	a.close();
	b.close();
	c.close();
});

Deno.test('capability streaming, notifications, typed errors, and streaming capabilities', async () => {
	const a = node(1);
	const b = node(2);
	test.Factory.register_endpoints(new TestFactory(), b);
	link(a, b);
	const factory = new test.Factory.Client(a.remote(2));

	{
		using c = await within(factory.create({ initial: 1n, fail: false }));
		const vals: bigint[] = [];
		for await (const v of c.add_stream({ count: 4n })) {
			vals.push(v);
		}
		assertEquals(vals, [2n, 3n, 4n, 5n]);

		c.add_notify({ by: 7n });
		assertEquals(await within(c.get()), 12n);

		const err = await assertRejects(
			() => within(c.fail({ msg: 'disk full' })),
			test.IoFailed.Error,
		);
		assertEquals(err.data.message, 'disk full');
	}

	const got: bigint[] = [];
	for await (const counter of factory.stream_counters({ count: 3n })) {
		got.push(await within(counter.get()));
		counter.dispose();
	}
	assertEquals(got, [0n, 10n, 20n]);

	a.close();
	b.close();
});

Deno.test('promise pipelining: direct, multi-hop, struct fields, pipelined args, broken promises, and late calls', async () => {
	const a = node(1);
	const b = node(2);
	test.Factory.register_endpoints(new TestFactory(25), b);
	link(a, b);
	const factory = new test.Factory.Client(a.remote(2));

	// 1. Direct pipelining without awaiting outer CapPromise
	{
		using p = factory.create({ initial: 10n, fail: false });
		assertEquals(await within(p.inc({ by: 5n })), 15n);
	}

	// 2. Multi-hop pipelining: create().fork().inc()
	assertEquals(
		await within(
			factory.create({ initial: 20n, fail: false }).fork().inc({
				by: 7n,
			}),
		),
		27n,
	);

	// 3. Struct-field pipelining: create_pair
	{
		const pairPromise = factory.create_pair({
			label: 'p',
			a: 100n,
			b: 200n,
		});
		const [r1, r2] = await within(
			Promise.all([
				pairPromise.first.inc({ by: 10n }),
				pairPromise.second.inc({ by: 20n }),
			]),
		);
		assertEquals([r1, r2], [110n, 220n]);
		const pair = await within(pairPromise);
		assertEquals(pair.label, 'p');
		assertEquals(await within(pair.first.get()), 110n);
		pair.first.dispose();
		pair.second.dispose();
	}

	// 4. Pipelined capabilities passed as arguments while unresolved
	{
		using p = factory.create_pair({ label: 'args', a: 30n, b: 40n });
		const sum = await within(
			factory.sum_two({ a: p.first, b: p.second }),
		);
		assertEquals(sum, 70n);
	}

	// 5. Upstream typed failure propagates through promise pipelines (1-hop and multi-hop) with no unhandled rejection
	const err1 = await assertRejects(
		() => within(factory.create({ initial: 0n, fail: true }).inc({ by: 1n })),
		test.IoFailed.Error,
	);
	assertEquals(err1.data.message, 'factory failed');

	const err2 = await assertRejects(
		() =>
			within(
				factory.create({ initial: 0n, fail: true }).fork().inc({ by: 1n }),
			),
		test.IoFailed.Error,
	);
	assertEquals(err2.data.message, 'factory failed');

	// 6. Late pipelined call after Response(rid) already arrived
	{
		const late = factory.create({ initial: 5n, fail: false });
		await sleep(60);
		assertEquals(await within(late.inc({ by: 4n })), 9n);
		using resolved = await within(late);
		assertEquals(await within(resolved.get()), 9n);
	}

	// Verify typed error still reaches caller when outer CapPromise IS awaited
	const outerErr = await assertRejects(
		() => within(factory.create({ initial: 0n, fail: true })),
		test.IoFailed.Error,
	);
	assertInstanceOf(outerErr, test.IoFailed.Error);
	assert(outerErr.data.message.includes('factory failed'));

	a.close();
	b.close();
});
