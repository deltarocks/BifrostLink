import {
	assert,
	assertEquals,
	assertInstanceOf,
	assertRejects,
	assertStringIncludes,
} from '@std/assert';
import { RpcError } from './error.ts';
import { Channel } from './iterator.ts';
import { lengthPrefixed } from './ports.ts';
import { Resource } from './resource.ts';
import type { Rpc } from './rpc.ts';
import {
	link,
	node,
	pattern,
	Pinger,
	Piper,
	readAll,
	test,
	within,
	writeAll,
} from './testing/mod.ts';

const BINARY = new URL(
	'../../target/debug/examples/interop_peer',
	import.meta.url,
).pathname;

async function peer(me: number, rust: number) {
	try {
		await Deno.stat(BINARY);
	} catch {
		throw new Error(
			`${BINARY} is missing, run \`cargo build -p bifrostlink-ports --example interop_peer\``,
		);
	}
	const child = new Deno.Command(BINARY, {
		args: [String(rust), String(me)],
		stdin: 'piped',
		stdout: 'piped',
		stderr: 'inherit',
	}).spawn();
	const rpc = node(me);
	const pinger = new Pinger();
	test.Pinger.register_endpoints(pinger, rpc);
	test.Piper.register_endpoints(new Piper(rpc), rpc);
	rpc.addDirect(
		rust,
		lengthPrefixed({ readable: child.stdout, writable: child.stdin }),
	);
	return {
		rpc,
		pinger,
		async [Symbol.asyncDispose]() {
			rpc.close();
			child.kill();
			await child.status;
		},
	};
}

async function until(f: () => boolean) {
	await within((async () => {
		while (!f()) {
			await new Promise((resolve) => setTimeout(resolve, 5));
		}
	})());
}

function piper(rpc: Rpc<number>, to: number) {
	return new test.Piper.Client(rpc.remote(to));
}

async function roundTrip(
	stream: {
		readable: ReadableStream<Uint8Array>;
		writable: WritableStream<Uint8Array>;
	},
	payload: Uint8Array,
): Promise<Uint8Array> {
	const [, got] = await Promise.all([
		writeAll(stream.writable, payload),
		within(readAll(stream.readable), 30_000),
	]);
	return got;
}

Deno.test('requests and notifications cross the language boundary', async () => {
	await using js = await peer(1, 2);
	const client = new test.Pinger.Client(js.rpc.remote(2));
	assertEquals(await within(client.ping({ value: 41n })), 42n);
	assertEquals(await within(client.ping({ value: 1005n })), 1006n);
	client.seen({ value: 7n });
	await until(() => js.pinger.observed.includes(7n));
});

Deno.test('resources cross the language boundary', async () => {
	await using js = await peer(1, 2);
	let given = 0;
	new test.Giver.Client(js.rpc.remote(2)).give({
		res: new Resource(1n, () => given++),
	});
	await until(() => given === 1);
	const taker = new test.Taker.Client(js.rpc.remote(2));
	let taken = 0;
	assertEquals(
		await within(taker.take({ res: new Resource(41n, () => taken++) })),
		42n,
	);
	await until(() => taken === 1);
	const asked = await within(taker.ask());
	assertEquals(asked.value, 99n);
	asked.dispose();
	await until(() => js.pinger.observed.includes(9999n));
});

Deno.test('pipes cross the language boundary', async () => {
	await using js = await peer(1, 2);
	const [pipe, accept] = await js.rpc.remote(2).pipe('echo');
	assertEquals(await within(piper(js.rpc, 2).echo({ io: pipe })), 1n);
	const echoed = pattern(4 << 20);
	const got = await roundTrip(await within(accept.accept()), echoed);
	assertEquals(got.length, echoed.length);
	assert(got.every((v, i) => v === echoed[i]));

	const offered = await within(piper(js.rpc, 2).offer());
	const back = new TextEncoder().encode('back');
	assertEquals(await roundTrip(await within(offered.connect()), back), back);

	const [drained, drainAccept] = await js.rpc.remote(2).pipe('drain');
	const draining = piper(js.rpc, 2).drain({ io: drained });
	const drainStream = await within(drainAccept.accept());
	drainStream.readable.cancel().catch(() => {});
	await writeAll(drainStream.writable, pattern(192 << 10));
	assertEquals(await within(draining), BigInt(192 << 10));

	const [sent, sendAccept] = await js.rpc.remote(2).pipe('send');
	assertEquals(
		await within(piper(js.rpc, 2).send({ io: sent, len: BigInt(300 << 10) })),
		BigInt(300 << 10),
	);
	const sendStream = await within(sendAccept.accept());
	sendStream.writable.close().catch(() => {});
	assertEquals(await within(readAll(sendStream.readable)), pattern(300 << 10));
});

Deno.test('brokered pipes cross the language boundary', async () => {
	await using js = await peer(1, 2);
	for (const keepOfferer of [true, false]) {
		const [x, y] = js.rpc.pipePair('brokered');
		const [kept, given] = keepOfferer ? [x, y] : [y, x];
		const [echoing, stream] = await within(Promise.all([
			piper(js.rpc, 2).echo({ io: given }),
			kept.connect(),
		]));
		assertEquals(echoing, 1n);
		const echoed = pattern(1 << 20);
		const got = await roundTrip(stream, echoed);
		assertEquals(got.length, echoed.length);
		assert(got.every((v, i) => v === echoed[i]));
	}

	const [x, y] = js.rpc.pipePair('both');
	const len = BigInt(300 << 10);
	const [sent, drained] = await within(Promise.all([
		piper(js.rpc, 2).send({ io: x, len }),
		piper(js.rpc, 2).drain({ io: y }),
	]));
	assertEquals(sent, len);
	assertEquals(drained, len);

	const [dropped, waiting] = js.rpc.pipePair('dropped');
	assertEquals(await within(piper(js.rpc, 2).ignore({ io: dropped })), 0n);
	let failed = false;
	await within(waiting.connect()).catch(() => failed = true);
	assert(failed);
});

Deno.test('rust peer routes through a JS forwarder', async () => {
	await using js = await peer(1, 2);
	const far = node(3);
	const pinger = new Pinger();
	test.Pinger.register_endpoints(pinger, far);
	link(js.rpc, far);
	const client = new test.Pinger.Client(far.remote(2));
	assertEquals(await within(client.ping({ value: 1n })), 2n);
	assertEquals(await within(client.ping({ value: 1009n })), 1010n);
	client.seen({ value: 3n });
	await until(() => pinger.observed.includes(3n));
	far.close();
});

Deno.test('typed errors and unknown errors cross the language boundary', async () => {
	await using js = await peer(1, 2);
	const client = new test.Errors.Client(js.rpc.remote(2));

	assertEquals(await within(client.ok_or_service_err({ mode: 0 })), 42n);

	const denied = await assertRejects(
		() => within(client.ok_or_service_err({ mode: 1 })),
		test.Denied.Error,
	);
	assertEquals(denied.message, 'access denied');

	const io = await assertRejects(
		() => within(client.ok_or_service_err({ mode: 2 })),
		test.IoFailed.Error,
	);
	assertEquals(io.data.message, 'disk full');
	assertEquals(io.message, 'io failed: disk full');

	const panicErr = await assertRejects(
		() => within(client.ok_or_service_err({ mode: 9 })),
		RpcError,
	);
	assertEquals(panicErr.code, 'internal');

	const nf = await assertRejects(
		() => within(client.lookup({ key: 0n })),
		test.NotFound.Error,
	);
	assertEquals(nf.data.key, 0n);
	assertEquals(nf.message, 'not found: 0');
	assertEquals(await within(client.lookup({ key: 7n })), 70n);

	const unknown = await assertRejects(
		() =>
			within(
				js.rpc.remote(2).request(
					test.Errors.SERVICE_ID,
					test.Errors.method.unknown_err,
					() => {},
					() => 0n,
					test.ERROR_DECODERS,
				),
			),
		RpcError,
	);
	assertEquals(unknown.code, 'unknown_error');
	assertEquals(unknown.errorId, test.FutureError.ERROR_ID);
	assertEquals(unknown.errorName, test.FutureError.ERROR_NAME);
	assertStringIncludes(unknown.remoteMessage ?? '', 'from the future');
});

Deno.test('input, output, and bidirectional iterators cross the language boundary', async () => {
	await using js = await peer(1, 2);
	const client = new test.Streamer.Client(js.rpc.remote(2));

	// 1. Output stream from Rust -> TS (exceeding credit window of 4)
	const small = client.withStreamWindow(4);
	const got: bigint[] = [];
	for await (const v of small.range({ count: 60n, fail_at: null })) {
		got.push(v);
	}
	assertEquals(got.length, 60);
	assertEquals(got[0], 0n);
	assertEquals(got[59], 59n);

	// 2. Output stream mid-stream typed error from Rust -> TS
	const mid: bigint[] = [];
	let midErr: unknown = null;
	try {
		for await (const v of client.range({ count: 10n, fail_at: 3n })) {
			mid.push(v);
		}
	} catch (e) {
		midErr = e;
	}
	assertEquals(mid, [0n, 1n, 2n]);
	assertInstanceOf(midErr, test.NotFound.Error);
	assertEquals(midErr.data.key, 3n);

	// 3. Output stream early break cancellation
	let count = 0;
	for await (const _v of small.range({ count: 10_000n, fail_at: null })) {
		count++;
		if (count === 3) break;
	}
	assertEquals(count, 3);

	// 4. Input stream from TS -> Rust
	async function* nums() {
		for (let i = 1n; i <= 100n; i++) {
			yield i;
		}
	}
	assertEquals(await within(client.sum({ values: nums() })), 5050n);

	// 5. Input stream early server rejection (Rust drops pipe without connecting)
	const ch = new Channel<bigint>();
	const rej = await assertRejects(
		() => within(client.reject_early({ values: ch })),
		test.NotFound.Error,
	);
	assertEquals(rej.data.key, 404n);
	ch.close();

	// 6. Bidirectional streaming TS <-> Rust in lockstep
	const bidiIn = new Channel<bigint>();
	const bidiOut = client.echo_stream({ values: bidiIn });
	for (let i = 1n; i <= 10n; i++) {
		bidiIn.push(i);
		const step = await within(bidiOut.next());
		assertEquals(step.done, false);
		assertEquals(step.value, i * 2n);
	}
	bidiIn.close();
	assertEquals((await within(bidiOut.next())).done, true);

	// 7. Nested iterator in unary response from Rust -> TS
	const labeled = await within(
		client.labeled_stream({ label: 'from-rust', count: 6n }),
	);
	assertEquals(labeled.label, 'from-rust');
	const nestedVals: bigint[] = [];
	for await (const v of labeled.values) {
		nestedVals.push(v);
	}
	assertEquals(nestedVals, [0n, 1n, 2n, 3n, 4n, 5n]);

	// 8. Nested iterator inside streaming response items from Rust -> TS
	const groups: Array<[string, bigint[]]> = [];
	for await (
		const item of client.stream_of_streams({ groups: 2n, per_group: 4n })
	) {
		const vals: bigint[] = [];
		for await (const v of item.values) {
			vals.push(v);
		}
		groups.push([item.label, vals]);
	}
	assertEquals(groups, [
		['group-0', [0n, 1n, 2n, 3n]],
		['group-1', [4n, 5n, 6n, 7n]],
	]);
});

Deno.test('capabilities and promise pipelining cross the language boundary', async () => {
	await using js = await peer(1, 2);
	const factory = new test.Factory.Client(js.rpc.remote(2));

	// 1. Basic TS -> Rust cap creation, concurrent calls, ReceiverHosted downcast, and deterministic drop
	{
		using c = await within(factory.create({ initial: 10n, fail: false }));
		const [r1, r2] = await within(
			Promise.all([c.inc({ by: 5n }), c.inc({ by: 7n })]),
		);
		assertEquals(r1 + r2, 15n + 22n);
		assertEquals(await within(c.get()), 22n);
		assertEquals(await within(factory.check_local({ c })), true);
		assertEquals(await within(factory.sum_two({ a: c, b: c })), 44n);

		// Streaming, notification, and typed error on Rust-hosted capability
		const streamVals: bigint[] = [];
		for await (const v of c.add_stream({ count: 3n })) {
			streamVals.push(v);
		}
		assertEquals(streamVals, [23n, 24n, 25n]);

		c.add_notify({ by: 5n });
		assertEquals(await within(c.get()), 30n);

		const ioErr = await assertRejects(
			() => within(c.fail({ msg: 'rust cap err' })),
			test.IoFailed.Error,
		);
		assertEquals(ioErr.data.message, 'rust cap err');
	}
	await until(() => js.pinger.observed.includes(8001n));

	// 2. Direct promise pipelining TS -> Rust + deterministic drop via `using`
	{
		using p = factory.create({ initial: 100n, fail: false });
		assertEquals(await within(p.inc({ by: 25n })), 125n);
	}
	await until(() => js.pinger.observed.includes(8002n));

	// 3. Multi-hop promise pipelining TS -> Rust: create().fork().inc()
	assertEquals(
		await within(
			factory.create({ initial: 50n, fail: false }).fork().inc({ by: 9n }),
		),
		59n,
	);

	// 4. Struct-field pipelining & pipelined arguments TS -> Rust
	{
		using pair = factory.create_pair({ label: 'interop', a: 30n, b: 40n });
		const [r1, r2, sum] = await within(Promise.all([
			pair.first.inc({ by: 1n }),
			pair.second.inc({ by: 2n }),
			factory.sum_two({ a: pair.first, b: pair.second }),
		]));
		assertEquals([r1, r2], [31n, 42n]);
		assertEquals(sum, 73n);
	}

	// 5. Upstream failure -> BrokenPromise (1-hop and multi-hop)
	const broken1 = await assertRejects(
		() => within(factory.create({ initial: 0n, fail: true }).inc({ by: 1n })),
		RpcError,
	);
	assertEquals(broken1.code, 'broken_promise');
	const broken2 = await assertRejects(
		() =>
			within(
				factory.create({ initial: 0n, fail: true }).fork().inc({ by: 1n }),
			),
		RpcError,
	);
	assertEquals(broken2.code, 'broken_promise');

	// 6. Streaming capabilities Rust -> TS
	const streamed: bigint[] = [];
	for await (const c of factory.stream_counters({ count: 3n })) {
		streamed.push(await within(c.get()));
		c.dispose();
	}
	assertEquals(streamed, [0n, 10n, 20n]);

	// 7. Client callback capability: Rust calls back into TS Counter AND pipelines Rust -> TS!
	class TsCounter implements test.Counter.Server {
		value: bigint;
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
			return test.Counter.Client.local(new TsCounter(this.value));
		}
		async *add_stream({ count }: { count: bigint }): AsyncIterable<bigint> {
			for (let i = 0n; i < count; i++) {
				this.value += 1n;
				yield this.value;
			}
		}
		add_notify({ by }: { by: bigint }): void {
			this.value += by;
		}
		fail({ msg }: { msg: string }): Promise<bigint> {
			return Promise.reject(new test.IoFailed.Error({ message: msg }));
		}
	}
	const tsRaw = new TsCounter(200n);
	const tsCap = test.Counter.Client.local(tsRaw);
	assertEquals(await within(factory.check_local({ c: tsCap })), false);
	// Direct Rust -> TS call
	assertEquals(
		await within(factory.use_callback({ cb: tsCap, by: 15n })),
		215n,
	);
	assertEquals(tsRaw.value, 215n);
	// Rust -> TS promise pipelining (`by >= 1000` triggers `cb.fork().inc(by - 1000).await`)
	assertEquals(
		await within(factory.use_callback({ cb: tsCap, by: 1007n })),
		222n,
	);
	// Original TS counter was forked, so its value stays 215n!
	assertEquals(tsRaw.value, 215n);
});
