import {
	assert,
	assertEquals,
	assertInstanceOf,
	assertRejects,
	assertStringIncludes,
} from '@std/assert';
import { RpcError } from './error.ts';
import { Stream } from './stream_cap.ts';
import { lengthPrefixed } from './ports.ts';
import { Resource } from './resource.ts';
import type { Rpc } from './rpc.ts';
import { connect, TRUSTED } from './hello.ts';
import {
	codec,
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
	'../../target/debug/interop_peer',
	import.meta.url,
).pathname;

async function peer(me: number, rust: number) {
	try {
		await Deno.stat(BINARY);
	} catch {
		throw new Error(
			`${BINARY} is missing, run \`cargo build -p bifrostlink-interop\``,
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
	rpc.addLink(
		await connect(
			lengthPrefixed({ readable: child.stdout, writable: child.stdin }),
			{ codec, methods: [TRUSTED], me },
		),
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
	assertEquals(
		await within(client.sum({ values: Stream.from(nums()) })),
		5050n,
	);

	// 5. Input stream early server rejection (Rust drops stream cap without pulling)
	const [ch, chSink] = Stream.channel<bigint>();
	const rej = await assertRejects(
		() => within(client.reject_early({ values: ch })),
		test.NotFound.Error,
	);
	assertEquals(rej.data.key, 404n);
	chSink.end();

	// 6. Bidirectional streaming TS <-> Rust in lockstep
	const [bidiIn, bidiSink] = Stream.channel<bigint>();
	const bidiOut = client.echo_stream({ values: bidiIn });
	for (let i = 1n; i <= 10n; i++) {
		await bidiSink.send(i);
		const step = await within(bidiOut.next());
		assertEquals(step.done, false);
		assertEquals(step.value, i * 2n);
	}
	bidiSink.end();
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

	// 5. Upstream typed failure propagates through promise pipelines (1-hop and multi-hop)
	const broken1 = await assertRejects(
		() => within(factory.create({ initial: 0n, fail: true }).inc({ by: 1n })),
		test.IoFailed.Error,
	);
	assertEquals(broken1.data.message, 'rust factory failed');
	const broken2 = await assertRejects(
		() =>
			within(
				factory.create({ initial: 0n, fail: true }).fork().inc({ by: 1n }),
			),
		test.IoFailed.Error,
	);
	assertEquals(broken2.data.message, 'rust factory failed');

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

Deno.test('resumable capabilities, watch, collection, checkpoints, scoped pipes, and typed revoke cross the language boundary', async () => {
	await using js = await peer(1, 2);
	const factory = new test.Factory.Client(js.rpc.remote(2));

	// 1. Resumable Session created on Rust, exercised from TS
	const sess = await within(factory.create_session({ name: 'alpha' }));
	assertEquals(new TextDecoder().decode(sess.resumeId()), 'sess:alpha');
	assertEquals(await within(sess.ping({ n: 5n })), 105n);

	// 2. WatchStream across Rust -> TS
	const watch = sess.config();
	assertEquals(await within(watch.ready()), 'alpha:v1');
	assertEquals(watch.current, 'alpha:v1');
	assertEquals(await within(watch.changed()), 'alpha:v2');
	watch.cancel();

	// 3. CollectionStream across Rust -> TS
	const coll = sess.items();
	const itemsMap = new Map<string, bigint>();
	await within(coll.drive({
		reset(entries) {
			itemsMap.clear();
			for (const [k, v] of entries) itemsMap.set(k, v);
		},
		patch(ops) {
			for (const op of ops) {
				if (op.kind === 'upsert') itemsMap.set(op.key, op.value);
				else itemsMap.delete(op.key);
			}
		},
	}));
	assertEquals(itemsMap.has('a'), false);
	assertEquals(itemsMap.get('b'), 20n);
	assertEquals(itemsMap.get('c'), 30n);

	// 4. ResumableStream with ready() checkpoint, exclusive-after cursor, and Expired
	const events = sess.events({ after: 2n });
	await within(events.ready());
	const evGot: string[] = [];
	for await (const e of events) evGot.push(e);
	assertEquals(evGot, ['alpha:ev3', 'alpha:ev4', 'alpha:ev5']);
	assertEquals(events.lastCursor, 5n);

	const expiredEvents = sess.events({ after: 100n });
	const expErr = await assertRejects(
		() => within(expiredEvents[Symbol.asyncIterator]().next()),
		RpcError,
	);
	assertEquals(expErr.code, 'expired');

	// 5. Block + resume log & coalesce + resume byte output
	const log = sess.log({ after: 5n });
	const logGot: string[] = [];
	for await (const l of log) logGot.push(l);
	assertEquals(logGot, ['line-6', 'line-7']);

	const out = sess.output({ after: 6n });
	const outChunks: string[] = [];
	for await (const chunk of out) {
		outChunks.push(new TextDecoder().decode(chunk));
	}
	assertEquals(outChunks.join(''), 'world!');

	// 6. Scoped pipe closes on Session dispose, detached pipe survives!
	const scopedPipe = await within(sess.attach_pipe({ detached: false }));
	const scopedIo = await within(scopedPipe.connect());
	const sW = scopedIo.writable.getWriter();
	const sR = scopedIo.readable.getReader();
	await sW.write(new TextEncoder().encode('ping'));
	assertEquals(
		new TextDecoder().decode((await within(sR.read())).value),
		'ping',
	);

	const detachedPipe = await within(sess.attach_pipe({ detached: true }));
	const detachedIo = await within(detachedPipe.connect());
	const dW = detachedIo.writable.getWriter();
	const dR = detachedIo.readable.getReader();
	await dW.write(new TextEncoder().encode('keep'));
	assertEquals(
		new TextDecoder().decode((await within(dR.read())).value),
		'keep',
	);

	sess.dispose();
	let scopedClosed = false;
	try {
		const step = await within(sR.read());
		if (step.done) scopedClosed = true;
	} catch {
		scopedClosed = true;
	}
	assert(scopedClosed, 'expected Rust scoped pipe to close on TS cap dispose');
	sW.releaseLock();
	sR.releaseLock();

	await dW.write(new TextEncoder().encode('live'));
	assertEquals(
		new TextDecoder().decode((await within(dR.read())).value),
		'live',
	);
	dW.close().catch(() => {});
	dR.cancel().catch(() => {});

	// 7. Typed NoGrant revocation from Rust -> TS (slow_op(999) revokes Session)
	const revSess = await within(factory.create_session({ name: 'beta' }));
	const revErr = await assertRejects(
		() => within(revSess.slow_op({ id: 999n })),
		test.NoGrant.Error,
	);
	assertEquals(revErr.data.grant, 'session');
	const futureErr = await assertRejects(
		() => within(revSess.ping({ n: 1n })),
		test.NoGrant.Error,
	);
	assertEquals(futureErr.data.grant, 'session');

	// 8. Explicit Session.resume -> Rust Tier 2 Session::register_resume (alive, Expired, NoGrant)
	const resumed = await within(
		test.Session.Client.resume(
			js.rpc.remote(2),
			new TextEncoder().encode('sess:restored'),
		),
	);
	assertEquals(await within(resumed.ping({ n: 7n })), 107n);
	resumed.dispose();

	const resExp = await assertRejects(
		() =>
			within(
				test.Session.Client.resume(
					js.rpc.remote(2),
					new TextEncoder().encode('sess:expired'),
				),
			),
		RpcError,
	);
	assertEquals(resExp.code, 'expired');

	const resNoGrant = await assertRejects(
		() =>
			within(
				test.Session.Client.resume(
					js.rpc.remote(2),
					new TextEncoder().encode('sess:nogrant'),
				),
			),
		test.NoGrant.Error,
	);
	assertEquals(resNoGrant.data.grant, 'resume');
});
