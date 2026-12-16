import {
	assert,
	assertEquals,
	assertInstanceOf,
	assertRejects,
	assertStringIncludes,
} from '@std/assert';
import { RpcError } from './error.ts';
import { Channel } from './iterator.ts';
import { link, node, sleep, test, unlink, within } from './testing/mod.ts';

function closeAll(...rpcs: { close(): void }[]) {
	for (const r of rpcs) {
		r.close();
	}
}

Deno.test('typed errors across protocol, service, method, and unknown errors', async () => {
	const a = node(1);
	const b = node(2);
	test.Errors.register_endpoints({
		ok_or_service_err: (_from, { mode }) => {
			if (mode === 0) return 42n;
			if (mode === 1) throw new test.Denied.Error();
			if (mode === 2) throw new test.IoFailed.Error({ message: 'disk full' });
			throw new Error('unexpected crash');
		},
		lookup: (_from, { key }) => {
			if (key === 0n) throw new test.NotFound.Error({ key });
			if (key === 1n) throw new test.Denied.Error();
			return key * 10n;
		},
		unknown_err: () => {
			throw new test.FutureError.Error({ detail: 'from v2' });
		},
	}, b);
	link(a, b);

	const client = new test.Errors.Client(a.remote(2));
	assertEquals(await within(client.ok_or_service_err({ mode: 0 })), 42n);

	const denied = await assertRejects(
		() => within(client.ok_or_service_err({ mode: 1 })),
		test.Denied.Error,
	);
	assertEquals(denied.message, 'access denied');
	assert(test.isError(denied));
	assert(test.Errors.isError(denied));

	const io = await assertRejects(
		() => within(client.ok_or_service_err({ mode: 2 })),
		test.IoFailed.Error,
	);
	assertEquals(io.data.message, 'disk full');
	assertEquals(io.message, 'io failed: disk full');
	assert(test.Errors.isError(io));

	const crash = await assertRejects(
		() => within(client.ok_or_service_err({ mode: 9 })),
		RpcError,
	);
	assertEquals(crash.code, 'internal');
	assertStringIncludes(crash.message, 'unexpected crash');

	const notFound = await assertRejects(
		() => within(client.lookup({ key: 0n })),
		test.NotFound.Error,
	);
	assertEquals(notFound.data.key, 0n);
	assertEquals(notFound.message, 'not found: 0');
	assert(test.Errors.lookup.isError(notFound));

	assertEquals(await within(client.lookup({ key: 5n })), 50n);

	// UnknownError when caller uses protocol decoders that don't include FutureError
	const unknown = await assertRejects(
		() =>
			within(
				a.remote(2).request(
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
	assertStringIncludes(unknown.remoteMessage ?? '', 'from v2');
	assert((unknown.body?.length ?? 0) > 0);

	// UnknownMethod on known service
	const um = await assertRejects(
		() =>
			within(
				a.remote(2).request(
					test.Errors.SERVICE_ID,
					999,
					() => {},
					() => 0n,
				),
			),
		RpcError,
	);
	assertEquals(um.code, 'unknown_method');

	// NotStreaming on unary endpoint
	const badStream = a.remote(2).requestStream(
		test.Errors.SERVICE_ID,
		test.Errors.method.lookup,
		() => {},
		() => 0n,
	);
	const ns = await assertRejects(() => within(badStream.next()), RpcError);
	assertEquals(ns.code, 'not_streaming');

	closeAll(a, b);
});

Deno.test('output streams, credit backpressure, mid-stream errors, and cancellation', async () => {
	const a = node(1);
	const b = node(2);
	let produced = 0;
	let aborted = false;
	test.Streamer.register_endpoints({
		async *range(_from, { count, fail_at }, signal) {
			signal.addEventListener('abort', () => {
				aborted = true;
			});
			for (let i = 0n; i < count; i++) {
				if (fail_at !== null && fail_at === i) {
					throw new test.NotFound.Error({ key: i });
				}
				produced++;
				yield i;
			}
		},
		async sum(_from, { values }) {
			let total = 0n;
			try {
				for await (const v of values) {
					total += v;
				}
			} catch (e) {
				throw new test.IoFailed.Error({
					message: e instanceof Error ? e.message : String(e),
				});
			}
			return total;
		},
		async *echo_stream(_from, { values }) {
			for await (const v of values) {
				yield v * 2n;
			}
		},
		reject_early() {
			throw new test.NotFound.Error({ key: 404n });
		},
		labeled_stream(_from, { label, count }) {
			return {
				label,
				values: (async function* () {
					for (let i = 0n; i < count; i++) yield i;
				})(),
			};
		},
		async *stream_of_streams(_from, { groups, per_group }) {
			for (let g = 0n; g < groups; g++) {
				const start = g * per_group;
				yield {
					label: `group-${g}`,
					values: (async function* () {
						for (let i = 0n; i < per_group; i++) yield start + i;
					})(),
				};
			}
		},
	}, b);
	link(a, b);

	const client = new test.Streamer.Client(a.remote(2));

	// 1. Multi-item stream exceeding default window (32)
	const got: bigint[] = [];
	for await (const v of client.range({ count: 100n, fail_at: null })) {
		got.push(v);
	}
	assertEquals(got.length, 100);
	assertEquals(got[0], 0n);
	assertEquals(got[99], 99n);

	// 2. Small window (4) pauses producer under backpressure
	produced = 0;
	const small = client.withStreamWindow(4);
	const stream = small.range({ count: 20n, fail_at: null });
	await sleep(50);
	// Generator yields item 5 and blocks awaiting credit before sending item 5 -> produced <= 5
	assert(
		produced <= 5,
		`expected backpressure pause, got produced=${produced}`,
	);
	const gotSmall: bigint[] = [];
	for await (const v of stream) {
		gotSmall.push(v);
	}
	assertEquals(gotSmall.length, 20);

	// 3. Mid-stream typed error
	const mid: bigint[] = [];
	const midStream = client.range({ count: 10n, fail_at: 3n });
	let caught: unknown = null;
	try {
		for await (const v of midStream) {
			mid.push(v);
		}
	} catch (e) {
		caught = e;
	}
	assertEquals(mid, [0n, 1n, 2n]);
	assertInstanceOf(caught, test.NotFound.Error);
	assertEquals(caught.data.key, 3n);

	// 4. Breaking out of for-await cancels server stream
	aborted = false;
	for await (const v of small.range({ count: 10_000n, fail_at: null })) {
		if (v === 2n) break;
	}
	await within((async () => {
		while (!aborted) await sleep(5);
	})());

	// 5. Disconnect mid-stream rejects with RpcError('disconnected')
	const discStream = small.range({ count: 10_000n, fail_at: null });
	const first = await within(discStream.next());
	assertEquals(first.value, 0n);
	unlink(a, b);
	let sawDisc = false;
	try {
		for await (const _v of discStream) {
			// drain buffered items
		}
	} catch (e) {
		assertInstanceOf(e, RpcError);
		assertEquals(e.code, 'disconnected');
		sawDisc = true;
	}
	assert(sawDisc);

	closeAll(a, b);
});

Deno.test('input streams and bidirectional streaming in TypeScript', async () => {
	const a = node(1);
	const b = node(2);
	test.Streamer.register_endpoints({
		async *range() {},
		async sum(_from, { values }) {
			let total = 0n;
			try {
				for await (const v of values) {
					total += v;
				}
			} catch (e) {
				throw new test.IoFailed.Error({
					message: e instanceof Error ? e.message : String(e),
				});
			}
			return total;
		},
		async *echo_stream(_from, { values }) {
			for await (const v of values) {
				yield v * 2n;
			}
		},
		reject_early() {
			throw new test.NotFound.Error({ key: 404n });
		},
		labeled_stream(_from, { label, count }) {
			return {
				label,
				values: (async function* () {
					for (let i = 0n; i < count; i++) yield i;
				})(),
			};
		},
		async *stream_of_streams(_from, { groups, per_group }) {
			for (let g = 0n; g < groups; g++) {
				const start = g * per_group;
				yield {
					label: `group-${g}`,
					values: (async function* () {
						for (let i = 0n; i < per_group; i++) yield start + i;
					})(),
				};
			}
		},
	}, b);
	link(a, b);

	const client = new test.Streamer.Client(a.remote(2));

	// 1. Async generator input stream
	async function* nums(n: bigint) {
		for (let i = 1n; i <= n; i++) {
			yield i;
		}
	}
	assertEquals(await within(client.sum({ values: nums(50n) })), 1275n);

	// 2. Interactive Channel with abort
	const ch = new Channel<bigint>();
	const sumPromise = client.sum({ values: ch });
	ch.push(10n);
	ch.push(20n);
	ch.abort('user aborted');
	const abortedErr = await assertRejects(
		() => within(sumPromise),
		test.IoFailed.Error,
	);
	assertStringIncludes(abortedErr.data.message, 'user aborted');

	// 3. Bidirectional streaming in lockstep
	const bidiIn = new Channel<bigint>();
	const bidiOut = client.echo_stream({ values: bidiIn });
	for (let i = 1n; i <= 10n; i++) {
		bidiIn.push(i);
		const step = await within(bidiOut.next());
		assertEquals(step.done, false);
		assertEquals(step.value, i * 2n);
	}
	bidiIn.close();
	const end = await within(bidiOut.next());
	assertEquals(end.done, true);

	// 4. Nested iterator inside unary response struct
	const labeled = await within(
		client.labeled_stream({ label: 'ts-nested', count: 8n }),
	);
	assertEquals(labeled.label, 'ts-nested');
	const nestedVals: bigint[] = [];
	for await (const v of labeled.values) {
		nestedVals.push(v);
	}
	assertEquals(nestedVals, [0n, 1n, 2n, 3n, 4n, 5n, 6n, 7n]);

	// 5. Nested iterator inside items of a top-level streaming response
	const outerGroups: Array<[string, bigint[]]> = [];
	for await (
		const item of client.stream_of_streams({ groups: 3n, per_group: 3n })
	) {
		const vals: bigint[] = [];
		for await (const v of item.values) {
			vals.push(v);
		}
		outerGroups.push([item.label, vals]);
	}
	assertEquals(outerGroups, [
		['group-0', [0n, 1n, 2n]],
		['group-1', [3n, 4n, 5n]],
		['group-2', [6n, 7n, 8n]],
	]);

	closeAll(a, b);
});
