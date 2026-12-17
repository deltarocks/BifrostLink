import { assert, assertEquals, assertRejects } from '@std/assert';
import type { CapControl } from './cap.ts';
import { CollectionSink, CollectionStream, mapBackend } from './collection.ts';
import { RpcError } from './error.ts';
import type { Pipe } from './pipe/mod.ts';
import type { Rpc } from './rpc.ts';
import { type KeyedStreamSink, Stream, type StreamSink } from './stream_cap.ts';
import { link, node, sleep, test, unlink, within } from './testing/mod.ts';

class SessionHost implements test.Session.Server {
	ctrl: CapControl<test.Session.Error> | null = null;
	released = 0;
	slowAborted = 0;
	configValue = 'v1';
	configSink: StreamSink<string> | null = null;
	itemsState = new Map<string, bigint>([['a', 1n], ['b', 2n]]);
	itemsSink: CollectionSink<string, bigint> | null = null;
	eventsLog: Array<readonly [bigint, string]> = [[1n, 'e1'], [2n, 'e2']];
	eventsSink: StreamSink<readonly [bigint, string]> | null = null;
	outputChunks: Array<readonly [bigint, Uint8Array]> = [
		[5n, new TextEncoder().encode('hello')],
	];
	outputSink: StreamSink<readonly [bigint, Uint8Array]> | null = null;
	logLines: Array<readonly [bigint, string]> = [[1n, 'l1'], [2n, 'l2']];
	logSink: StreamSink<readonly [bigint, string]> | null = null;
	compactedSink: KeyedStreamSink<string, string> | null = null;
	failNextEventsWithNoGrant = false;
	#slowStartedResolve: (() => void) | null = null;
	slowStarted: Promise<void>;

	constructor(
		readonly name: string,
		readonly rpc: Rpc<number>,
		readonly peer: number,
	) {
		this.slowStarted = new Promise<void>((r) => {
			this.#slowStartedResolve = r;
		});
	}

	resumeId(): Uint8Array {
		return new TextEncoder().encode(`sess:${this.name}`);
	}

	onRelease(): void {
		this.released++;
	}

	ping({ n }: { n: bigint }): bigint {
		return n + 1n;
	}

	config(): Stream<string> {
		const [stream, sink] = Stream.channel<string>({
			overflow: { kind: 'conflate' },
		});
		sink.push(this.configValue);
		this.configSink = sink;
		return stream;
	}

	items(): Stream<
		import('./collection.ts').CollectionFrame<string, bigint>
	> {
		const [stream, sink] = CollectionSink.channel<string, bigint>();
		this.itemsSink = sink;
		void sink.sendSnapshot([...this.itemsState.entries()]);
		return stream;
	}

	events(
		_req: Record<string, never>,
		from: bigint | undefined,
	): Stream<readonly [bigint, string]> {
		if (this.failNextEventsWithNoGrant) {
			this.failNextEventsWithNoGrant = false;
			throw new test.NoGrant.Error({ grant: 'events' });
		}
		if (from === 9999n) {
			throw new RpcError('expired', 'cursor expired');
		}
		const [stream, sink] = Stream.channel<readonly [bigint, string]>({
			overflow: { kind: 'lag', max: 4 },
		});
		sink.ready();
		for (const item of this.eventsLog) {
			if (from === undefined || item[0] > from) {
				sink.push(item);
			}
		}
		this.eventsSink = sink;
		return stream;
	}

	output(
		_req: Record<string, never>,
		from: bigint | undefined,
	): Stream<readonly [bigint, Uint8Array]> {
		const [stream, sink] = Stream.channel<readonly [bigint, Uint8Array]>({
			overflow: { kind: 'coalesce', maxBytes: 16 },
		});
		this.outputSink = sink;
		const backlog = this.outputChunks.filter((c) =>
			from === undefined || c[0] > from
		);
		void (async () => {
			for (const chunk of backlog) {
				try {
					await sink.send(chunk);
				} catch {
					return;
				}
			}
		})();
		return stream;
	}

	log(
		_req: Record<string, never>,
		from: bigint | undefined,
	): Stream<readonly [bigint, string]> {
		const [stream, sink] = Stream.channel<readonly [bigint, string]>({
			overflow: { kind: 'block' },
		});
		sink.ready();
		this.logSink = sink;
		const backlog = this.logLines.filter((l) =>
			from === undefined || l[0] > from
		);
		void (async () => {
			for (const line of backlog) {
				try {
					await sink.send(line);
				} catch {
					return;
				}
			}
		})();
		return stream;
	}

	async attach_pipe({ detached }: { detached: boolean }): Promise<Pipe> {
		const [pipe, accept] = await this.rpc.remote(this.peer).pipe(
			'session-pipe',
		);
		if (detached) {
			pipe.detach();
		}
		void (async () => {
			try {
				const stream = await accept.accept();
				const reader = stream.readable.getReader();
				const writer = stream.writable.getWriter();
				try {
					while (true) {
						const { value, done } = await reader.read();
						if (done) break;
						await writer.write(value);
					}
				} finally {
					reader.releaseLock();
					writer.close().catch(() => {});
				}
			} catch {
				// closed/reset
			}
		})();
		return pipe;
	}

	slow_op({ id }: { id: bigint }, signal: AbortSignal): Promise<bigint> {
		this.#slowStartedResolve?.();
		return new Promise<bigint>((resolve, reject) => {
			const onAbort = () => {
				this.slowAborted++;
				reject(new RpcError('cancelled', 'slow_op aborted'));
			};
			if (signal.aborted) {
				onAbort();
				return;
			}
			signal.addEventListener('abort', onAbort, { once: true });
			void resolve;
			void id;
		});
	}

	compacted(): Stream<string> {
		const [stream, sink] = Stream.keyedChannel<string, string>({ maxKeys: 4 });
		this.compactedSink = sink;
		return stream;
	}

	setConfig(v: string): void {
		this.configValue = v;
		this.configSink?.push(v);
	}

	upsertItem(k: string, v: bigint): void {
		this.itemsState.set(k, v);
		this.itemsSink?.upsert(k, v);
	}

	pushEvent(seq: bigint, msg: string): void {
		this.eventsLog.push([seq, msg]);
		this.eventsSink?.push([seq, msg]);
	}

	pushLog(seq: bigint, line: string): void {
		this.logLines.push([seq, line]);
		void this.logSink?.send([seq, line]).catch(() => {});
	}

	pushOutput(offset: bigint, text: string): void {
		const bytes = new TextEncoder().encode(text);
		this.outputChunks.push([offset, bytes]);
		this.outputSink?.push([offset, bytes]);
	}
}

function makeFactory(
	rpc: Rpc<number>,
	sessions: Map<string, SessionHost>,
): test.Factory.Server<number> {
	return {
		create: () => {
			throw new Error('unused');
		},
		create_pair: () => {
			throw new Error('unused');
		},
		sum_two: () => 0n,
		check_local: () => false,
		use_callback: () => 0n,
		async *stream_counters() {},
		create_session(from, { name }) {
			const host = new SessionHost(name, rpc, from);
			const [client, ctrl] = test.Session.Client.controlled(host);
			host.ctrl = ctrl;
			sessions.set(name, host);
			return client;
		},
	};
}

Deno.test('Phase 3: overflow policies (lag, conflate, compact, coalesce), checkpoints, toReadableByteStream, and chunked CollectionStream', async () => {
	// 1. lag(4) overflows on 5th item -> RpcError('lagged')
	{
		const [stream, sink] = Stream.channel<number>({
			overflow: { kind: 'lag', max: 4 },
		});
		assertEquals(sink.push(1), 'ok');
		assertEquals(sink.push(2), 'ok');
		assertEquals(sink.push(3), 'ok');
		assertEquals(sink.push(4), 'ok');
		assertEquals(sink.push(5), 'lagged');
		const err = await assertRejects(() => stream.next(), RpcError);
		assertEquals(err.code, 'lagged');
	}

	// 2. conflate: latest wins, zero stale values
	{
		const [stream, sink] = Stream.channel<number>({
			overflow: { kind: 'conflate' },
		});
		assertEquals(sink.push(10), 'ok');
		assertEquals(sink.push(20), 'ok');
		assertEquals(sink.push(30), 'ok');
		sink.end();
		assertEquals((await stream.next()).value, 30);
		assertEquals((await stream.next()).done, true);
	}

	// 3. compact(3): in-place updates never lag; >3 distinct keys lags
	{
		const [stream, sink] = Stream.keyedChannel<string, string>({ maxKeys: 3 });
		assertEquals(sink.push('k1', 'a1'), 'ok');
		assertEquals(sink.push('k2', 'b1'), 'ok');
		assertEquals(sink.push('k1', 'a2'), 'ok');
		assertEquals(sink.push('k3', 'c1'), 'ok');
		assertEquals(sink.push('k2', 'b2'), 'ok');
		sink.end();
		const got: string[] = [];
		for await (const v of stream) got.push(v);
		assertEquals(got, ['a2', 'b2', 'c1']);

		const [s2, sink2] = Stream.keyedChannel<string, string>({ maxKeys: 2 });
		assertEquals(sink2.push('k1', '1'), 'ok');
		assertEquals(sink2.push('k2', '2'), 'ok');
		assertEquals(sink2.push('k3', '3'), 'lagged');
		const err = await assertRejects(() => s2.next(), RpcError);
		assertEquals(err.code, 'lagged');
	}

	// 4. coalesce(10): merges byte chunks preserving latest cursor; >10 bytes lags
	{
		const [stream, sink] = Stream.channel<readonly [bigint, Uint8Array]>({
			overflow: { kind: 'coalesce', maxBytes: 10 },
		});
		assertEquals(sink.push([3n, new TextEncoder().encode('abc')]), 'ok');
		assertEquals(sink.push([7n, new TextEncoder().encode('defg')]), 'ok');
		const first = await stream.next();
		assertEquals(first.done, false);
		assertEquals(first.value![0], 7n);
		assertEquals(new TextDecoder().decode(first.value![1]), 'abcdefg');

		assertEquals(sink.push([15n, new Uint8Array(8)]), 'ok');
		assertEquals(sink.push([20n, new Uint8Array(5)]), 'lagged');
		const err = await assertRejects(() => stream.next(), RpcError);
		assertEquals(err.code, 'lagged');
	}

	// 5. ready() checkpoint resolves on empty stream without yielding a fake item
	{
		const [stream, sink] = Stream.channel<string>();
		sink.ready();
		await within(stream.ready());
		sink.end();
		assertEquals((await stream.next()).done, true);
	}

	// 6. Stream<Uint8Array>.toReadableByteStream()
	{
		const [stream, sink] = Stream.channel<Uint8Array>({
			overflow: { kind: 'lag', max: 4 },
		});
		sink.push(new TextEncoder().encode('hi '));
		sink.push(new TextEncoder().encode('there'));
		sink.end();
		const reader = stream.toReadableByteStream().getReader();
		const parts: string[] = [];
		while (true) {
			const { value, done } = await reader.read();
			if (done) break;
			parts.push(new TextDecoder().decode(value));
		}
		assertEquals(parts.join(''), 'hi there');
	}

	// 7. Chunked CollectionStream (>256 items) driven into mapBackend
	{
		const [raw, sink] = CollectionSink.channel<string, bigint>();
		const entries: Array<[string, bigint]> = [];
		for (let i = 0; i < 300; i++) {
			entries.push([`k${String(i).padStart(3, '0')}`, BigInt(i)]);
		}
		void (async () => {
			await sink.sendSnapshot(entries);
			sink.upsert('k000', 999n);
			sink.remove('k001');
			sink.upsert('k999', 42n);
			sink.end();
		})();
		const coll = CollectionStream.__fromStream(raw);
		const map = new Map<string, bigint>();
		await within(coll.drive(mapBackend(map)));
		assertEquals(map.size, 300);
		assertEquals(map.get('k000'), 999n);
		assertEquals(map.has('k001'), false);
		assertEquals(map.get('k299'), 299n);
		assertEquals(map.get('k999'), 42n);
	}
});

Deno.test('Phase 2: capability-scoped teardown (requests, child streams, scoped vs detached pipes) and typed revoke + proxy forwarding', async () => {
	const a = node(1);
	const b = node(2);
	const c = node(3);
	link(a, b);
	link(b, c);

	const sessions = new Map<string, SessionHost>();
	test.Factory.register_endpoints(makeFactory(c, sessions), c);
	const cFac = new test.Factory.Client(b.remote(3));
	test.Factory.register_endpoints({
		create: () => {
			throw new Error('unused');
		},
		create_pair: () => {
			throw new Error('unused');
		},
		sum_two: () => 0n,
		check_local: () => false,
		use_callback: () => 0n,
		async *stream_counters() {},
		create_session: (_from, req) => cFac.create_session(req),
	}, b);

	const directFac = new test.Factory.Client(a.remote(3));
	const proxyFac = new test.Factory.Client(a.remote(2));

	// --- Part A: Cap release tears down slow_op, non-resumable child stream, and scoped pipe, but NOT detached pipe ---
	{
		const sess = await within(directFac.create_session({ name: 'release' }));
		const host = sessions.get('release')!;

		const compacted = sess.compacted();
		const compactedNext = compacted.next().catch(() => {});
		await within((async () => {
			while (host.compactedSink === null) await sleep(2);
		})());

		const scopedPipe = await within(sess.attach_pipe({ detached: false }));
		const scopedIo = await within(scopedPipe.connect());
		const sWriter = scopedIo.writable.getWriter();
		const sReader = scopedIo.readable.getReader();
		await sWriter.write(new TextEncoder().encode('ping'));
		const sGot = await within(sReader.read());
		assertEquals(new TextDecoder().decode(sGot.value), 'ping');

		const detachedPipe = await within(sess.attach_pipe({ detached: true }));
		const detachedIo = await within(detachedPipe.connect());
		const dWriter = detachedIo.writable.getWriter();
		const dReader = detachedIo.readable.getReader();
		await dWriter.write(new TextEncoder().encode('keep'));
		const dGot = await within(dReader.read());
		assertEquals(new TextDecoder().decode(dGot.value), 'keep');

		const slowP = sess.slow_op({ id: 7n }).catch(() => {});
		await within(host.slowStarted);

		// Explicit dispose releases the cap immediately!
		sess.dispose();

		await within((async () => {
			while (
				host.released < 1 || host.slowAborted < 1 ||
				!host.compactedSink!.isClosed
			) {
				await sleep(5);
			}
		})());
		await compactedNext;
		await slowP;

		// Scoped pipe MUST close/error!
		let scopedClosed = false;
		try {
			const res = await within(sReader.read());
			if (res.done) scopedClosed = true;
		} catch {
			scopedClosed = true;
		}
		assert(scopedClosed, 'expected scoped pipe to close on cap release');
		sWriter.releaseLock();
		sReader.releaseLock();

		// Detached pipe MUST stay alive and echo!
		await dWriter.write(new TextEncoder().encode('live'));
		const dGot2 = await within(dReader.read());
		assertEquals(new TextDecoder().decode(dGot2.value), 'live');
		dWriter.close().catch(() => {});
		dReader.cancel().catch(() => {});
	}

	// --- Part B: Direct typed NoGrant revoke kills active stream, slow_op, and future calls ---
	{
		const sess = await within(directFac.create_session({ name: 'revoke' }));
		const host = sessions.get('revoke')!;
		const events = sess.events();
		const evIter = events[Symbol.asyncIterator]();
		assertEquals((await within(evIter.next())).value, 'e1');
		assertEquals((await within(evIter.next())).value, 'e2');

		const slowP = sess.slow_op({ id: 42n });
		await within(host.slowStarted);

		host.ctrl!.revoke(new test.NoGrant.Error({ grant: 'agents' }));

		const slowErr = await assertRejects(
			() => within(slowP),
			test.NoGrant.Error,
		);
		assertEquals(slowErr.data.grant, 'agents');

		const evErr = await assertRejects(
			() => within(evIter.next()),
			test.NoGrant.Error,
		);
		assertEquals(evErr.data.grant, 'agents');

		const pingErr = await assertRejects(
			() => within(sess.ping({ n: 1n })),
			test.NoGrant.Error,
		);
		assertEquals(pingErr.data.grant, 'agents');
	}

	// --- Part C: Multi-hop ProxyCapServer forwards typed NoGrant revoke ---
	{
		const proxied = await within(
			proxyFac.create_session({ name: 'proxy-revoke' }),
		);
		const host = sessions.get('proxy-revoke')!;
		assertEquals(await within(proxied.ping({ n: 10n })), 11n);
		const slowP = proxied.slow_op({ id: 99n });
		await within(host.slowStarted);

		host.ctrl!.revoke(new test.NoGrant.Error({ grant: 'proxy-grant' }));

		const slowErr = await assertRejects(
			() => within(slowP),
			test.NoGrant.Error,
		);
		assertEquals(slowErr.data.grant, 'proxy-grant');
		const pingErr = await assertRejects(
			() => within(proxied.ping({ n: 1n })),
			test.NoGrant.Error,
		);
		assertEquals(pingErr.data.grant, 'proxy-grant');
	}

	// --- Part D: Async stream setup error propagates as typed NoGrant ---
	{
		const sess = await within(directFac.create_session({ name: 'setup-err' }));
		const host = sessions.get('setup-err')!;
		host.failNextEventsWithNoGrant = true;
		const events = sess.events();
		const err = await assertRejects(
			() => within(events[Symbol.asyncIterator]().next()),
			test.NoGrant.Error,
		);
		assertEquals(err.data.grant, 'events');
		sess.dispose();
	}

	a.close();
	b.close();
	c.close();
});

Deno.test('Phase 4: resumable cap Tier 1 grace hit, singleflight CapSync, resumable streams, Tier 2 registerResume, zombie cleanup, and offline revoke', async () => {
	const a = node(1);
	const b = node(2);
	b.setCapGraceMs(30_000);
	link(a, b);

	const sessions = new Map<string, SessionHost>();
	test.Factory.register_endpoints(makeFactory(b, sessions), b);

	let tier2Resumes = 0;
	test.Session.registerResume(b, (from, resumeId) => {
		const s = new TextDecoder().decode(resumeId);
		if (!s.startsWith('sess:')) {
			throw new RpcError('expired', 'bad prefix');
		}
		const name = s.slice(5);
		if (name === 'dead') {
			throw new RpcError('expired', 'gone');
		}
		tier2Resumes++;
		const host = new SessionHost(name, b, from);
		const [client, ctrl] = test.Session.Client.controlled(host);
		host.ctrl = ctrl;
		sessions.set(name, host);
		return client;
	});

	const fac = new test.Factory.Client(a.remote(2));

	// --- Part A: Tier 1 grace hit + 5 resumable streams + fail-fast unary + scoped pipe ---
	{
		const sess = await within(fac.create_session({ name: 'grace-hit' }));
		assertEquals(
			new TextDecoder().decode(sess.resumeId()),
			'sess:grace-hit',
		);
		const host = sessions.get('grace-hit')!;

		let resyncs = 0;
		const watch = sess.config({ onResync: () => resyncs++ });
		const coll = sess.items();
		const events = sess.events({ onResync: () => resyncs++ });
		const log = sess.log();
		const output = sess.output();

		assertEquals(await within(watch.ready()), 'v1');
		assertEquals(watch.current, 'v1');

		const collIter = coll[Symbol.asyncIterator]();
		const snap1 = await within(collIter.next());
		assertEquals(snap1.done, false);
		assertEquals(snap1.value!.kind, 'reset');

		const evIter = events[Symbol.asyncIterator]();
		assertEquals((await within(evIter.next())).value, 'e1');
		assertEquals((await within(evIter.next())).value, 'e2');
		assertEquals(events.lastCursor, 2n);

		const logIter = log[Symbol.asyncIterator]();
		assertEquals((await within(logIter.next())).value, 'l1');
		assertEquals((await within(logIter.next())).value, 'l2');

		const outIter = output[Symbol.asyncIterator]();
		assertEquals(
			new TextDecoder().decode((await within(outIter.next())).value),
			'hello',
		);
		assertEquals(output.lastCursor, 5n);

		// Scoped pipe survives transient disconnect during grace
		const scopedPipe = await within(sess.attach_pipe({ detached: false }));
		const pipeIo = await within(scopedPipe.connect());
		const pWriter = pipeIo.writable.getWriter();
		const pReader = pipeIo.readable.getReader();
		await pWriter.write(new TextEncoder().encode('pre!'));
		assertEquals(
			new TextDecoder().decode((await within(pReader.read())).value),
			'pre!',
		);

		// Disconnect link!
		unlink(a, b);
		await sleep(30);

		// Unary call while detached fails fast!
		const discErr = await assertRejects(
			() => within(sess.ping({ n: 1n })),
			RpcError,
		);
		assertEquals(discErr.code, 'disconnected');
		assertEquals(host.released, 0);

		// Update server while offline
		host.setConfig('v2-after-reconnect');
		host.upsertItem('c', 30n);
		host.pushEvent(3n, 'e3-offline');
		host.pushLog(3n, 'l3-offline');
		host.pushOutput(11n, ' world');

		// Reconnect within grace!
		link(a, b);

		assertEquals(await within(watch.changed()), 'v2-after-reconnect');
		const snap2 = await within(collIter.next());
		assert(!snap2.done);
		assertEquals(snap2.value.kind, 'reset');
		if (snap2.value.kind === 'reset') {
			assert(
				snap2.value.entries.some(([k, v]) => k === 'c' && v === 30n),
			);
		}
		assertEquals((await within(evIter.next())).value, 'e3-offline');
		assertEquals(events.lastCursor, 3n);
		assertEquals((await within(logIter.next())).value, 'l3-offline');
		assertEquals(
			new TextDecoder().decode((await within(outIter.next())).value),
			' world',
		);
		assertEquals(output.lastCursor, 11n);
		assert(resyncs >= 2);

		assertEquals(await within(sess.ping({ n: 99n })), 100n);
		assertEquals(host.released, 0);

		// Scoped pipe STILL echoes after transient disconnect!
		await pWriter.write(new TextEncoder().encode('post'));
		assertEquals(
			new TextDecoder().decode((await within(pReader.read())).value),
			'post',
		);
		pWriter.close().catch(() => {});
		pReader.cancel().catch(() => {});

		watch.cancel();
		coll.cancel();
		events.cancel();
		log.cancel();
		output.cancel();
		sess.dispose();
	}

	// --- Part B: Grace expiry -> Tier 2 registerResume + Expired ---
	{
		b.setCapGraceMs(40);
		const sess = await within(fac.create_session({ name: 'tier2' }));
		const host1 = sessions.get('tier2')!;
		unlink(a, b);
		await sleep(100);
		assertEquals(host1.released, 1);

		link(a, b);
		await within((async () => {
			while (tier2Resumes < 1) await sleep(5);
		})());
		assertEquals(await within(sess.ping({ n: 5n })), 6n);

		const expErr = await assertRejects(
			() =>
				within(
					test.Session.Client.resume(
						a.remote(2),
						new TextEncoder().encode('sess:dead'),
					),
				),
			RpcError,
		);
		assertEquals(expErr.code, 'expired');
		sess.dispose();
	}

	// --- Part C: Zombie cleanup + Offline typed revocation ---
	{
		b.setCapGraceMs(30_000);
		const keep = await within(fac.create_session({ name: 'keep' }));
		const zombie = await within(fac.create_session({ name: 'zombie' }));
		const hostKeep = sessions.get('keep')!;
		const hostZombie = sessions.get('zombie')!;

		unlink(a, b);
		await sleep(20);
		zombie.dispose();

		link(a, b);
		await within((async () => {
			while (hostZombie.released < 1) await sleep(5);
		})());
		assertEquals(hostZombie.released, 1);
		assertEquals(hostKeep.released, 0);
		assertEquals(await within(keep.ping({ n: 1n })), 2n);

		// Offline typed revocation
		const keepEvents = keep.events();
		const iter = keepEvents[Symbol.asyncIterator]();
		assertEquals((await within(iter.next())).value, 'e1');
		assertEquals((await within(iter.next())).value, 'e2');

		unlink(a, b);
		await sleep(20);
		hostKeep.ctrl!.revoke(new test.NoGrant.Error({ grant: 'offline' }));
		assertEquals(hostKeep.released, 1);

		link(a, b);
		const revErr = await assertRejects(
			() => within(iter.next()),
			test.NoGrant.Error,
		);
		assertEquals(revErr.data.grant, 'offline');
		const pingErr = await assertRejects(
			() => within(keep.ping({ n: 1n })),
			test.NoGrant.Error,
		);
		assertEquals(pingErr.data.grant, 'offline');
		keep.dispose();
	}

	a.close();
	b.close();
});

Deno.test('DX QoL and bugfixes: lag send backpressure, checkpoint slot exclusion, lazy coalesce checkpoint, pre-return default overflow migration, fromSink, CollectionStream.ready', async () => {
	// 1. lag(2): checkpoint does NOT steal a lag slot, and sink.send() backpressures
	// cleanly while non-blocking sink.push() still lags on overflow.
	{
		const [stream, sink] = Stream.channel<readonly [bigint, string]>({
			overflow: { kind: 'lag', max: 2 },
		});
		stream.__withCursorEncoder((c, out) => {
			out.write_byte(Number(c as bigint));
		});
		sink.checkpoint(0n);
		assertEquals(sink.push([1n, 'a']), 'ok');
		assertEquals(sink.push([2n, 'b']), 'ok');

		let thirdSent = false;
		const send3 = sink.send([3n, 'c']).then(() => {
			thirdSent = true;
		});
		await sleep(15);
		assertEquals(thirdSent, false);

		await within(stream.ready());
		assertEquals((await within(stream.next())).value, [1n, 'a']);
		await within(send3);
		assertEquals(thirdSent, true);
		assertEquals((await within(stream.next())).value, [2n, 'b']);
		assertEquals((await within(stream.next())).value, [3n, 'c']);
		sink.end();
		assertEquals((await within(stream.next())).done, true);
	}

	// 2. setDefaultOverflow migrates pre-return pushes into conflate / coalesce,
	// and coalesce checkpoints encode cursor lazily when cursorEncoder is attached.
	{
		const [stream, sink] = Stream.channel<string>();
		sink.push('stale-1');
		sink.push('stale-2');
		sink.push('latest');
		sink.end();
		stream.__withDefaultOverflow({ kind: 'conflate' });
		assertEquals((await within(stream.next())).value, 'latest');
		assertEquals((await within(stream.next())).done, true);
	}
	{
		const enc = new TextEncoder();
		const [stream, sink] = Stream.channel<readonly [bigint, Uint8Array]>();
		sink.checkpoint(0n);
		sink.push([2n, enc.encode('hi')]);
		sink.push([5n, enc.encode('!!!')]);
		stream.__withDefaultOverflow({ kind: 'coalesce', maxBytes: 16 });
		stream.__withCursorEncoder((c, out) => {
			out.write_byte(Number(c as bigint));
		});
		sink.end();
		await within(stream.ready());
		const step = await within(stream.next());
		assert(!step.done);
		assertEquals(step.value[0], 5n);
		assertEquals(new TextDecoder().decode(step.value[1]), 'hi!!!');
	}

	// 3. Stream.fromSink runs cleanup once on cancel and propagates async setup errors.
	{
		let cleaned = 0;
		const s = Stream.fromSink<number>((sink) => {
			sink.push(42);
			return () => {
				cleaned++;
			};
		});
		assertEquals((await within(s.next())).value, 42);
		s.cancel();
		s.cancel();
		assertEquals(cleaned, 1);

		const failing = Stream.fromSink<number>(async () => {
			await Promise.resolve();
			throw new RpcError('expired', 'boom');
		});
		const err = await assertRejects(() => within(failing.next()), RpcError);
		assertEquals(err.code, 'expired');
	}

	// 4. CollectionStream.ready() returns initial snapshot and preserves it for drive().
	{
		const raw = CollectionSink.from<string, number>((sink) => {
			sink.sendSnapshot([['x', 1], ['y', 2]]);
			sink.upsert('z', 3);
			sink.end();
		});
		const col = CollectionStream.__fromStream(raw);
		const snap = await within(col.ready());
		assertEquals(snap, [['x', 1], ['y', 2]]);
		const target = new Map<string, number>();
		await within(col.drive(mapBackend(target)));
		assertEquals([...target.entries()], [['x', 1], ['y', 2], ['z', 3]]);
	}

	// 5. Unidirectional pipes: uniPipePair transfer & writer.abort(reason) failing reader.
	{
		const a = node(1);
		const b = node(2);
		link(a, b);
		try {
			const [writerEnd, readerEnd] = a.uniPipePair('uni-copy');
			const writeTask = (async () => {
				const w = (await writerEnd.connect()).getWriter();
				await w.write(new TextEncoder().encode('hello uni pipe'));
				await w.close();
			})();
			const r = await within(readerEnd.connect());
			const bytes = await within(new Response(r).bytes());
			await within(writeTask);
			assertEquals(new TextDecoder().decode(bytes), 'hello uni pipe');

			const [abortWriter, abortReader] = a.uniPipePair('uni-abort');
			const abortTask = (async () => {
				const w = (await abortWriter.connect()).getWriter();
				await w.write(new TextEncoder().encode('partial'));
				await w.abort(new Error('source read failed'));
			})();
			const r2 = await within(abortReader.connect());
			const err = await assertRejects(() => within(new Response(r2).bytes()));
			await within(abortTask);
			assert(
				String(err).includes('source read failed'),
				`unexpected abort error: ${err}`,
			);
		} finally {
			a.close();
			b.close();
		}
	}
});
