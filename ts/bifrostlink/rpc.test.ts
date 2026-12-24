import { Output } from '@deltarocks/pds-bytes-runtime';
import {
	assert,
	assertEquals,
	assertRejects,
	assertStringIncludes,
	assertThrows,
} from '@std/assert';
import { EncodeOutput, Resource } from './resource.ts';
import * as internal from './internal.ts';
import { PEER } from './link.ts';
import { log, setLogger } from './log.ts';
import { CONTROL_HIGH } from './outbox.ts';
import * as packet from './packet.ts';
import { RpcError } from './error.ts';
import {
	AlreadyConnectedError,
	ForgottenError,
	type Rpc,
	type RpcOptions,
} from './rpc.ts';
import { duplexPair } from './stream.ts';
import {
	attach,
	codec,
	direct,
	echo,
	Giver,
	link,
	node,
	pattern,
	Pinger,
	Piper,
	readAll,
	sleep,
	test,
	unlink,
	within,
	writeAll,
} from './testing/mod.ts';
import * as varu64_resource from './testing/generated/varu64_resource.ts';

function pinger(rpc: Rpc<number>, to: number) {
	return new test.Pinger.Client(rpc.remote(to));
}

function piper(rpc: Rpc<number>, to: number) {
	return new test.Piper.Client(rpc.remote(to));
}

function closeAll(...rpcs: Rpc<number>[]) {
	for (const rpc of rpcs) {
		rpc.close();
	}
}

function signal(): {
	done: Promise<void>;
	fire: () => void;
	count: () => number;
} {
	let fire!: () => void;
	let n = 0;
	const done = new Promise<void>((resolve) => fire = resolve);
	return {
		done,
		fire: () => {
			n++;
			fire();
		},
		count: () => n,
	};
}

Deno.test('ping over a direct link', async () => {
	const a = node(1);
	const b = node(2);
	test.Pinger.register_endpoints(new Pinger(), b);
	link(a, b);
	assertEquals(await within(pinger(a, 2).ping({ value: 1n })), 2n);
	closeAll(a, b);
});

Deno.test('request waits for a route', async () => {
	const a = node(1);
	const b = node(2);
	test.Pinger.register_endpoints(new Pinger(), b);
	const pending = pinger(a, 2).ping({ value: 1n });
	let settled = false;
	pending.finally(() => settled = true);
	await sleep(50);
	assert(!settled);
	link(a, b);
	assertEquals(await within(pending), 2n);
	closeAll(a, b);
});

Deno.test('a stale connection is refused until replaced', async () => {
	const a = node(1);
	const b = node(2);
	test.Pinger.register_endpoints(new Pinger(), a);
	test.Pinger.register_endpoints(new Pinger(), b);
	link(a, b);
	assertEquals(await within(pinger(a, 2).ping({ value: 1n })), 2n);

	a.removeDirect(2);
	const [pa, pb] = duplexPair();
	attach(a, 2, pa);
	assertThrows(() => attach(b, 1, pb), AlreadyConnectedError);
	b.replaceLink(direct(b, 1, pb));

	assertEquals(await within(pinger(a, 2).ping({ value: 10n })), 11n);
	assertEquals(await within(pinger(b, 1).ping({ value: 20n })), 21n);
	closeAll(a, b);
});

Deno.test('request waits for a reconnect', async () => {
	const a = node(1);
	const b = node(2);
	test.Pinger.register_endpoints(new Pinger(), b);
	link(a, b);
	assertEquals(await within(pinger(a, 2).ping({ value: 1n })), 2n);
	unlink(a, b);
	const pending = pinger(a, 2).ping({ value: 5n });
	await sleep(50);
	link(a, b);
	assertEquals(await within(pending), 6n);
	closeAll(a, b);
});

Deno.test('held messages keep their order', async () => {
	const a = node(1);
	const b = node(2);
	const server = new Pinger();
	test.Pinger.register_endpoints(server, b);
	const client = pinger(a, 2);
	for (let i = 0n; i < 10n; i++) {
		client.seen({ value: i });
	}
	await sleep(50);
	link(a, b);
	client.seen({ value: 10n });
	await within((async () => {
		while (server.observed.length < 11) {
			await sleep(5);
		}
	})());
	assertEquals(server.observed, [...Array(11).keys()].map(BigInt));
	closeAll(a, b);
});

Deno.test('requests are forwarded over two hops', async () => {
	const a = node(1);
	const b = node(2);
	const c = node(3);
	test.Pinger.register_endpoints(new Pinger(), c);
	link(a, b);
	link(b, c);
	assertEquals(await within(pinger(a, 3).ping({ value: 41n })), 42n);
	unlink(b, c);
	link(a, c);
	assertEquals(await within(pinger(a, 3).ping({ value: 1n })), 2n);
	closeAll(a, b, c);
});

const UNROUTED = 9001;
const SEALED = 9002;
const policy: Pick<RpcOptions<number>, 'importRoute' | 'forward'> = {
	importRoute: (_me, _neighbor, to) => to !== UNROUTED,
	forward: (_me, _arrivedFrom, _sender, receiver, transit) =>
		receiver !== SEALED ||
		(transit.kind === 'request' && transit.service === internal.ID),
};

Deno.test('refused transit is reported to the sender', async () => {
	const a = node(1, policy);
	const hub = node(2, policy);
	const sealed = node(SEALED, policy);
	const open = node(3, policy);
	test.Pinger.register_endpoints(new Pinger(), sealed);
	test.Pinger.register_endpoints(new Pinger(), open);
	link(a, hub);
	link(hub, sealed);
	link(hub, open);
	await within(a.waitForConnectionTo(SEALED));
	await within(a.waitForConnectionTo(3));

	const refused = await assertRejects(
		() => within(pinger(a, SEALED).ping({ value: 1n })),
		RpcError,
	);
	assertStringIncludes(refused.message, 'refused');
	assertEquals(await within(pinger(a, 3).ping({ value: 1n })), 2n);
	assertEquals(await within(pinger(hub, SEALED).ping({ value: 1n })), 2n);
	closeAll(a, hub, sealed, open);
});

Deno.test('refused routes are not learned', async () => {
	const a = node(1, policy);
	const hub = node(2, policy);
	const unrouted = node(UNROUTED, policy);
	const open = node(3, policy);
	test.Pinger.register_endpoints(new Pinger(), unrouted);
	test.Pinger.register_endpoints(new Pinger(), open);
	link(a, hub);
	link(hub, unrouted);
	link(hub, open);
	await within(a.waitForConnectionTo(3));
	await within(hub.waitForConnectionTo(UNROUTED));

	const routed = await Promise.race([
		a.waitForConnectionTo(UNROUTED).then(() => true),
		sleep(100).then(() => false),
	]);
	assert(!routed);

	unrouted.close();
	await sleep(100);
	assertEquals(await within(pinger(a, 3).ping({ value: 1n })), 2n);
	closeAll(a, hub, open);
});

Deno.test('a withdrawn refused route is not reported as unknown', async () => {
	const warnings: string[] = [];
	const saved = { warn: log.warn, debug: log.debug };
	setLogger({ warn: (...data) => warnings.push(data.join(' ')) });
	try {
		const a = node(1, policy);
		const left = node(2, policy);
		const right = node(4, policy);
		const unrouted = node(UNROUTED, policy);
		const open = node(3, policy);
		test.Pinger.register_endpoints(new Pinger(), open);
		const reachable = reachableFrom(a);
		for (const hub of [left, right]) {
			link(a, hub);
			link(hub, unrouted);
			link(hub, open);
		}
		await within(a.waitForConnectionTo(3));
		await within(left.waitForConnectionTo(UNROUTED));
		await within(right.waitForConnectionTo(UNROUTED));
		assert(reachable.has(3));
		assert(!reachable.has(UNROUTED));

		unrouted.close();
		open.close();
		await within((async () => {
			while (reachable.has(3)) {
				await sleep(5);
			}
		})());
		await sleep(100);
		assertEquals(
			warnings.filter((w) => w.includes('withdrew an unknown route')),
			[],
		);
		closeAll(a, left, right);
	} finally {
		setLogger(saved);
	}
});

Deno.test('a peer dropping one of two overlapping routes withdraws without an unknown route warning', async () => {
	const warnings: string[] = [];
	const saved = { warn: log.warn, debug: log.debug };
	setLogger({ warn: (...data) => warnings.push(data.join(' ')) });
	try {
		const a = node(1, policy);
		const left = node(2, policy);
		const right = node(4, policy);
		const unrouted = node(UNROUTED, policy);
		const open = node(3, policy);
		test.Pinger.register_endpoints(new Pinger(), open);
		for (const hub of [left, right]) {
			link(a, hub);
			link(hub, unrouted);
			link(hub, open);
		}
		await within(a.waitForConnectionTo(3));
		await within(left.waitForConnectionTo(UNROUTED));
		await within(right.waitForConnectionTo(UNROUTED));

		unlink(left, unrouted);
		unlink(left, open);
		await sleep(100);
		assertEquals(await within(pinger(a, 3).ping({ value: 1n })), 2n);
		assertEquals(
			warnings.filter((w) => w.includes('withdrew an unknown route')),
			[],
		);
		closeAll(a, left, right, unrouted, open);
	} finally {
		setLogger(saved);
	}
});

function reachableFrom(rpc: Rpc<number>): Set<number> {
	const reachable = new Set<number>();
	rpc.onReachable((address, up) => {
		if (up) {
			reachable.add(address);
		} else {
			reachable.delete(address);
		}
	});
	return reachable;
}

function exporting(hidden: Set<string>): Omit<RpcOptions<number>, 'codec'> {
	return {
		exportRoute: (_me, neighbor, to) => !hidden.has(`${neighbor}>${to}`),
	};
}

function seen(value: bigint, sender: number): Uint8Array {
	const body = new Output();
	test.Pinger.seen.Request.serialize({ value }, body);
	const message = internal.request(
		test.Pinger.SERVICE_ID,
		test.Pinger.method.seen,
		null,
		body.into_inner(),
	);
	packet.stamp(message, packet.slots(message)!, sender, PEER);
	return message;
}

Deno.test('a route refused for export is not offered', async () => {
	const a = node(1);
	const hub = node(2, exporting(new Set(['3>1'])));
	const b = node(3);
	const server = new Pinger();
	test.Pinger.register_endpoints(server, b);
	const known = reachableFrom(b);
	link(a, hub);
	link(hub, b);
	await within(a.waitForConnectionTo(3));
	await sleep(100);
	assertEquals([...known], [2]);

	const refused = await assertRejects(
		() => within(pinger(a, 3).ping({ value: 1n })),
		RpcError,
	);
	assertStringIncludes(refused.message, 'could not forward');
	pinger(a, 3).seen({ value: 1n });
	await sleep(50);
	assertEquals(server.observed, []);
	closeAll(a, hub, b);
});

Deno.test('a sender which was not offered is dropped', async () => {
	const b = node(3);
	const server = new Pinger();
	test.Pinger.register_endpoints(server, b);
	const [ours, theirs] = duplexPair();
	attach(b, 2, theirs);
	const hub = ours.writable.getWriter();

	await hub.write(seen(1n, 1));
	await sleep(50);
	assertEquals(server.observed, []);

	const address = new Output();
	codec.encode(1, address);
	await hub.write(internal.addForwarded(1, address.into_inner(), 0, []));
	await hub.write(seen(2n, 1));
	await within((async () => {
		while (server.observed.length < 1) {
			await sleep(5);
		}
	})());
	assertEquals(server.observed, [2n]);
	b.close();
});

Deno.test('reexport applies a changed export policy', async () => {
	const hidden = new Set(['3>1']);
	const a = node(1);
	const hub = node(2, exporting(hidden));
	const b = node(3);
	const far = node(4);
	test.Pinger.register_endpoints(new Pinger(), a);
	const known = reachableFrom(b);
	const knownFar = reachableFrom(far);
	const knownNear = reachableFrom(a);
	link(a, hub);
	link(hub, b);
	link(b, far);
	await within(a.waitForConnectionTo(4));
	await sleep(100);
	assert(!known.has(1) && !knownFar.has(1));

	hidden.clear();
	await sleep(50);
	assert(!known.has(1), 'the policy is applied on reexport');
	hub.reexport(3);
	assertEquals(await within(pinger(b, 1).ping({ value: 1n })), 2n);
	assertEquals(await within(pinger(far, 1).ping({ value: 2n })), 3n);

	hidden.add('3>1');
	hidden.add('1>3');
	hub.reexport();
	await sleep(100);
	assert(!known.has(1) && !knownFar.has(1));
	assertEquals([...knownNear].sort(), [2, 4]);
	assert(known.has(2) && known.has(4) && knownFar.has(2));

	hidden.clear();
	hub.reexport();
	assertEquals(await within(pinger(far, 1).ping({ value: 3n })), 4n);
	closeAll(a, hub, b, far);
});

Deno.test('a refused route is not leaked by updates', async () => {
	const a = node(1);
	const via = node(4);
	const hub = node(2, exporting(new Set(['3>1'])));
	const b = node(3);
	const known = reachableFrom(b);
	link(a, via, 5);
	link(via, hub, 5);
	link(hub, b);
	await within(hub.waitForConnectionTo(1));
	await sleep(100);
	assertEquals([...known].sort(), [2, 4]);

	link(a, hub);
	await sleep(100);
	assertEquals([...known].sort(), [2, 4]);
	unlink(a, hub);
	await sleep(100);
	assertEquals([...known].sort(), [2, 4]);
	unlink(hub, b);
	link(hub, b);
	await sleep(100);
	assertEquals([...known].sort(), [2, 4]);
	closeAll(a, via, hub, b);
});

Deno.test('a refused route is not leaked by index reuse', async () => {
	const hidden = new Set<string>();
	const hub = node(2, { indexCapacity: 1, ...exporting(hidden) });
	const b = node(3);
	const first = node(4);
	const waiting = node(1);
	const later = node(5);
	test.Pinger.register_endpoints(new Pinger(), later);
	const known = reachableFrom(b);
	link(hub, b);
	link(hub, first);
	await sleep(20);
	link(hub, waiting);
	await sleep(50);
	assertEquals([...known].sort(), [2, 4]);

	hidden.add('3>1');
	hub.reexport(3);
	unlink(hub, first);
	await sleep(100);
	assertEquals(
		[...known],
		[2],
		'the freed index is not given to a refused route',
	);

	link(hub, later);
	assertEquals(await within(pinger(b, 5).ping({ value: 1n })), 2n);
	assert(!known.has(1));

	hidden.clear();
	hub.reexport(3);
	unlink(hub, later);
	await within(b.waitForConnectionTo(1));
	closeAll(hub, b, first, waiting, later);
});

Deno.test('a reachability listener may reexport', async () => {
	const hidden = new Set<string>();
	const a = node(1);
	const hub = node(2, exporting(hidden));
	const b = node(3);
	const known = reachableFrom(b);
	hub.onReachable((address, up) => {
		if (address === 1 && up) {
			hidden.add('3>1');
			hub.reexport();
		}
	});
	link(hub, b);
	link(a, hub);
	await sleep(100);
	assertEquals([...known], [2]);
	closeAll(a, hub, b);
});

Deno.test('a failing export policy refuses', async () => {
	const a = node(1);
	const hub = node(2, {
		exportRoute: () => {
			throw new Error('broken');
		},
	});
	const b = node(3);
	const known = reachableFrom(b);
	link(a, hub);
	link(hub, b);
	await sleep(100);
	assertEquals([...known], [2]);
	closeAll(a, hub, b);
});

Deno.test('reachability is reported to listeners', async () => {
	const a = node(1);
	const b = node(2);
	const c = node(3);
	const events: Array<[number, boolean]> = [];
	a.onReachable(() => {
		throw new Error('broken');
	});
	const unsubscribe = a.onReachable((address, up) => {
		events.push([address, up]);
	});
	link(a, b);
	assertEquals(events, [[2, true]]);
	link(b, c);
	await within(a.waitForConnectionTo(3));
	assertEquals(events, [[2, true], [3, true]]);
	unlink(b, c);
	await sleep(100);
	assertEquals(events, [[2, true], [3, true], [3, false]]);
	link(b, c);
	await within(a.waitForConnectionTo(3));
	unlink(a, b);
	assertEquals(events.slice(3), [[3, true], [3, false], [2, false]]);

	unsubscribe();
	link(a, b);
	await within(a.waitForConnectionTo(3));
	assertEquals(events.length, 6);
	closeAll(a, b, c);
});

Deno.test('missing handler answers with an error', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	const e = await assertRejects(
		() => within(pinger(a, 2).ping({ value: 1n })),
		RpcError,
	);
	assertEquals(e.code, 'unknown_service');
	closeAll(a, b);
});

Deno.test('handler errors reach the caller', async () => {
	const a = node(1);
	const b = node(2);
	test.Pinger.register_endpoints({
		ping: () => {
			throw new Error('nope');
		},
		seen: () => {},
	}, b);
	link(a, b);
	const e = await assertRejects(
		() => within(pinger(a, 2).ping({ value: 1n })),
		RpcError,
	);
	assertEquals(e.code, 'internal');
	assertStringIncludes(e.message, 'nope');
	closeAll(a, b);
});

Deno.test('abort cancels a cancellable request on the server', async () => {
	const a = node(1);
	const b = node(2);
	const server = new Pinger(10_000);
	test.Pinger.register_endpoints(server, b);
	link(a, b);
	const controller = new AbortController();
	const pending = pinger(a, 2).ping({ value: 1n }, controller.signal);
	await sleep(50);
	controller.abort(new Error('stop'));
	await assertRejects(() => pending, Error, 'stop');
	await within((async () => {
		while (server.cancelled === 0) {
			await sleep(5);
		}
	})());
	closeAll(a, b);
});

Deno.test('unreachable peer fails pending requests', async () => {
	const a = node(1);
	const b = node(2);
	const server = new Pinger(10_000);
	test.Pinger.register_endpoints(server, b);
	link(a, b);
	const pending = pinger(a, 2).ping({ value: 1n });
	await sleep(50);
	unlink(a, b);
	const e = await assertRejects(() => within(pending), RpcError);
	assertEquals(e.code, 'disconnected');
	closeAll(a, b);
});

Deno.test('datagrams reach their handler', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	const got = new Promise<[number, Uint8Array]>((resolve) =>
		b.onDatagram(7n, (from, payload) => resolve([from, payload]))
	);
	assert(a.remote(2).datagram(7n, new Uint8Array([1, 2, 3])));
	const [from, payload] = await within(got);
	assertEquals(from, 1);
	assertEquals(payload, new Uint8Array([1, 2, 3]));
	closeAll(a, b);
});

Deno.test('remote drop runs the cleanup', async () => {
	const a = node(1);
	const b = node(2);
	test.Giver.register_endpoints(new Giver((res) => res.dispose()), b);
	link(a, b);
	const done = signal();
	new test.Giver.Client(a.remote(2)).give({
		res: new Resource(42n, done.fire),
	});
	await within(done.done);
	await sleep(20);
	assertEquals(done.count(), 1);
	closeAll(a, b);
});

Deno.test('unreachable holder runs the cleanup', async () => {
	const a = node(1);
	const b = node(2);
	const kept: Resource<bigint>[] = [];
	test.Giver.register_endpoints(new Giver((res) => kept.push(res)), b);
	link(a, b);
	const done = signal();
	new test.Giver.Client(a.remote(2)).give({ res: new Resource(7n, done.fire) });
	await within((async () => {
		while (kept.length === 0) {
			await sleep(5);
		}
	})());
	unlink(a, b);
	await within(done.done);
	kept[0].leak();
	closeAll(a, b);
});

Deno.test('resources travel in requests and responses', async () => {
	const a = node(1);
	const b = node(2);
	const asked = signal();
	test.Taker.register_endpoints({
		take: (_from, { res }) => res.dispose() + 1n,
		ask: () => new Resource(99n, asked.fire),
	}, b);
	link(a, b);
	const taker = new test.Taker.Client(a.remote(2));
	const taken = signal();
	assertEquals(
		await within(taker.take({ res: new Resource(41n, taken.fire) })),
		42n,
	);
	await within(taken.done);
	const res = await within(taker.ask());
	assertEquals(res.value, 99n);
	res.dispose();
	await within(asked.done);
	closeAll(a, b);
});

Deno.test('resources unwind through a proxy chain', async () => {
	const a = node(1);
	const b = node(2);
	const c = node(3);
	link(a, b);
	link(b, c);
	const toC = new test.Giver.Client(b.remote(3));
	test.Giver.register_endpoints(new Giver((res) => toC.give({ res })), b);
	test.Giver.register_endpoints(new Giver((res) => res.dispose()), c);
	const done = signal();
	new test.Giver.Client(a.remote(2)).give({ res: new Resource(5n, done.fire) });
	await within(done.done);
	closeAll(a, b, c);
});

Deno.test('several resources in one message', async () => {
	const a = node(1);
	const b = node(2);
	test.Giver.register_endpoints(new Giver((res) => res.dispose()), b);
	link(a, b);
	const signals = [signal(), signal(), signal()];
	new test.Giver.Client(a.remote(2)).give_many({
		res: signals.map((s, i) => new Resource(BigInt(i), s.fire)),
	});
	await within(Promise.all(signals.map((s) => s.done)));
	closeAll(a, b);
});

Deno.test('serializing a resource twice fails', () => {
	const a = node(1);
	const b = node(2);
	test.Giver.register_endpoints(new Giver((res) => res.dispose()), b);
	link(a, b);
	const res = new Resource(1n, () => {});
	const giver = new test.Giver.Client(a.remote(2));
	giver.give({ res });
	let failed = false;
	try {
		giver.give({ res });
	} catch {
		failed = true;
	}
	assert(failed);
	closeAll(a, b);
});

function resourceOutput(rpc: Rpc<number>): EncodeOutput {
	return EncodeOutput.peer(
		new Uint8Array([9]),
		() => {
			throw new Error('no pipes');
		},
		{
			rpcId: 0,
			peerKey: '',
			exportCap: () => {
				throw new Error('no caps');
			},
		},
		rpc.__resourceIds,
	);
}

function serializedResource(
	rpc: Rpc<number>,
	res: Resource<bigint>,
): Uint8Array {
	return resourceOutput(rpc).encode((output) =>
		varu64_resource.serialize(res, output)
	);
}

Deno.test('resource ids are allocated per rpc', () => {
	const a = node(1);
	const b = node(2);
	const resource = () => new Resource(0n, () => {});
	assertEquals(serializedResource(a, resource()), new Uint8Array([1, 0]));
	assertEquals(serializedResource(a, resource()), new Uint8Array([2, 0]));
	assertEquals(serializedResource(b, resource()), new Uint8Array([1, 0]));
	assertEquals(serializedResource(a, resource()), new Uint8Array([3, 0]));
	assertEquals(serializedResource(b, resource()), new Uint8Array([2, 0]));
	closeAll(a, b);
});

Deno.test('a resource takes its id from the output it is encoded under', () => {
	const a = node(1);
	const b = node(2);
	for (let i = 0; i < 200; i++) {
		a.__resourceIds.next();
	}

	const sized = new Resource(0n, () => {});
	const abandoned = resourceOutput(a);
	assertEquals(varu64_resource.size_of(sized, abandoned), 3);
	assertEquals(varu64_resource.size_of(sized, abandoned), 3);
	const output = resourceOutput(b);
	assertEquals(varu64_resource.size_of(sized, output), 2);
	assertEquals(
		output.encode((output) => varu64_resource.serialize(sized, output)),
		new Uint8Array([1, 0]),
	);

	const sizedElsewhere = new Resource(0n, () => {});
	assertEquals(varu64_resource.size_of(sizedElsewhere, abandoned), 3);
	assertEquals(serializedResource(b, sizedElsewhere), new Uint8Array([2, 0]));
	assertEquals(
		serializedResource(a, new Resource(0n, () => {})),
		new Uint8Array([203, 1, 0]),
	);
	closeAll(a, b);
});

async function roundTrip(
	stream: {
		readable: ReadableStream<Uint8Array>;
		writable: WritableStream<Uint8Array>;
	},
	payload: Uint8Array,
): Promise<Uint8Array> {
	const [, got] = await Promise.all([
		writeAll(stream.writable, payload),
		within(readAll(stream.readable)),
	]);
	return got;
}

Deno.test('session pipe echoes', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	const [pipe, accept] = await a.remote(2).pipe('session');
	assertEquals(pipe.providers, ['session']);
	assertEquals(await within(piper(a, 2).echo({ io: pipe })), 1n);
	const stream = await within(accept.accept());
	const payload = new TextEncoder().encode('inband');
	assertEquals(await roundTrip(stream, payload), payload);
	closeAll(a, b);
});

Deno.test('pipe in a response', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	const pipe = await within(piper(a, 2).offer());
	const stream = await within(pipe.connect());
	const payload = new TextEncoder().encode('back');
	assertEquals(await roundTrip(stream, payload), payload);
	closeAll(a, b);
});

Deno.test('pipe inside a union', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	const [pipe, accept] = await a.remote(2).pipe('stdin');
	assertEquals(
		await within(piper(a, 2).spawn({ stdin: { kind: 'pipe', value: pipe } })),
		1n,
	);
	const stream = await within(accept.accept());
	const payload = new TextEncoder().encode('union');
	assertEquals(await roundTrip(stream, payload), payload);
	closeAll(a, b);
});

Deno.test('dropped pipe fails the accept', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	const [pipe, accept] = await a.remote(2).pipe('ignored');
	await within(piper(a, 2).ignore({ io: pipe }));
	await assertRejects(
		() => within(accept.accept()),
		Error,
		'dropped without connecting',
	);
	closeAll(a, b);
});

Deno.test('unsent pipe fails the accept', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	const [pipe, accept] = await a.remote(2).pipe('unsent');
	pipe.dispose();
	await assertRejects(
		() => within(accept.accept()),
		Error,
		'dropped before the peer connected',
	);
	closeAll(a, b);
});

Deno.test('unreachable peer fails a pending accept', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	const [pipe, accept] = await a.remote(2).pipe('held');
	await within(piper(a, 2).hold({ io: pipe }));
	unlink(a, b);
	await assertRejects(() => within(accept.accept()), Error, 'unreachable');
	closeAll(a, b);
});

Deno.test('pipe only goes to its peer', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	const [pipe, accept] = await a.remote(2).pipe('misdirected');
	await assertRejects(() => piper(a, 3).echo({ io: pipe }));
	pipe.dispose();
	accept.dispose();
	closeAll(a, b);
});

Deno.test('session transfer over two hops', async () => {
	const a = node(1);
	const b = node(2);
	const c = node(3);
	link(a, b);
	link(b, c);
	test.Piper.register_endpoints(new Piper(c), c);
	await sleep(50);
	const [pipe, accept] = await a.remote(3).pipe('transfer');
	await within(piper(a, 3).echo({ io: pipe }));
	const stream = await within(accept.accept());
	const data = pattern(1 << 20);
	const [, got] = await Promise.all([
		writeAll(stream.writable, data),
		within(readAll(stream.readable), 20_000),
	]);
	assertEquals(got.length, data.length);
	assert(got.every((v, i) => v === data[i]));
	closeAll(a, b, c);
});

Deno.test('one way session drains and closes', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	const [pipe, accept] = await a.remote(2).pipe('one way');
	assertEquals(
		await within(piper(a, 2).send({ io: pipe, len: BigInt(300 << 10) })),
		BigInt(300 << 10),
	);
	const stream = await within(accept.accept());
	stream.writable.close().catch(() => {});
	const got = await within(readAll(stream.readable));
	assertEquals(got, pattern(300 << 10));
	closeAll(a, b);
});

Deno.test('a peer that stops reading is dropped', async () => {
	const a = node(1);
	attach(a, 2, {
		readable: new ReadableStream({ pull: () => new Promise(() => {}) }),
		writable: new WritableStream({ write: () => new Promise(() => {}) }),
	});
	const pending = pinger(a, 2).ping({ value: 1n });
	for (let i = 0; i < CONTROL_HIGH / (64 << 10) + 4; i++) {
		a.__notify(
			2,
			test.Pinger.SERVICE_ID,
			test.Pinger.method.seen,
			(output) => output.write(new Uint8Array(64 << 10)),
		);
	}
	const e = await assertRejects(() => within(pending), RpcError);
	assertEquals(e.code, 'disconnected');
	a.close();
});

Deno.test('inbound is bounded while the rpc is busy', async () => {
	const b = node(2);
	test.Pinger.register_endpoints({
		ping: (_from, { value }) => value,
		seen: () => new Promise(() => {}),
	}, b);
	let pulls = 0;
	const packet = (value: bigint) => {
		const body = new Output();
		test.Pinger.seen.Request.serialize({ value }, body);
		return internal.request(
			test.Pinger.SERVICE_ID,
			test.Pinger.method.seen,
			null,
			body.into_inner(),
		);
	};
	attach(b, 1, {
		readable: new ReadableStream({
			pull(controller) {
				controller.enqueue(packet(BigInt(pulls++)));
			},
		}),
		writable: new WritableStream(),
	});
	await sleep(100);
	assert(pulls <= 4, `${pulls} packets were pulled while the rpc was blocked`);
	b.close();
});

Deno.test('withdrawn address index is reused after the ack', async () => {
	const a = node(1);
	const b = node(2, { indexCapacity: 1 });
	const c = node(3);
	const d = node(4);
	test.Pinger.register_endpoints(new Pinger(), c);
	test.Pinger.register_endpoints(new Pinger(), d);
	link(a, b);
	link(b, c);
	await sleep(20);
	link(b, d);
	assertEquals(await within(pinger(a, 3).ping({ value: 1n })), 2n);
	const pending = pinger(a, 4).ping({ value: 5n });
	let settled = false;
	pending.finally(() => settled = true);
	await sleep(50);
	assert(!settled, 'the only index is taken');
	unlink(b, c);
	assertEquals(await within(pending), 6n);
	closeAll(a, b, c, d);
});

async function settled(...rpcs: Rpc<number>[]) {
	for (let i = 0; i < 80; i++) {
		if (rpcs.every((rpc) => rpc.__rendezvousEmpty)) {
			return;
		}
		await sleep(50);
	}
	throw new Error('rendezvous state left behind');
}

Deno.test('brokered pipe joins two other nodes', async () => {
	const hub = node(1);
	const a = node(2);
	const b = node(3);
	link(hub, a);
	link(hub, b);
	test.Piper.register_endpoints(new Piper(a), a);
	test.Piper.register_endpoints(new Piper(b), b);
	const [x, y] = hub.pipePair('brokered');
	assertEquals(x.providers, ['rendezvous']);
	const len = BigInt(1 << 20);
	const [sent, drained] = await within(Promise.all([
		piper(hub, 2).send({ io: x, len }),
		piper(hub, 3).drain({ io: y }),
	]));
	assertEquals(sent, len);
	assertEquals(drained, len);
	await settled(hub, a, b);
	closeAll(hub, a, b);
});

Deno.test('brokered pipe keeps one end with its creator', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	for (const keepOfferer of [true, false]) {
		const [x, y] = a.pipePair('kept');
		const [kept, given] = keepOfferer ? [x, y] : [y, x];
		const [echoing, stream] = await within(Promise.all([
			piper(a, 2).echo({ io: given }),
			kept.connect(),
		]));
		assertEquals(echoing, 1n);
		const payload = new TextEncoder().encode('kept');
		assertEquals(await roundTrip(stream, payload), payload);
	}
	await settled(a, b);
	closeAll(a, b);
});

Deno.test('brokered pipe connects both ends locally', async () => {
	const a = node(1);
	const [x, y] = a.pipePair('local');
	const [one, other] = await within(Promise.all([x.connect(), y.connect()]));
	echo(other);
	const payload = new TextEncoder().encode('local');
	assertEquals(await roundTrip(one, payload), payload);
	await settled(a);
	closeAll(a);
});

Deno.test('brokered pipe end can be passed on', async () => {
	const a = node(1);
	const b = node(2);
	const c = node(3);
	link(a, b);
	link(b, c);
	const holder = new Piper(b);
	test.Piper.register_endpoints(holder, b);
	test.Piper.register_endpoints(new Piper(c), c);
	const [x, y] = a.pipePair('passed');
	assertEquals(await within(piper(a, 2).hold({ io: y })), 0n);
	const held = holder.held.pop()!;
	const [echoing, stream] = await within(Promise.all([
		piper(b, 3).echo({ io: held }),
		x.connect(),
	]));
	assertEquals(echoing, 1n);
	const payload = new TextEncoder().encode('passed');
	assertEquals(await roundTrip(stream, payload), payload);
	await settled(a, b, c);
	closeAll(a, b, c);
});

Deno.test('dropped brokered end fails the other', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	const [x, y] = a.pipePair('dropped');
	assertEquals(await within(piper(a, 2).ignore({ io: y })), 0n);
	await assertRejects(() => within(x.connect()));

	const [x2, y2] = a.pipePair('dropped');
	const waiting = x2.connect();
	waiting.catch(() => {});
	await sleep(20);
	assertEquals(await within(piper(a, 2).ignore({ io: y2 })), 0n);
	await assertRejects(() => within(waiting), Error, 'dropped');

	const [x3, y3] = a.pipePair('dropped');
	y3.dispose();
	await assertRejects(() => within(x3.connect()));
	await settled(a, b);
	closeAll(a, b);
});

Deno.test('unreachable holder fails the other brokered end', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	const [x, y] = a.pipePair('lost');
	assertEquals(await within(piper(a, 2).hold({ io: y })), 0n);
	const waiting = x.connect();
	waiting.catch(() => {});
	await sleep(20);
	unlink(a, b);
	await assertRejects(() => within(waiting), Error, 'unreachable');
	await settled(a);
	closeAll(a, b);
});

Deno.test('unreachable rendezvous fails the join', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	const holder = new Piper(b);
	test.Piper.register_endpoints(holder, b);
	const [x, y] = a.pipePair('lost');
	assertEquals(await within(piper(a, 2).hold({ io: y })), 0n);
	const waiting = holder.held.pop()!.connect();
	waiting.catch(() => {});
	await sleep(20);
	unlink(a, b);
	await assertRejects(() => within(waiting), Error, 'unreachable');
	x.dispose();
	closeAll(a, b);
});

Deno.test('aborting before connecting keeps the pipe armed', async () => {
	const a = node(1);
	const [x, y] = a.pipePair('early');
	const controller = new AbortController();
	controller.abort();
	await assertRejects(() => x.connect(controller.signal), DOMException);
	const [one, other] = await within(Promise.all([x.connect(), y.connect()]));
	echo(other);
	const payload = new TextEncoder().encode('early');
	assertEquals(await roundTrip(one, payload), payload);
	await settled(a);
	closeAll(a);
});

Deno.test('abort after connecting leaves the stream alone', async () => {
	const a = node(1);
	const [x, y] = a.pipePair('late');
	const controller = new AbortController();
	const [one, other] = await within(
		Promise.all([x.connect(controller.signal), y.connect()]),
	);
	controller.abort();
	echo(other);
	const payload = new TextEncoder().encode('late');
	assertEquals(await roundTrip(one, payload), payload);
	await settled(a);
	closeAll(a);
});

Deno.test('aborted local join fails the other end', async () => {
	const a = node(1);
	const [x, y] = a.pipePair('aborted');
	const controller = new AbortController();
	const waiting = x.connect(controller.signal);
	waiting.catch(() => {});
	await sleep(20);
	controller.abort();
	await assertRejects(() => within(waiting), DOMException);
	await assertRejects(() => within(y.connect()));
	await settled(a);
	closeAll(a);
});

Deno.test('aborted join leaves a remote rendezvous', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	const holder = new Piper(b);
	test.Piper.register_endpoints(holder, b);
	const [x, y] = a.pipePair('aborted');
	assertEquals(await within(piper(a, 2).hold({ io: y })), 0n);
	const controller = new AbortController();
	const waiting = holder.held.pop()!.connect(controller.signal);
	waiting.catch(() => {});
	await sleep(20);
	controller.abort();
	await assertRejects(() => within(waiting), DOMException);
	await assertRejects(() => within(x.connect()));
	await settled(a, b);
	closeAll(a, b);
});

Deno.test('aborted connect of a received pipe settles the accept', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	const holder = new Piper(b);
	test.Piper.register_endpoints(holder, b);
	const [pipe, accept] = await a.remote(2).pipe('aborted');
	assertEquals(await within(piper(a, 2).hold({ io: pipe })), 0n);
	const controller = new AbortController();
	const connecting = holder.held.pop()!.connect(controller.signal);
	controller.abort();
	await assertRejects(() => within(connecting), DOMException);
	const outcome = await within(
		accept.accept().then(
			(stream) =>
				readAll(stream.readable).then(
					(data) => data.length === 0 ? 'closed' : 'data',
					() => 'closed',
				),
			(e: Error) => e.message,
		),
	);
	assert(
		outcome === 'closed' || outcome.includes('dropped without connecting'),
		outcome,
	);
	await settled(a, b);
	closeAll(a, b);
});

Deno.test('brokered pipe end is sent once', async () => {
	const a = node(1);
	const b = node(2);
	link(a, b);
	test.Piper.register_endpoints(new Piper(b), b);
	const [x, y] = a.pipePair('once');
	assertEquals(await within(piper(a, 2).ignore({ io: y })), 0n);
	await assertRejects(() => piper(a, 2).ignore({ io: y }));
	x.dispose();
	closeAll(a, b);
});

class CountingPinger extends Pinger {
	pings = 0;

	override ping(
		from: number,
		request: { value: bigint },
		signal: AbortSignal,
	): Promise<bigint> {
		this.pings++;
		return super.ping(from, request, signal);
	}
}

Deno.test('an aborted request that waits for a route is never sent', async () => {
	const a = node(1);
	const b = node(2);
	const server = new CountingPinger();
	test.Pinger.register_endpoints(server, b);
	const abort = new AbortController();
	const pending = pinger(a, 2).ping({ value: 1n }, abort.signal);
	abort.abort(new Error('gave up'));
	await assertRejects(() => pending, Error, 'gave up');
	link(a, b);
	assertEquals(await within(pinger(a, 2).ping({ value: 5n })), 6n);
	await sleep(50);
	assertEquals(server.pings, 1);
	closeAll(a, b);
});

Deno.test('waiting for a connection can be aborted', async () => {
	const a = node(1);
	const b = node(2);
	const abort = new AbortController();
	const waiting = a.waitForConnectionTo(2, { signal: abort.signal });
	abort.abort(new Error('stopped waiting'));
	await assertRejects(() => waiting, Error, 'stopped waiting');
	await assertRejects(
		() =>
			b.remote(1).waitForConnection({
				signal: AbortSignal.abort(new Error('never started')),
			}),
		Error,
		'never started',
	);
	link(a, b);
	await within(
		a.waitForConnectionTo(2, { signal: new AbortController().signal }),
	);
	closeAll(a, b);
});

Deno.test('forgetting an address drops everything that waits for it', async () => {
	const a = node(1);
	const b = node(2);
	const server = new CountingPinger();
	test.Pinger.register_endpoints(server, b);
	test.Giver.register_endpoints(new Giver((res) => res.dispose()), b);
	const released = signal();
	const request = pinger(a, 2).ping({ value: 1n });
	pinger(a, 2).seen({ value: 7n });
	new test.Giver.Client(a.remote(2)).give({
		res: new Resource(7n, released.fire),
	});
	const waiting = a.waitForConnectionTo(2);
	a.forget(2);
	await assertRejects(() => request, ForgottenError);
	await assertRejects(() => waiting, ForgottenError);
	await within(released.done);
	link(a, b);
	assertEquals(await within(pinger(a, 2).ping({ value: 2n })), 3n);
	await sleep(50);
	assertEquals([server.pings, server.observed], [1, []]);
	closeAll(a, b);
});
