import { assert, assertEquals } from '@std/assert';
import * as Header from './generated/Header.ts';
import * as internal from './internal.ts';
import { LinkTable } from './link.ts';
import { CONTROL, CONTROL_HIGH, Outbox } from './outbox.ts';
import * as packet from './packet.ts';

Deno.test('control overflow closes the outbox', async () => {
	const outbox = new Outbox();
	let overflows = 0;
	outbox.onOverflow = () => overflows++;
	assert(outbox.push(new Uint8Array(CONTROL_HIGH + 1), CONTROL));
	assertEquals((await outbox.next())?.length, CONTROL_HIGH + 1);
	const chunk = new Uint8Array(64 << 10);
	let pushed = 0;
	while (outbox.push(chunk, CONTROL)) {
		pushed++;
	}
	assertEquals(pushed, CONTROL_HIGH / chunk.length);
	assert(outbox.closed && outbox.overflowed);
	assertEquals(overflows, 1);
	assertEquals(await outbox.next(), null);
});

Deno.test('control lane takes turns with bulk flows', async () => {
	const outbox = new Outbox();
	const msg = (tag: string) => new TextEncoder().encode(tag);
	for (const tag of ['x1', 'x2', 'x3']) {
		outbox.push(msg(tag), { kind: 'bulk', flow: '1' });
	}
	for (const tag of ['y1', 'y2']) {
		outbox.push(msg(tag), { kind: 'bulk', flow: '2' });
	}
	outbox.push(msg('a'), CONTROL);
	outbox.push(msg('b'), CONTROL);
	const got: string[] = [];
	for (let i = 0; i < 7; i++) {
		got.push(new TextDecoder().decode((await outbox.next())!));
	}
	assertEquals(got, ['a', 'b', 'x1', 'y1', 'x2', 'y2', 'x3']);
});

function addressed(): Uint8Array {
	return internal.request(0xdeadbeef, 0n, null, new Uint8Array([1]));
}

function indexesOf(message: Uint8Array): [number, number] {
	return packet.indexes(internal.decodeBody(message, Header.deserialize));
}

function settled(promise: Promise<boolean>): () => boolean | undefined {
	let value: boolean | undefined;
	promise.then((v) => value = v);
	return () => value;
}

const tick = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

Deno.test('withdrawn index waits for queued messages', async () => {
	const outbox = new Outbox('peer', 1);
	assertEquals(outbox.assign('x'), 1);
	assert(
		outbox.route(
			addressed(),
			{ kind: 'transit', sender: 'x', receiver: 'peer' },
			{ kind: 'bulk', flow: '7' },
		),
	);
	const withdrawn = outbox.withdraw('x')!;
	assertEquals(withdrawn.index, 1);
	const flushed = settled(withdrawn.flushed);
	assertEquals(outbox.assign('y'), undefined);
	outbox.push(new Uint8Array([9]), CONTROL);
	assertEquals(await outbox.next(), new Uint8Array([9]));
	await tick();
	assertEquals(flushed(), undefined, 'control overtook the stale message');
	assertEquals(indexesOf((await outbox.next())!), [1, 0]);
	await tick();
	assertEquals(flushed(), true);
	assertEquals(outbox.release(1), ['y', 1]);
});

Deno.test('barriers pass on an idle outbox and fail on close', async () => {
	const idle = new Outbox('peer');
	assert(idle.learn(5, 'x'));
	const forgotten = idle.forget(5);
	assertEquals(forgotten.to, 'x');
	assertEquals(await forgotten.flushed, true);

	const busy = new Outbox('peer');
	busy.push(new Uint8Array([1]), { kind: 'bulk', flow: '1' });
	const pending = busy.forget(5).flushed;
	busy.close();
	assertEquals(await pending, false);
});

Deno.test('unknown destination is not queued', async () => {
	const outbox = new Outbox('peer');
	assert(!outbox.route(addressed(), { kind: 'local', to: 'x' }, CONTROL));
	assert(outbox.learn(5, 'x'));
	assert(outbox.route(addressed(), { kind: 'local', to: 'x' }, CONTROL));
	assertEquals(indexesOf((await outbox.next())!), [0, 5]);
	assertEquals(
		outbox.tryRouteBulk('1', addressed(), {
			kind: 'transit',
			sender: 'unknown',
			receiver: 'x',
		}),
		'unroutable',
	);
});

Deno.test('link table reuses an index only after release', () => {
	const table = new LinkTable<string>(2);
	assertEquals(table.assign('a'), 1);
	assertEquals(table.assign('b'), 2);
	assertEquals(table.withdraw('a'), 1);
	assertEquals(table.addressed(1), 'a');
	assertEquals(table.assign('c'), undefined);
	assertEquals(table.assign('a'), undefined);
	assertEquals(table.release(1), ['c', 1]);
	assertEquals(table.release(1), undefined);
	assertEquals(table.withdraw('a'), undefined);
	assert(table.learn(7, 'z'));
	assert(!table.learn(7, 'w'));
	assert(!table.learn(0, 'w'));
	assertEquals(table.via('z'), 7);
	assertEquals(table.forget(7), 'z');
	assertEquals(table.via('z'), undefined);
});
