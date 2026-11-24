import { assert, assertEquals } from '@std/assert';
import { CONTROL, CONTROL_HIGH, Outbox } from './outbox.ts';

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
