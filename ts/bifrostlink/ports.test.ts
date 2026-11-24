import { assertEquals, assertRejects } from '@std/assert';
import { messagePort } from './ports.ts';
import { node, Pinger, sleep, test, within } from './testing/mod.ts';

Deno.test('a message port can be handed over after the link is added', async () => {
	const a = node(1);
	const b = node(2);
	test.Pinger.register_endpoints(new Pinger(), b);
	const channel = new MessageChannel();
	let offer!: (port: MessagePort) => void;
	a.addDirect(
		2,
		messagePort(new Promise<MessagePort>((resolve) => offer = resolve)),
	);
	b.addDirect(1, messagePort(channel.port2));
	const pending = new test.Pinger.Client(a.remote(2)).ping({ value: 1n });
	await sleep(50);
	offer(channel.port1);
	assertEquals(await within(pending), 2n);
	a.close();
	b.close();
});

Deno.test('a message port that is never handed over fails the port', async () => {
	const port = messagePort(Promise.reject(new Error('the worker failed')));
	await assertRejects(
		() => port.readable.getReader().read(),
		Error,
		'the worker failed',
	);
	await assertRejects(
		() => port.writable.getWriter().write(new Uint8Array(1)),
		Error,
		'the worker failed',
	);
});
