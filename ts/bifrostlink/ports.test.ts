import { assertEquals, assertRejects } from '@std/assert';
import { k8Encode } from './k8.ts';
import {
	type ExtensionPort,
	extensionPort,
	lengthPrefixed,
	messagePort,
	type MessageTarget,
	webSocket,
} from './ports.ts';
import { duplexPair } from './stream.ts';
import { node, Pinger, sleep, test, within } from './testing/mod.ts';

class FakeExtensionPort {
	#messages = new Set<(message: unknown) => void>();
	#disconnects = new Set<() => void>();
	onMessage = {
		addListener: (f: (message: unknown) => void) => this.#messages.add(f),
		removeListener: (f: (message: unknown) => void) => this.#messages.delete(f),
	};
	onDisconnect = {
		addListener: (f: () => void) => this.#disconnects.add(f),
		removeListener: (f: () => void) => this.#disconnects.delete(f),
	};
	postMessage(_message: unknown): void {}
	disconnect(): void {}
	deliver(count: number): void {
		for (let i = 0; i < count; i++) {
			for (const f of [...this.#messages]) {
				f(k8Encode(new Uint8Array([i])));
			}
		}
	}
	drop(): void {
		for (const f of [...this.#disconnects]) {
			f();
		}
	}
	listeners(): number {
		return this.#messages.size + this.#disconnects.size;
	}
}

async function withoutUncaught(f: () => Promise<void>): Promise<void> {
	const errors: unknown[] = [];
	const onError = (e: ErrorEvent) => {
		errors.push(e.error ?? e.message);
		e.preventDefault();
	};
	const onRejection = (e: PromiseRejectionEvent) => {
		errors.push(e.reason);
		e.preventDefault();
	};
	globalThis.addEventListener('error', onError);
	globalThis.addEventListener('unhandledrejection', onRejection);
	try {
		await f();
		await sleep(20);
	} finally {
		globalThis.removeEventListener('error', onError);
		globalThis.removeEventListener('unhandledrejection', onRejection);
	}
	assertEquals(errors, []);
}

class FakeSocket extends EventTarget {
	readyState: number = WebSocket.OPEN;
	binaryType = 'blob';
	send(_data: unknown): void {}
	close(): void {
		if (this.readyState === WebSocket.OPEN) {
			this.readyState = WebSocket.CLOSING;
		}
	}
	deliver(count: number): void {
		for (let i = 0; i < count; i++) {
			this.dispatchEvent(
				new MessageEvent('message', { data: new Uint8Array([i]).buffer }),
			);
		}
	}
	shut(): void {
		this.readyState = WebSocket.CLOSED;
		this.dispatchEvent(new Event('close'));
	}
}

class FakeTarget extends EventTarget {
	postMessage(_message: unknown): void {}
	deliver(count: number): void {
		for (let i = 0; i < count; i++) {
			this.dispatchEvent(
				new MessageEvent('message', { data: new Uint8Array([i]) }),
			);
		}
	}
}

function flood(count: number) {
	const controller = new AbortController();
	const server = Deno.serve({
		hostname: '127.0.0.1',
		port: 0,
		signal: controller.signal,
		onListen() {},
	}, (request) => {
		const { socket, response } = Deno.upgradeWebSocket(request);
		socket.onopen = () => {
			for (let i = 0; i < count; i++) {
				socket.send(new Uint8Array(64).fill(i & 255));
			}
		};
		return response;
	});
	return {
		socket: new WebSocket(`ws://127.0.0.1:${server.addr.port}`),
		async [Symbol.asyncDispose]() {
			controller.abort();
			await server.finished;
		},
	};
}

function closed(socket: WebSocket): Promise<void> {
	return socket.readyState === WebSocket.CLOSED
		? Promise.resolve()
		: new Promise((resolve) =>
			socket.addEventListener('close', () => resolve(), { once: true })
		);
}

Deno.test('a websocket port drops messages that arrive after its reader is cancelled', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		const port = webSocket(socket as unknown as WebSocket);
		const reader = port.readable.getReader();
		socket.deliver(3);
		assertEquals((await reader.read()).value, new Uint8Array([0]));
		const cancelled = reader.cancel();
		socket.deliver(100);
		await cancelled;
		assertEquals(socket.readyState, WebSocket.CLOSING);
		socket.deliver(100);
		socket.shut();
	}));

Deno.test('a websocket port drops messages that arrive after it closed', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		const port = webSocket(socket as unknown as WebSocket);
		const reader = port.readable.getReader();
		socket.deliver(2);
		socket.shut();
		socket.deliver(100);
		assertEquals((await reader.read()).value, new Uint8Array([0]));
		assertEquals((await reader.read()).value, new Uint8Array([1]));
		assertEquals((await reader.read()).done, true);
	}));

Deno.test('a websocket port reads what arrives while it closes and drops what arrives during and after the close event', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		const port = webSocket(socket as unknown as WebSocket);
		socket.addEventListener('close', () => socket.deliver(5));
		const reader = port.readable.getReader();
		socket.deliver(1);
		await port.writable.close();
		assertEquals(socket.readyState, WebSocket.CLOSING);
		socket.deliver(2);
		socket.shut();
		socket.deliver(100);
		const read: number[] = [];
		while (true) {
			const { done, value } = await reader.read();
			if (done) {
				break;
			}
			read.push(...value);
		}
		assertEquals(read, [0, 0, 1]);
	}));

Deno.test('a length-prefixed port cancelled in the middle of a frame leaves no uncaught error', () =>
	withoutUncaught(async () => {
		const [near, far] = duplexPair();
		const reader = lengthPrefixed(near).readable.getReader();
		const writer = far.writable.getWriter();
		const first = reader.read();
		await writer.write(new Uint8Array([0, 0, 0, 1, 5]));
		assertEquals((await first).value, new Uint8Array([5]));
		const second = reader.read();
		await writer.write(new Uint8Array([0, 0, 0, 2, 7]));
		await reader.cancel();
		assertEquals((await second).done, true);
		await writer.write(new Uint8Array([8, 0, 0, 0, 1, 9])).catch(() => {});
	}));

Deno.test('a websocket reader cancelled during a burst leaves no uncaught error', () =>
	withoutUncaught(async () => {
		await using server = flood(5000);
		const port = webSocket(server.socket);
		const reader = port.readable.getReader();
		assertEquals((await within(reader.read())).value?.length, 64);
		await reader.cancel();
		await within(closed(server.socket));
	}));

Deno.test('a websocket closed locally during a burst leaves no uncaught error', () =>
	withoutUncaught(async () => {
		await using server = flood(5000);
		const port = webSocket(server.socket);
		const reader = port.readable.getReader();
		assertEquals((await within(reader.read())).value?.length, 64);
		await port.writable.close();
		while (!(await within(reader.read())).done) {
			continue;
		}
		await within(closed(server.socket));
	}));

Deno.test('a message port drops messages that arrive after its reader is cancelled', () =>
	withoutUncaught(async () => {
		const target = new FakeTarget();
		const port = messagePort(target as unknown as MessageTarget);
		const reader = port.readable.getReader();
		await sleep(0);
		target.deliver(3);
		assertEquals((await reader.read()).value, new Uint8Array([0]));
		const cancelled = reader.cancel();
		target.deliver(100);
		await cancelled;
		target.deliver(100);
	}));

Deno.test('a message channel reader cancelled during a burst leaves no uncaught error', () =>
	withoutUncaught(async () => {
		const channel = new MessageChannel();
		const port = messagePort(channel.port1);
		const reader = port.readable.getReader();
		for (let i = 0; i < 5000; i++) {
			channel.port2.postMessage(new Uint8Array(64).fill(i & 255));
		}
		assertEquals((await within(reader.read())).value?.length, 64);
		await reader.cancel();
		await sleep(50);
		channel.port2.close();
	}));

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

Deno.test('an extension port drops messages that arrive after its reader is cancelled', () =>
	withoutUncaught(async () => {
		const fake = new FakeExtensionPort();
		const port = extensionPort(fake as unknown as ExtensionPort);
		const reader = port.readable.getReader();
		fake.deliver(3);
		assertEquals((await reader.read()).value, new Uint8Array([0]));
		const cancelled = reader.cancel();
		fake.deliver(100);
		await cancelled;
		assertEquals(fake.listeners(), 0);
	}));

Deno.test('an extension port closes on disconnect and drops later messages', () =>
	withoutUncaught(async () => {
		const fake = new FakeExtensionPort();
		const port = extensionPort(fake as unknown as ExtensionPort);
		const reader = port.readable.getReader();
		fake.deliver(1);
		fake.drop();
		fake.deliver(100);
		assertEquals((await reader.read()).value, new Uint8Array([0]));
		assertEquals((await reader.read()).done, true);
		assertEquals(fake.listeners(), 0);
	}));
