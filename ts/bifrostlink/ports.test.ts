import { assert, assertEquals, assertRejects } from '@std/assert';
import { k8Encode } from './k8.ts';
import {
	type ExtensionPort,
	extensionPort,
	lengthPrefixed,
	messagePort,
	type MessageTarget,
	SOCKET_HIGH,
	SOCKET_LOW,
	webSocket,
} from './ports.ts';
import { duplexPair } from './stream.ts';
import {
	attach,
	node,
	Pinger,
	Piper,
	sleep,
	test,
	within,
} from './testing/mod.ts';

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
	bufferedAmount = 0;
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

const WIRE_TICK_MS = 1;

class WireSocket extends EventTarget {
	readyState: number = WebSocket.OPEN;
	binaryType = 'blob';
	bufferedAmount = 0;
	maxBuffered = 0;
	peer!: WireSocket;
	queue: Uint8Array[] = [];
	credit = 0;
	send(data: Uint8Array): void {
		if (this.readyState !== WebSocket.OPEN) {
			return;
		}
		const copy = new Uint8Array(data);
		this.queue.push(copy);
		this.bufferedAmount += copy.length;
		this.maxBuffered = Math.max(this.maxBuffered, this.bufferedAmount);
	}
	transmit(budget: number): void {
		this.credit += budget;
		while (this.queue.length > 0 && this.queue[0].length <= this.credit) {
			const message = this.queue.shift()!;
			this.credit -= message.length;
			this.bufferedAmount -= message.length;
			this.peer.dispatchEvent(
				new MessageEvent('message', { data: message.buffer }),
			);
		}
		if (this.queue.length === 0) {
			this.credit = 0;
		}
	}
	close(): void {
		if (this.readyState !== WebSocket.OPEN) {
			return;
		}
		for (const end of [this, this.peer]) {
			end.readyState = WebSocket.CLOSING;
		}
		queueMicrotask(() => {
			for (const end of [this, this.peer]) {
				end.queue = [];
				end.bufferedAmount = 0;
				end.readyState = WebSocket.CLOSED;
				end.dispatchEvent(new Event('close'));
			}
		});
	}
}

function wire(bytesPerSecond: number) {
	const a = new WireSocket();
	const b = new WireSocket();
	a.peer = b;
	b.peer = a;
	let budget = bytesPerSecond * WIRE_TICK_MS / 1000;
	const timer = setInterval(() => {
		a.transmit(budget);
		b.transmit(budget);
	}, WIRE_TICK_MS);
	return {
		a,
		b,
		setRate(bytesPerSecond: number) {
			budget = bytesPerSecond * WIRE_TICK_MS / 1000;
		},
		[Symbol.dispose]() {
			clearInterval(timer);
			a.close();
		},
	};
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

async function floodOverWire(
	pipes: number,
	fastFirstMs: number,
): Promise<{ maxBuffered: number; rtts: number[] }> {
	using net = wire(fastFirstMs > 0 ? 256 << 20 : 1 << 20);
	const a = node(1);
	const b = node(2);
	test.Pinger.register_endpoints(new Pinger(), b);
	test.Piper.register_endpoints(new Piper(b), b);
	attach(a, 2, webSocket(net.a as unknown as WebSocket));
	attach(b, 1, webSocket(net.b as unknown as WebSocket));
	await within(a.waitForConnectionTo(2));
	const piper = new test.Piper.Client(a.remote(2));
	let flooding = true;
	const floods: Promise<unknown>[] = [];
	for (let i = 0; i < pipes; i++) {
		const [pipe, accept] = await within(a.remote(2).pipe('flood'));
		floods.push(piper.drain({ io: pipe }).catch(() => 0n));
		const writer = (await within(accept.accept())).writable.getWriter();
		floods.push(
			(async () => {
				const chunk = new Uint8Array(16 << 10);
				while (flooding) {
					await writer.write(chunk);
				}
			})().catch(() => {}),
		);
	}
	if (fastFirstMs > 0) {
		await sleep(fastFirstMs);
		net.setRate(1 << 20);
		await within(
			(async () => {
				while (net.a.bufferedAmount > SOCKET_LOW + (32 << 10)) {
					await sleep(10);
				}
			})(),
			10_000,
		);
		net.a.maxBuffered = net.a.bufferedAmount;
	}
	const pinger = new test.Pinger.Client(a.remote(2));
	const rtts: number[] = [];
	for (let i = 0; i < 10; i++) {
		await sleep(100);
		const start = performance.now();
		await within(pinger.ping({ value: BigInt(i) }));
		rtts.push(performance.now() - start);
	}
	flooding = false;
	a.close();
	b.close();
	await Promise.all(floods);
	return { maxBuffered: net.a.maxBuffered, rtts };
}

Deno.test('pipes flooding a slow websocket keep its buffer bounded and requests still get through', () =>
	withoutUncaught(async () => {
		using net = wire(1 << 20);
		const a = node(1);
		const b = node(2);
		test.Pinger.register_endpoints(new Pinger(), b);
		test.Piper.register_endpoints(new Piper(b), b);
		attach(a, 2, webSocket(net.a as unknown as WebSocket));
		attach(b, 1, webSocket(net.b as unknown as WebSocket));
		await within(a.waitForConnectionTo(2));
		const piper = new test.Piper.Client(a.remote(2));
		let flooding = true;
		const floods: Promise<unknown>[] = [];
		for (let i = 0; i < 4; i++) {
			const [pipe, accept] = await within(a.remote(2).pipe('flood'));
			floods.push(piper.drain({ io: pipe }).catch(() => 0n));
			const writer = (await within(accept.accept())).writable.getWriter();
			floods.push(
				(async () => {
					const chunk = new Uint8Array(16 << 10);
					while (flooding) {
						await writer.write(chunk);
					}
				})().catch(() => {}),
			);
		}
		const pinger = new test.Pinger.Client(a.remote(2));
		const rtts: number[] = [];
		for (let i = 0; i < 10; i++) {
			await sleep(100);
			const start = performance.now();
			await within(pinger.ping({ value: BigInt(i) }));
			rtts.push(performance.now() - start);
		}
		flooding = false;
		a.close();
		b.close();
		await Promise.all(floods);
		assert(
			net.a.maxBuffered <= SOCKET_LOW + (32 << 10),
			`the socket buffered ${net.a.maxBuffered} bytes`,
		);
		assert(
			Math.max(...rtts) < 200,
			`round trips under the flood: ${rtts.map(Math.round)}`,
		);
	}));

Deno.test('a websocket port lets more queue on a socket that drains faster than it polls, up to a cap', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		let maxBuffered = 0;
		socket.send = (data: unknown) => {
			socket.bufferedAmount += (data as Uint8Array).length;
			maxBuffered = Math.max(maxBuffered, socket.bufferedAmount);
		};
		const drain = setInterval(() => socket.bufferedAmount = 0, 1);
		try {
			const port = webSocket(socket as unknown as WebSocket);
			const writer = port.writable.getWriter();
			const chunk = new Uint8Array(64 << 10);
			for (let i = 0; i < 400; i++) {
				await within(writer.write(chunk), 1000);
			}
			await writer.close();
			await port.readable.cancel();
		} finally {
			clearInterval(drain);
		}
		assert(maxBuffered > 4 * SOCKET_LOW, `at most ${maxBuffered} bytes queued`);
		assert(
			maxBuffered <= SOCKET_HIGH + (64 << 10),
			`${maxBuffered} bytes queued`,
		);
	}));

for (const pipes of [1, 4]) {
	Deno.test(`${pipes} pipes flooding a websocket that slows down keep its buffer bounded and requests still get through`, () =>
		withoutUncaught(async () => {
			const { maxBuffered, rtts } = await floodOverWire(pipes, 300);
			assert(
				maxBuffered <= SOCKET_LOW + (32 << 10),
				`after slowing down the socket buffered ${maxBuffered} bytes`,
			);
			assert(
				Math.max(...rtts) < 200,
				`round trips after slowing down: ${rtts.map(Math.round)}`,
			);
		}));
}

Deno.test('a websocket port that learned a fast link holds paced writes once the link slows down', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		let drainPerTick = Infinity;
		let maxBuffered = 0;
		socket.send = (data: unknown) => {
			socket.bufferedAmount += (data as Uint8Array).length;
			maxBuffered = Math.max(maxBuffered, socket.bufferedAmount);
		};
		const drain = setInterval(() => {
			socket.bufferedAmount = Math.max(0, socket.bufferedAmount - drainPerTick);
		}, 1);
		try {
			const port = webSocket(socket as unknown as WebSocket);
			const writer = port.writable.getWriter();
			const chunk = new Uint8Array(64 << 10);
			const fastUntil = performance.now() + 300;
			while (performance.now() < fastUntil) {
				await within(writer.write(chunk), 1000);
			}
			drainPerTick = 1 << 10;
			const slowSince = performance.now();
			for (let i = 0; i < 30; i++) {
				if (performance.now() - slowSince > 100 && maxBuffered > 0) {
					maxBuffered = 0;
				}
				await within(writer.write(chunk), 5000);
				await sleep(10);
			}
			await port.readable.cancel();
		} finally {
			clearInterval(drain);
		}
		assert(
			maxBuffered <= SOCKET_LOW + (128 << 10),
			`${maxBuffered} bytes queued after the link slowed down`,
		);
	}));

async function settles(promise: Promise<unknown>): Promise<boolean> {
	let settled = false;
	promise.then(() => settled = true, () => settled = true);
	await sleep(30);
	return settled;
}

Deno.test('a websocket write waits while the socket buffer is full and resumes when it drains', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		socket.bufferedAmount = SOCKET_LOW + 1;
		const port = webSocket(socket as unknown as WebSocket);
		const writer = port.writable.getWriter();
		const written = writer.write(new Uint8Array([1]));
		assertEquals(await settles(written), false);
		socket.bufferedAmount = SOCKET_LOW;
		await within(written, 500);
		socket.bufferedAmount = 0;
		await within(writer.close(), 500);
		await port.readable.cancel();
	}));

Deno.test('a websocket write paused on a full buffer settles when the reader is cancelled', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		socket.bufferedAmount = SOCKET_HIGH + 1;
		const port = webSocket(socket as unknown as WebSocket);
		const writer = port.writable.getWriter();
		const written = writer.write(new Uint8Array([1]));
		assertEquals(await settles(written), false);
		await port.readable.cancel();
		await within(written, 500);
		await within(writer.close(), 500);
		assertEquals(socket.readyState, WebSocket.CLOSING);
	}));

Deno.test('a websocket write paused on a full buffer settles when the socket closes', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		socket.bufferedAmount = SOCKET_HIGH + 1;
		const port = webSocket(socket as unknown as WebSocket);
		const writer = port.writable.getWriter();
		const written = writer.write(new Uint8Array([1]));
		assertEquals(await settles(written), false);
		socket.shut();
		await within(written, 500);
		assertEquals((await port.readable.getReader().read()).done, true);
	}));

Deno.test('a websocket write paused on a full buffer settles when the writable is aborted', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		socket.bufferedAmount = SOCKET_HIGH + 1;
		const port = webSocket(socket as unknown as WebSocket);
		const writer = port.writable.getWriter();
		const written = writer.write(new Uint8Array([1])).catch(() => {});
		assertEquals(await settles(written), false);
		await within(writer.abort(), 500);
		await within(written, 500);
		await port.readable.cancel();
	}));

Deno.test('a link removed while its websocket is paused neither hangs nor throws', () =>
	withoutUncaught(async () => {
		const socket = new FakeSocket();
		socket.bufferedAmount = SOCKET_HIGH + 1;
		const a = node(1);
		attach(a, 2, webSocket(socket as unknown as WebSocket));
		const pinged = new test.Pinger.Client(a.remote(2)).ping({ value: 1n })
			.catch(() => 0n);
		await sleep(30);
		a.removeDirect(2);
		await within(pinged, 500);
		assertEquals(socket.readyState, WebSocket.CLOSING);
		a.close();
	}));

Deno.test('writes to a real websocket whose peer stops reading stall at the high-water mark and settle on close', () =>
	withoutUncaught(async () => {
		const listener = Deno.listen({ hostname: '127.0.0.1', port: 0 });
		const accepted = (async () => {
			const conn = await listener.accept();
			const request = new Uint8Array(4096);
			const n = await conn.read(request);
			const key = /Sec-WebSocket-Key: (.*)\r\n/i.exec(
				new TextDecoder().decode(request.subarray(0, n ?? 0)),
			)![1].trim();
			const digest = new Uint8Array(
				await crypto.subtle.digest(
					'SHA-1',
					new TextEncoder().encode(
						key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11',
					),
				),
			);
			const accept = btoa(String.fromCharCode(...digest));
			await conn.write(
				new TextEncoder().encode(
					`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`,
				),
			);
			return conn;
		})();
		const socket = new WebSocket(
			`ws://127.0.0.1:${(listener.addr as Deno.NetAddr).port}`,
		);
		const port = webSocket(socket);
		const conn = await within(accepted);
		const writer = port.writable.getWriter();
		const chunk = new Uint8Array(64 << 10);
		let completed = 0;
		const writing = (async () => {
			for (let i = 0; i < 640; i++) {
				await writer.write(chunk);
				completed++;
			}
		})().catch(() => {});
		await sleep(500);
		const stalledAt = completed;
		await sleep(200);
		assertEquals(completed, stalledAt);
		assert(completed < 320, `${completed} writes of 64 KiB completed`);
		assert(
			socket.bufferedAmount <= SOCKET_HIGH + chunk.length,
			`${socket.bufferedAmount} bytes buffered`,
		);
		const closed = new Promise((resolve) =>
			socket.addEventListener('close', resolve, { once: true })
		);
		await port.readable.cancel();
		conn.close();
		await within(writing, 1000);
		await within(closed, 5000);
		listener.close();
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
	attach(
		a,
		2,
		messagePort(new Promise<MessagePort>((resolve) => offer = resolve)),
	);
	attach(b, 1, messagePort(channel.port2));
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
