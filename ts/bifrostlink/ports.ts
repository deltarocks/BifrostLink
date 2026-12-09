import { k8Decode, k8Encode } from './k8.ts';
import { log } from './log.ts';
import { ByteReader, type Duplex } from './stream.ts';

export type Port = Duplex;

export interface MessageTarget {
	postMessage(message: unknown): void;
	addEventListener(
		type: 'message',
		listener: (event: MessageEvent) => void,
	): void;
	removeEventListener(
		type: 'message',
		listener: (event: MessageEvent) => void,
	): void;
	start?(): void;
}

function bytes(data: unknown): Uint8Array | null {
	if (data instanceof Uint8Array) {
		return data;
	}
	if (data instanceof ArrayBuffer) {
		return new Uint8Array(data);
	}
	return null;
}

export function messagePort(
	target: MessageTarget | PromiseLike<MessageTarget>,
): Port {
	const ready = Promise.resolve(target);
	let stopped = false;
	let detach: (() => void) | null = null;
	const stop = () => {
		if (stopped) {
			return;
		}
		stopped = true;
		detach?.();
		detach = null;
		ready.then((target) => {
			if (typeof MessagePort !== 'undefined' && target instanceof MessagePort) {
				target.close();
			}
		}, () => {});
	};
	const readable = new ReadableStream<Uint8Array>({
		async start(controller) {
			const port = await ready;
			if (stopped) {
				return;
			}
			const listener = (event: MessageEvent) => {
				if (stopped) {
					return;
				}
				const data = bytes(event.data);
				if (data === null) {
					log.debug('ignoring a non-binary message');
					return;
				}
				controller.enqueue(data);
			};
			port.addEventListener('message', listener);
			detach = () => port.removeEventListener('message', listener);
			port.start?.();
		},
		cancel: stop,
	});
	const writable = new WritableStream<Uint8Array>({
		async write(chunk) {
			(await ready).postMessage(chunk);
		},
		close: stop,
		abort: stop,
	});
	return { readable, writable };
}

export const SOCKET_LOW = 16 << 10;
export const SOCKET_HIGH = 4 << 20;
const DRAIN_POLL_MAX_MS = 16;
const RATE_SAMPLE_MS = 8;
const QUEUED_MS = 8;

export function webSocket(socket: WebSocket): Port {
	socket.binaryType = 'arraybuffer';
	const opened = socket.readyState === WebSocket.OPEN
		? Promise.resolve()
		: new Promise<void>((resolve, reject) => {
			socket.addEventListener('open', () => resolve(), { once: true });
			socket.addEventListener(
				'close',
				() => reject(new Error('websocket closed before opening')),
				{ once: true },
			);
		});
	opened.catch(() => {});
	const close = () => {
		if (
			socket.readyState === WebSocket.CONNECTING ||
			socket.readyState === WebSocket.OPEN
		) {
			socket.close();
		}
	};
	let high = SOCKET_LOW;
	let sent = 0;
	let sampledAt = performance.now();
	let sampledDrained = 0;
	const sample = () => {
		const now = performance.now();
		const elapsed = now - sampledAt;
		if (elapsed < RATE_SAMPLE_MS) {
			return;
		}
		const buffered = socket.bufferedAmount;
		const drained = sent - buffered;
		if (buffered === 0) {
			high = Math.min(high * 2, SOCKET_HIGH);
		} else {
			const rate = (drained - sampledDrained) / elapsed;
			high = Math.min(Math.max(rate * QUEUED_MS, SOCKET_LOW), SOCKET_HIGH);
		}
		sampledAt = now;
		sampledDrained = drained;
	};
	const drained = async (signal: AbortSignal) => {
		let delay = 1;
		while (
			socket.bufferedAmount > high &&
			socket.readyState === WebSocket.OPEN &&
			!signal.aborted
		) {
			await new Promise((resolve) => setTimeout(resolve, delay));
			sample();
			delay = Math.min(delay * 2, DRAIN_POLL_MAX_MS);
		}
	};
	const done = new AbortController();
	const readable = new ReadableStream<Uint8Array>({
		start(controller) {
			const { signal } = done;
			socket.addEventListener('message', (event) => {
				const data = bytes(event.data);
				if (data === null) {
					log.warn('ignoring a text websocket frame');
					return;
				}
				controller.enqueue(data);
			}, { signal });
			socket.addEventListener('close', () => {
				done.abort();
				controller.close();
			}, { signal });
		},
		cancel() {
			done.abort();
			close();
		},
	});
	const writable = new WritableStream<Uint8Array>({
		async write(chunk, controller) {
			await opened;
			socket.send(chunk as Uint8Array<ArrayBuffer>);
			sent += chunk.length;
			sample();
			await drained(controller.signal);
		},
		close,
		abort: close,
	});
	return { readable, writable };
}

export type StringPort = {
	readable: ReadableStream<string>;
	writable: WritableStream<string>;
};

export function k8Port(port: StringPort): Port {
	const decode = new TransformStream<string, Uint8Array>({
		transform(chunk, controller) {
			controller.enqueue(k8Decode(chunk));
		},
	});
	const encode = new TransformStream<Uint8Array, string>({
		transform(chunk, controller) {
			controller.enqueue(k8Encode(chunk));
		},
	});
	encode.readable.pipeTo(port.writable).catch(() => {});
	return {
		readable: port.readable.pipeThrough(decode),
		writable: encode.writable,
	};
}

export interface ExtensionEvent<F> {
	addListener(listener: F): void;
	removeListener(listener: F): void;
}

export interface ExtensionPort {
	postMessage(message: unknown): void;
	disconnect(): void;
	onMessage: ExtensionEvent<(message: unknown) => void>;
	onDisconnect: ExtensionEvent<() => void>;
}

export function extensionPort(port: ExtensionPort): Port {
	let connected = true;
	let detach = () => {};
	const disconnect = () => {
		if (connected) {
			connected = false;
			port.disconnect();
		}
	};
	const readable = new ReadableStream<Uint8Array>({
		start(controller) {
			const onMessage = (message: unknown) => {
				if (typeof message !== 'string') {
					log.warn('ignoring a non-string extension message');
					return;
				}
				let data: Uint8Array;
				try {
					data = k8Decode(message);
				} catch (e) {
					detach();
					controller.error(e);
					disconnect();
					return;
				}
				controller.enqueue(data);
			};
			const onDisconnect = () => {
				connected = false;
				detach();
				controller.close();
			};
			port.onMessage.addListener(onMessage);
			port.onDisconnect.addListener(onDisconnect);
			detach = () => {
				detach = () => {};
				port.onMessage.removeListener(onMessage);
				port.onDisconnect.removeListener(onDisconnect);
			};
		},
		cancel() {
			detach();
			disconnect();
		},
	});
	const writable = new WritableStream<Uint8Array>({
		write(chunk) {
			port.postMessage(k8Encode(chunk));
		},
		close: disconnect,
		abort: disconnect,
	});
	return { readable, writable };
}

export function lengthPrefixed(stream: Duplex): Port {
	const reader = new ByteReader(stream.readable);
	const readable = new ReadableStream<Uint8Array>({
		async pull(controller) {
			const first = await reader.byte();
			if (first === null) {
				controller.close();
				return;
			}
			const rest = await reader.exact(3);
			const len =
				((first << 24) | (rest[0] << 16) | (rest[1] << 8) | rest[2]) >>>
				0;
			controller.enqueue(await reader.exact(len));
		},
		cancel: (reason) => reader.cancel(reason),
	}, { highWaterMark: 0 });
	const writer = stream.writable.getWriter();
	const writable = new WritableStream<Uint8Array>({
		async write(chunk) {
			const out = new Uint8Array(4 + chunk.length);
			new DataView(out.buffer).setUint32(0, chunk.length);
			out.set(chunk, 4);
			await writer.write(out);
		},
		close: () => writer.close(),
		abort: (reason) => writer.abort(reason),
	});
	return { readable, writable };
}
