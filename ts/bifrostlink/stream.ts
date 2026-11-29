export type Duplex = {
	readable: ReadableStream<Uint8Array>;
	writable: WritableStream<Uint8Array>;
};

export class AsyncQueue<T> {
	#items: T[] = [];
	#waiter: ((value: T | null) => void) | null = null;
	#closed = false;

	push(item: T): boolean {
		if (this.#closed) {
			return false;
		}
		const waiter = this.#waiter;
		if (waiter !== null) {
			this.#waiter = null;
			waiter(item);
		} else {
			this.#items.push(item);
		}
		return true;
	}

	close(): void {
		this.#closed = true;
		const waiter = this.#waiter;
		this.#waiter = null;
		waiter?.(null);
	}

	get closed(): boolean {
		return this.#closed;
	}

	next(): Promise<T | null> {
		if (this.#items.length > 0) {
			return Promise.resolve(this.#items.shift()!);
		}
		if (this.#closed) {
			return Promise.resolve(null);
		}
		return new Promise((resolve) => this.#waiter = resolve);
	}
}

export function abortable<T>(
	promise: Promise<T>,
	signal: AbortSignal | undefined,
	late: (value: T) => void,
): Promise<T> {
	if (signal === undefined) {
		return promise;
	}
	return new Promise<T>((resolve, reject) => {
		let settled = false;
		const onAbort = () => {
			settled = true;
			reject(signal.reason);
		};
		if (signal.aborted) {
			onAbort();
		} else {
			signal.addEventListener('abort', onAbort, { once: true });
		}
		promise.then(
			(value) => {
				signal.removeEventListener('abort', onAbort);
				if (settled) {
					late(value);
				} else {
					settled = true;
					resolve(value);
				}
			},
			(e) => {
				signal.removeEventListener('abort', onAbort);
				if (!settled) {
					settled = true;
					reject(e);
				}
			},
		);
	});
}

export function duplexPair(): [Duplex, Duplex] {
	const a = new TransformStream<Uint8Array, Uint8Array>();
	const b = new TransformStream<Uint8Array, Uint8Array>();
	return [
		{ readable: a.readable, writable: b.writable },
		{ readable: b.readable, writable: a.writable },
	];
}

export class ByteReader {
	#reader: ReadableStreamDefaultReader<Uint8Array>;
	#chunk: Uint8Array = new Uint8Array(0);

	constructor(readable: ReadableStream<Uint8Array>) {
		this.#reader = readable.getReader();
	}

	async #fill(): Promise<boolean> {
		while (this.#chunk.length === 0) {
			const { value, done } = await this.#reader.read();
			if (done) {
				return false;
			}
			this.#chunk = value;
		}
		return true;
	}

	async byte(): Promise<number | null> {
		if (!await this.#fill()) {
			return null;
		}
		const byte = this.#chunk[0];
		this.#chunk = this.#chunk.subarray(1);
		return byte;
	}

	async exact(n: number): Promise<Uint8Array> {
		const out = new Uint8Array(n);
		let filled = 0;
		while (filled < n) {
			if (!await this.#fill()) {
				throw new Error('unexpected end of stream');
			}
			const take = Math.min(n - filled, this.#chunk.length);
			out.set(this.#chunk.subarray(0, take), filled);
			this.#chunk = this.#chunk.subarray(take);
			filled += take;
		}
		return out;
	}

	cancel(reason?: unknown): Promise<void> {
		return this.#reader.cancel(reason);
	}

	release(): void {
		this.#reader.releaseLock();
	}
}

export const MAX_FRAME_BYTES = 4 << 20;

export function frameBytes(bytes: Uint8Array): Uint8Array {
	const prefix: number[] = [];
	let len = bytes.length;
	while (len >= 0x80) {
		prefix.push((len & 0x7f) | 0x80);
		len = Math.floor(len / 128);
	}
	prefix.push(len);
	const out = new Uint8Array(prefix.length + bytes.length);
	out.set(prefix);
	out.set(bytes, prefix.length);
	return out;
}

export async function readFrame(
	reader: ByteReader,
): Promise<Uint8Array | null> {
	let len = 0;
	let scale = 1;
	let first = true;
	while (true) {
		const byte = await reader.byte();
		if (byte === null) {
			if (first) {
				return null;
			}
			throw new Error('unexpected end of stream');
		}
		first = false;
		len += (byte & 0x7f) * scale;
		if ((byte & 0x80) === 0) {
			break;
		}
		scale *= 128;
		if (scale > 2 ** 63) {
			throw new Error('frame length overflow');
		}
	}
	if (len > MAX_FRAME_BYTES) {
		throw new Error('frame too large');
	}
	return await reader.exact(len);
}
