import * as linkErrors from './errors/mod.ts';
import { errors } from '@deltarocks/pds-bytes-runtime';
import { Input, Output } from '@deltarocks/pds-bytes-runtime';
import * as CarrierFrame from './generated/CarrierFrame.ts';

const EMPTY = new Uint8Array(0);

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

	async readPds<T>(
		deserialize: (input: Input) => T,
		maxBytes: number,
	): Promise<T | null> {
		while (true) {
			if (this.#chunk.length === 0) {
				const { value, done } = await this.#reader.read();
				if (done) {
					return null;
				}
				if (value.length === 0) {
					continue;
				}
				this.#chunk = value;
			}
			const firstInput = new Input(this.#chunk);
			try {
				const decoded = deserialize(firstInput);
				this.#chunk = this.#chunk.subarray(firstInput.offset);
				return decoded;
			} catch (e) {
				if (!(e instanceof errors.NotEnoughData.Error)) {
					throw e;
				}
				const needed = inputNeeded(firstInput);
				if (
					needed - firstInput.offset > maxBytes ||
					this.#chunk.length >= maxBytes + 16
				) {
					throw new linkErrors.FrameTooLarge.Error();
				}
				// Frame straddles chunk boundaries: accumulate into a fresh growable
				// buffer so previously yielded subarrays are never mutated.
				let len = this.#chunk.length;
				const initialCap = Math.min(
					Math.max(needed, len * 2, 4096),
					Math.max(len, 256 * 1024),
				);
				let buf = new Uint8Array(initialCap);
				buf.set(this.#chunk, 0);
				this.#chunk = EMPTY;
				while (true) {
					const { value, done } = await this.#reader.read();
					if (done) {
						throw new Error('unexpected end of stream');
					}
					if (value.length === 0) {
						continue;
					}
					if (len + value.length > buf.length) {
						const next = new Uint8Array(
							Math.max(buf.length * 2, len + value.length),
						);
						next.set(buf.subarray(0, len), 0);
						buf = next;
					}
					buf.set(value, len);
					len += value.length;
					const input = new Input(buf.subarray(0, len));
					try {
						const decoded = deserialize(input);
						this.#chunk = buf.subarray(input.offset, len);
						return decoded;
					} catch (inner) {
						if (
							!(inner instanceof errors.NotEnoughData.Error)
						) {
							throw inner;
						}
						const innerNeeded = inputNeeded(input);
						if (
							innerNeeded - input.offset > maxBytes ||
							len >= maxBytes + 16
						) {
							throw new linkErrors.FrameTooLarge.Error();
						}
					}
				}
			}
		}
	}

	cancel(reason?: unknown): Promise<void> {
		return this.#reader.cancel(reason);
	}

	release(): void {
		this.#reader.releaseLock();
	}
}

function inputNeeded(input: Input): number {
	return 'needed' in input ? (input as Input & { needed: number }).needed : 0;
}

export const MAX_FRAME_BYTES = 4 << 20;

export function frameBytes(bytes: Uint8Array): Uint8Array {
	const out = new Output();
	CarrierFrame.serialize(bytes, out);
	return out.into_inner();
}

export async function readFrame(
	reader: ByteReader,
): Promise<Uint8Array | null> {
	let frame: Uint8Array | null;
	try {
		frame = await reader.readPds(
			CarrierFrame.deserialize,
			MAX_FRAME_BYTES,
		);
	} catch (e) {
		if (e instanceof errors.IntegerOverflow.Error) {
			throw new Error('frame length overflow');
		}
		if (e instanceof linkErrors.FrameTooLarge.Error) {
			throw new Error('frame too large');
		}
		throw e;
	}
	if (frame !== null && frame.length > MAX_FRAME_BYTES) {
		throw new Error('frame too large');
	}
	return frame;
}
